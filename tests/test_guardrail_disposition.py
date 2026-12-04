from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from collections import Counter
from pathlib import Path

from campus_canteen_ab.canteen_exp_catalog import (
    CanteenExperimentCatalog,
    ExperimentLayerConfig,
    ExperimentStatus,
)
from campus_canteen_ab.guardrail_disposition import (
    ACTION_COORDINATED_ROLLBACK,
    ACTION_LOCAL_PUSH_STOP,
    ACTION_NO_ACTION,
    BatchVersionConflictError,
    DispositionBatchRequest,
    DispositionItem,
    GuardrailDispositionPolicy,
    GuardrailDispositionService,
    StallGuardrailEvaluator,
    filter_candidates_for_guardrail,
)
from campus_canteen_ab.http_server import create_http_server
from campus_canteen_ab.pipeline import CanteenExperimentPipeline
from campus_canteen_ab.queue_sla_monitor import (
    GuardrailThresholds,
    QueueSlaMonitor,
    QueueTelemetryEvent,
)
from campus_canteen_ab.runtime_config import load_runtime_config

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = PROJECT_ROOT / "configs"
SAMPLE_DIR = PROJECT_ROOT / "sample_data"
CUTOFF = 1764740000
SHARED_EXP = "exp_south_lunch_eta_v1"
SHARED_CANTEEN = "south_hall_2"


def _event(
    event_id: str,
    stall: str,
    ts: int,
    wait: float,
    *,
    arm: str = "eta_live_badge",
    cancelled: bool = False,
    meal: str = "lunch",
    experiment_id: str = SHARED_EXP,
    canteen: str = SHARED_CANTEEN,
) -> QueueTelemetryEvent:
    return QueueTelemetryEvent(
        event_id=event_id,
        experiment_id=experiment_id,
        arm_name=arm,
        canteen_id=canteen,
        stall_id=stall,
        event_ts=ts,
        wait_seconds=wait,
        cancelled=cancelled,
        display_position=1,
        meal_period=meal,
    )


def _healthy_history(
    stall: str,
    base: float = 220.0,
    n: int = 8,
    *,
    experiment_id: str = SHARED_EXP,
    canteen: str = SHARED_CANTEEN,
) -> list[QueueTelemetryEvent]:
    return [
        _event(
            f"hist-{stall}-{i}",
            stall,
            CUTOFF - 4000 + i * 420,
            base + i * 5.0,
            arm="control" if i % 2 == 0 else "eta_live_badge",
            experiment_id=experiment_id,
            canteen=canteen,
        )
        for i in range(n)
    ]


def _healthy_eval(
    stall: str,
    n: int = 6,
    base: float = 225.0,
    *,
    experiment_id: str = SHARED_EXP,
    canteen: str = SHARED_CANTEEN,
) -> list[QueueTelemetryEvent]:
    return [
        _event(
            f"eval-{stall}-{i}",
            stall,
            CUTOFF + 30 + i * 55,
            base + (i % 3) * 8.0,
            arm="control",
            experiment_id=experiment_id,
            canteen=canteen,
        )
        for i in range(n)
    ]


def _spike_eval(
    stall: str,
    waits: list[float],
    *,
    cancelled: set[int] | None = None,
    experiment_id: str = SHARED_EXP,
    canteen: str = SHARED_CANTEEN,
) -> list[QueueTelemetryEvent]:
    cancelled = cancelled or set()
    return [
        _event(
            f"spike-{stall}-{i}",
            stall,
            CUTOFF + 20 + i * 45,
            wait,
            arm="eta_live_badge",
            cancelled=i in cancelled,
            experiment_id=experiment_id,
            canteen=canteen,
        )
        for i, wait in enumerate(waits)
    ]


def _local_stop_dataset() -> list[QueueTelemetryEvent]:
    """One verifiable S2-02 spike hidden inside a healthy experiment average.

    The treatment arm carries ~50 healthy events on S2-01/S2-03 so the legacy
    arm-level aggregation only reaches WARNING (mean delta < 90s, arm p90 stays
    under 720s), while the S2-02 stall cell itself is a hard, verifiable breach.
    """
    events: list[QueueTelemetryEvent] = []
    for stall, base in (("S2-01", 205.0), ("S2-02", 229.5), ("S2-03", 216.0)):
        events.extend(_healthy_history(stall, base=base))
    events.extend(_healthy_eval("S2-01", n=14))
    events.extend(_healthy_eval("S2-03", n=14))
    # Fifty healthy treatment observations spread over the two healthy stalls.
    for i in range(50):
        stall = "S2-01" if i % 2 == 0 else "S2-03"
        events.append(
            _event(
                f"dilute-{stall}-{i:02d}",
                stall,
                CUTOFF + 600 + i * 12,
                215.0 + (i % 5) * 6.0,
                arm="eta_live_badge",
            )
        )
    events.extend(
        _spike_eval("S2-02", [760.0, 820.0, 905.0, 1050.0, 1100.0])
    )
    return events


class TestStallGuardrailAdjudication(unittest.TestCase):
    def setUp(self) -> None:
        self.evaluator = StallGuardrailEvaluator(
            thresholds=GuardrailThresholds(),
            policy=GuardrailDispositionPolicy(),
        )

    def _experiment(self) -> "object":
        from campus_canteen_ab.canteen_exp_catalog import CanteenExperiment, allocate_buckets_largest_remainder

        return CanteenExperiment(
            experiment_id=SHARED_EXP,
            name="南园二食堂动态预计取餐倒计时实验",
            layer_id="layer_pickup_eta",
            canteen_id=SHARED_CANTEEN,
            meal_periods=("lunch", "dinner"),
            target_stalls=("S2-01", "S2-02", "S2-03"),
            control_arm="control",
            total_buckets=10000,
            bucket_slices=allocate_buckets_largest_remainder(
                {"control": 0.5, "eta_live_badge": 0.5}, 10000
            ),
            status=ExperimentStatus.ACTIVE,
            version=1,
        )

    def test_single_stall_spike_adjudicates_local_push_stop_with_verifiable_evidence(self) -> None:
        exp = self._experiment()
        dataset = _local_stop_dataset()
        # The legacy experiment/arm-averaged guardrail only sees a WARNING: the
        # single stalled stall is diluted by healthy traffic on the other stalls.
        legacy = QueueSlaMonitor(GuardrailThresholds()).evaluate_experiment_sla(
            exp, dataset, cutoff_ts=CUTOFF
        )
        self.assertNotEqual(legacy.overall_status, "BREACHED")
        self.assertEqual(legacy.overall_status, "WARNING")

        report = self.evaluator.evaluate(exp, dataset, CUTOFF, "lunch")
        self.assertEqual(report.recommended_action, ACTION_LOCAL_PUSH_STOP)
        self.assertEqual(report.breached_stalls, ("S2-02",))
        spike = next(item for item in report.stall_evidence if item.stall_id == "S2-02")
        self.assertTrue(spike.breached)
        self.assertTrue(spike.verifiable)
        self.assertGreaterEqual(spike.p90_wait_sec, 720.0)
        self.assertGreater(spike.wait_residual_sec, 90.0)
        self.assertEqual(set(report.remaining_verifiable_stalls), {"S2-01", "S2-03"})
        self.assertTrue(any("local_stop_sufficient" in reason for reason in report.decision_reasons))
        # Evidence is hash-bound and carries raw event ids for re-verification.
        self.assertEqual(len(spike.event_ids), spike.evaluation_sample_count)
        self.assertTrue(spike.evidence_sha256)

    def test_unverifiable_spike_evidence_escalates_to_coordinated_rollback(self) -> None:
        events = _healthy_history("S2-01") + _healthy_eval("S2-01")
        # Only two extreme samples and no S2-02 history -> cannot verify the cell.
        events.extend(_spike_eval("S2-02", [900.0, 1100.0]))
        report = self.evaluator.evaluate(self._experiment(), events, CUTOFF, "lunch")
        self.assertEqual(report.recommended_action, ACTION_COORDINATED_ROLLBACK)
        self.assertIn("S2-02", report.unverifiable_stalls)
        self.assertTrue(any("unverifiable_breach" in reason for reason in report.decision_reasons))

    def test_systemic_multi_stall_breach_escalates_to_coordinated_rollback(self) -> None:
        events: list[QueueTelemetryEvent] = []
        for stall in ("S2-01", "S2-02", "S2-03"):
            events.extend(_healthy_history(stall))
            events.extend(_spike_eval(stall, [700.0, 820.0, 900.0, 1000.0, 1050.0, 1100.0]))
        report = self.evaluator.evaluate(self._experiment(), events, CUTOFF, "lunch")
        self.assertEqual(report.recommended_action, ACTION_COORDINATED_ROLLBACK)
        self.assertEqual(set(report.breached_stalls), {"S2-01", "S2-02", "S2-03"})
        self.assertTrue(any("breach_ratio_too_large" in r for r in report.decision_reasons))

    def test_healthy_stalls_return_no_action(self) -> None:
        events = []
        for stall in ("S2-01", "S2-02", "S2-03"):
            events.extend(_healthy_history(stall))
            events.extend(_healthy_eval(stall))
        report = self.evaluator.evaluate(self._experiment(), events, CUTOFF, "lunch")
        self.assertEqual(report.recommended_action, ACTION_NO_ACTION)
        self.assertEqual(report.overall_status, "HEALTHY")

    def test_meal_period_filter_keeps_dinner_events_out_of_lunch_verdict(self) -> None:
        events = _local_stop_dataset()
        # A calm dinner dataset for the same shared experiment must not mask or
        # contaminate the lunch verdict when events are explicitly tagged.
        for i in range(10):
            events.append(
                _event(
                    f"dinner-calm-{i}",
                    "S2-02",
                    1764756000 + i * 30,
                    200.0,
                    meal="dinner",
                    arm="control",
                )
            )
        report = self.evaluator.evaluate(self._experiment(), events, CUTOFF, "lunch")
        self.assertEqual(report.recommended_action, ACTION_LOCAL_PUSH_STOP)
        s202 = next(item for item in report.stall_evidence if item.stall_id == "S2-02")
        self.assertEqual(s202.evaluation_sample_count, 5)  # spike only, dinner excluded


class TestGuardrailBatchIdempotencyAndVersionGuard(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "guardrail.sqlite3"
        self.catalog = CanteenExperimentCatalog(self.db_path)
        self.catalog.bootstrap_from_config(CONFIG_DIR / "canteen_experiments.json")
        self.service = GuardrailDispositionService(
            catalog=self.catalog,
            db_path=self.db_path,
            policy=GuardrailDispositionPolicy(),
        )
        self.evaluator = self.service.evaluator

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _lunch_local_request(self, key: str = "batch-local-001") -> DispositionBatchRequest:
        exp = self.catalog.get_experiment(SHARED_EXP)
        report = self.evaluator.evaluate(exp, _local_stop_dataset(), CUTOFF, "lunch")
        return self.service.build_batch_request(
            report, exp, idempotency_key=key, actor="guardrail_daemon"
        )

    def test_retry_same_disposition_applies_once_and_versions_are_queryable(self) -> None:
        request = self._lunch_local_request()
        self.assertEqual(request.items[0].action, ACTION_LOCAL_PUSH_STOP)
        self.assertEqual(request.items[0].stall_ids, ("S2-02",))

        first = self.service.apply_batch(request)
        self.assertEqual(first.status, "APPLIED")
        self.assertTrue(first.applied)
        self.assertEqual(len(first.items), 1)
        self.assertEqual(first.items[0].previous_version, 1)
        self.assertEqual(first.items[0].new_version, 2)

        # Retry with the identical idempotency key: replay only, no second effect.
        second = self.service.apply_batch(request)
        self.assertEqual(second.status, "REPLAYED")
        self.assertTrue(second.replayed)
        self.assertEqual(second.replay_count, 1)
        self.assertEqual(len(self.service.list_action_records(idempotency_key=request.idempotency_key)), 1)

        exp = self.catalog.get_experiment(SHARED_EXP)
        self.assertEqual(exp.version, 2)
        self.assertEqual(exp.meal_overrides["lunch"].blocked_stalls, ("S2-02",))
        # Canonical split for the shared experiment is untouched.
        self.assertEqual([s.bucket_count for s in exp.bucket_slices], [5000, 5000])

        revisions = self.catalog.list_revisions(SHARED_EXP)
        guard_rev = [r for r in revisions if "guardrail_LOCAL_PUSH_STOP" in r["reason"]]
        self.assertEqual(len(guard_rev), 1)
        self.assertEqual((guard_rev[0]["previous_version"], guard_rev[0]["new_version"]), (1, 2))

        records = self.service.list_action_records(experiment_id=SHARED_EXP)
        self.assertEqual(records[0].before_versions, {SHARED_EXP: 1})
        self.assertEqual(records[0].after_versions, {SHARED_EXP: 2})

        receipt = self.service.get_batch_receipt(request.idempotency_key)
        self.assertIsNotNone(receipt)
        self.assertEqual(receipt.status, "APPLIED")

    def test_concurrent_weight_change_rejects_entire_old_batch(self) -> None:
        stale_request = DispositionBatchRequest.from_dict(
            {
                "idempotency_key": "batch-stale-001",
                "meal_period": "lunch",
                "items": [
                    {
                        "experiment_id": SHARED_EXP,
                        "meal_period": "lunch",
                        "action": ACTION_LOCAL_PUSH_STOP,
                        "stall_ids": ["S2-02"],
                        "expected_version": 1,
                    },
                    {
                        "experiment_id": "exp_north_lunch_coupon_v1",
                        "meal_period": "lunch",
                        "action": ACTION_LOCAL_PUSH_STOP,
                        "stall_ids": ["N1-03"],
                        "expected_version": 1,
                    },
                ],
            }
        )
        # Concurrent operator rebalances the shared experiment before the old
        # decision batch is submitted: version 1 -> 2.
        self.catalog.update_experiment_weights(
            experiment_id=SHARED_EXP,
            arm_weights={"control": 0.5, "eta_live_badge": 0.5},
            expected_version=1,
            actor="concurrent_operator",
            reason="afternoon_weight_tune",
        )
        self.assertEqual(self.catalog.get_experiment(SHARED_EXP).version, 2)

        with self.assertRaises(BatchVersionConflictError) as ctx:
            self.service.apply_batch(stale_request)
        conflict_ids = {c.experiment_id for c in ctx.exception.conflicts}
        self.assertIn(SHARED_EXP, conflict_ids)
        for conflict in ctx.exception.conflicts:
            if conflict.experiment_id == SHARED_EXP:
                self.assertEqual((conflict.expected_version, conflict.current_version), (1, 2))

        # Whole batch rejected: the second experiment was never touched.
        coupon = self.catalog.get_experiment("exp_north_lunch_coupon_v1")
        self.assertEqual(coupon.version, 1)
        self.assertEqual(coupon.meal_overrides, {})
        shared = self.catalog.get_experiment(SHARED_EXP)
        self.assertEqual(shared.version, 2)
        self.assertEqual(shared.meal_overrides, {})

        rejected = self.service.list_action_records(idempotency_key="batch-stale-001")
        self.assertEqual({r.status for r in rejected}, {"REJECTED_STALE"})
        self.assertEqual(len(rejected), 2)

        # Retrying the same rejected key deterministically re-raises; nothing applies.
        with self.assertRaises(BatchVersionConflictError):
            self.service.apply_batch(stale_request)
        self.assertEqual(self.catalog.get_experiment("exp_north_lunch_coupon_v1").version, 1)

    def test_coordinated_rollback_links_downstream_same_canteen_meal(self) -> None:
        self.catalog.upsert_layer(
            ExperimentLayerConfig(
                layer_id="layer_rank_test",
                layer_name="rank",
                salt="salt-rank-test",
                total_buckets=10000,
                mutex_group="rank",
            )
        )
        self.catalog.upsert_layer(
            ExperimentLayerConfig(
                layer_id="layer_eta_test",
                layer_name="eta",
                salt="salt-eta-test",
                total_buckets=10000,
                mutex_group="eta",
            )
        )
        self.catalog.register_dependency_edge("layer_rank_test", "layer_eta_test", "score_feeds_eta_card")
        primary = self.catalog.create_experiment(
            experiment_id="exp_hallx_lunch_rank",
            name="hallx lunch rank",
            layer_id="layer_rank_test",
            canteen_id="hall_x",
            meal_periods=["lunch"],
            target_stalls=["X-1", "X-2", "X-3"],
            arm_weights={"control": 0.5, "rank_treat": 0.5},
            actor="test",
        )
        linked_shared = self.catalog.create_experiment(
            experiment_id="exp_hallx_lunch_dinner_eta",
            name="hallx shared eta countdown",
            layer_id="layer_eta_test",
            canteen_id="hall_x",
            meal_periods=["lunch", "dinner"],
            target_stalls=["X-4", "X-5"],
            arm_weights={"control": 0.5, "eta_live": 0.5},
            actor="test",
        )
        # Same downstream layer but different canteen and dinner-only: must not link.
        self.catalog.create_experiment(
            experiment_id="exp_hally_dinner_eta",
            name="hally dinner eta",
            layer_id="layer_eta_test",
            canteen_id="hall_y",
            meal_periods=["dinner"],
            target_stalls=["Y-1"],
            arm_weights={"control": 0.5, "eta_live": 0.5},
            actor="test",
        )

        events: list[QueueTelemetryEvent] = []
        for stall in ("X-1", "X-2", "X-3"):
            events.extend(
                _healthy_history(
                    stall, base=200.0,
                    experiment_id="exp_hallx_lunch_rank", canteen="hall_x",
                )
            )
            events.extend(
                _spike_eval(
                    stall, [700.0, 850.0, 950.0, 1050.0, 1100.0],
                    experiment_id="exp_hallx_lunch_rank", canteen="hall_x",
                )
            )
        report = self.evaluator.evaluate(primary, events, CUTOFF, "lunch")
        self.assertEqual(report.recommended_action, ACTION_COORDINATED_ROLLBACK)

        request = self.service.build_batch_request(
            report, primary, idempotency_key="batch-linked-001", actor="test"
        )
        item_exps = [item.experiment_id for item in request.items]
        self.assertIn("exp_hallx_lunch_rank", item_exps)
        self.assertIn("exp_hallx_lunch_dinner_eta", item_exps)
        self.assertNotIn("exp_hally_dinner_eta", item_exps)
        linked_item = next(item for item in request.items if item.experiment_id == "exp_hallx_lunch_dinner_eta")
        self.assertTrue(linked_item.linked)
        self.assertEqual(linked_item.action, ACTION_COORDINATED_ROLLBACK)

        receipt = self.service.apply_batch(request)
        self.assertTrue(receipt.applied)
        self.assertEqual(
            {item.experiment_id: item.new_version for item in receipt.items},
            {"exp_hallx_lunch_rank": 2, "exp_hallx_lunch_dinner_eta": 2},
        )
        linked_exp = self.catalog.get_experiment("exp_hallx_lunch_dinner_eta")
        self.assertTrue(linked_exp.meal_overrides["lunch"].control_only)
        self.assertNotIn("dinner", linked_exp.meal_overrides)

    def test_candidate_filter_reports_ranking_basis(self) -> None:
        class _Candidate:
            def __init__(self, stall_id: str) -> None:
                self.stall_id = stall_id

        kept, excluded, ok, reasons = filter_candidates_for_guardrail(
            [_Candidate("S2-01"), _Candidate("S2-02"), _Candidate("S2-03")],
            blocked_stalls=["S2-02"],
            min_remaining_stalls=2,
        )
        self.assertEqual([c.stall_id for c in kept], ["S2-01", "S2-03"])
        self.assertEqual(excluded, ("S2-02",))
        self.assertTrue(ok)

        kept2, _ex, ok2, reasons2 = filter_candidates_for_guardrail(
            [_Candidate("S2-01")], blocked_stalls=["S2-01"], min_remaining_stalls=2
        )
        self.assertEqual(len(kept2), 0)
        self.assertFalse(ok2)
        self.assertTrue(any("ranking_basis_insufficient" in r for r in reasons2))


class TestStallSpikeScenarioEndToEnd(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.runtime_cfg = load_runtime_config(
            db_path=Path(self._tmp.name) / "e2e_guardrail.sqlite3",
            config_dir=CONFIG_DIR,
            export_dir=Path(self._tmp.name) / "exports",
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_sample_scenario_local_stop_then_lunch_marker_dinner_split_unchanged(self) -> None:
        pipeline = CanteenExperimentPipeline(self.runtime_cfg)
        output = pipeline.process_scenario_file(SAMPLE_DIR / "stall_spike_lunch_shared.json")

        outcome = output["guardrail_disposition"]
        self.assertEqual(outcome["report"]["recommended_action"], ACTION_LOCAL_PUSH_STOP)
        self.assertEqual(outcome["report"]["breached_stalls"], ["S2-02"])
        receipt = outcome["receipt"]
        self.assertEqual(receipt["status"], "APPLIED")
        self.assertEqual(receipt["items"][0]["previous_version"], 1)
        self.assertEqual(receipt["items"][0]["new_version"], 2)

        routing = output["post_disposition_routing"]["routed"]
        assignments = [a for a in routing["assignments"] if a["experiment_id"] == SHARED_EXP]
        lunch = [a for a in assignments if a["meal_period"] == "lunch"]
        dinner = [a for a in assignments if a["meal_period"] == "dinner"]
        self.assertEqual(len(lunch), 12)
        self.assertTrue(all(a["guardrail_action"] == ACTION_LOCAL_PUSH_STOP for a in lunch))
        self.assertTrue(all("S2-02" in a["guardrail_blocked_stalls"] for a in lunch))
        self.assertTrue(all(a["reason_code"] == "GUARDRAIL_LOCAL_PUSH_STOP_ENFORCED" for a in lunch))

        self.assertEqual(len(dinner), 24)
        self.assertTrue(all(a["guardrail_action"] == "" for a in dinner))
        self.assertTrue(all(a["reason_code"] == "BUCKET_MATCH" for a in dinner))
        arm_counts = Counter(a["assigned_arm"] for a in dinner)
        self.assertEqual(set(arm_counts), {"control", "eta_live_badge"})
        # 50/50 largest-remainder slices over 24 deterministic students should be
        # broadly balanced (both arms must receive dinner traffic).
        self.assertGreaterEqual(arm_counts["control"], 6)
        self.assertGreaterEqual(arm_counts["eta_live_badge"], 6)

        exp = pipeline.catalog.get_experiment(SHARED_EXP)
        self.assertEqual([(s.arm_name, s.bucket_count) for s in exp.bucket_slices],
                         [("control", 5000), ("eta_live_badge", 5000)])
        self.assertIn("lunch", exp.meal_overrides)
        self.assertNotIn("dinner", exp.meal_overrides)
        self.assertTrue(output["post_disposition_consistency"]["is_consistent"])

        ranking = output["guardrail_aware_ranking"]
        self.assertEqual(ranking["excluded_stalls"], ["S2-02"])
        self.assertTrue(ranking["ranking_basis_verified"])
        self.assertEqual([item["stall_id"] for item in ranking["ranked_stalls"]], ["S2-03", "S2-01"])

        # The legacy whole-experiment cycle stays healthy / keep-running on the
        # same balanced counts, proving the averaging blind spot is covered by the
        # new stall-level path rather than the old arm-level verdict.
        self.assertEqual(output["guardrail_cycle"]["srm_audit"]["status_code"], "HEALTHY")
        self.assertEqual(output["guardrail_cycle"]["kill_switch_decision"]["action"], "KEEP_RUNNING")

        history = pipeline.get_experiment_revisions(SHARED_EXP)
        self.assertTrue(any(r["new_version"] == 2 and "guardrail_LOCAL_PUSH_STOP" in r["reason"]
                            for r in history["revisions"]))
        self.assertEqual(len(history["guardrail_actions"]), 1)


class TestGuardrailHttpApi(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.runtime_cfg = load_runtime_config(
            db_path=Path(self._tmp.name) / "http_guardrail.sqlite3",
            config_dir=CONFIG_DIR,
            export_dir=Path(self._tmp.name) / "exports",
        )
        self.pipeline = CanteenExperimentPipeline(self.runtime_cfg)
        self.server = create_http_server("127.0.0.1", 0, self.pipeline)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.port}"

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=3)
        self._tmp.cleanup()

    def _post(self, path: str, body: dict) -> tuple[int, dict]:
        req = urllib.request.Request(
            f"{self.base}{path}",
            data=json.dumps(body).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def _get(self, path: str) -> tuple[int, dict]:
        with urllib.request.urlopen(f"{self.base}{path}", timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def test_http_evaluate_adjudicate_retry_history_and_batch_409(self) -> None:
        events = [e.to_dict() for e in _local_stop_dataset()]
        status, report = self._post(
            "/api/guardrail/stall-evaluate",
            {"experiment_id": SHARED_EXP, "cutoff_ts": CUTOFF, "meal_period": "lunch", "events": events},
        )
        self.assertEqual(status, 200)
        self.assertEqual(report["recommended_action"], ACTION_LOCAL_PUSH_STOP)

        body = {
            "experiment_id": SHARED_EXP,
            "cutoff_ts": CUTOFF,
            "meal_period": "lunch",
            "events": events,
            "idempotency_key": "http-key-001",
            "actor": "http_test",
        }
        status, outcome = self._post("/api/guardrail/adjudicate", body)
        self.assertEqual(status, 200)
        self.assertEqual(outcome["receipt"]["status"], "APPLIED")
        self.assertEqual(outcome["receipt"]["items"][0]["new_version"], 2)

        # Retry same key over HTTP -> replayed, still one effect.
        status, replay = self._post("/api/guardrail/adjudicate", body)
        self.assertEqual(status, 200)
        self.assertEqual(replay["receipt"]["status"], "REPLAYED")
        self.assertTrue(replay["receipt"]["replayed"])

        status, actions = self._get(f"/api/guardrail/actions?experiment_id={SHARED_EXP}")
        self.assertEqual(status, 200)
        self.assertEqual(actions["count"], 1)
        self.assertEqual(actions["actions"][0]["before_versions"], {SHARED_EXP: 1})
        self.assertEqual(actions["actions"][0]["after_versions"], {SHARED_EXP: 2})

        status, history = self._get(f"/api/experiments/revisions?experiment_id={SHARED_EXP}")
        self.assertEqual(status, 200)
        self.assertEqual(history["current_version"], 2)
        self.assertTrue(any(r["new_version"] == 2 for r in history["revisions"]))

        status, active = self._get("/api/guardrail/active?meal_period=lunch")
        self.assertEqual(status, 200)
        self.assertTrue(any(item["experiment_id"] == SHARED_EXP for item in active["active_overrides"]))
        status, active_dinner = self._get("/api/guardrail/active?meal_period=dinner")
        self.assertEqual(active_dinner["count"], 0)

        # A stale client-built batch carrying the pre-action version is rejected 409.
        stale_body = {
            "idempotency_key": "http-stale-002",
            "meal_period": "lunch",
            "items": [
                {
                    "experiment_id": SHARED_EXP,
                    "meal_period": "lunch",
                    "action": ACTION_COORDINATED_ROLLBACK,
                    "stall_ids": [],
                    "expected_version": 1,
                }
            ],
        }
        status, error = self._post("/api/guardrail/apply", stale_body)
        self.assertEqual(status, 409)
        self.assertEqual(error["code"], "BATCH_VERSION_CONFLICT")
        self.assertEqual(error["conflicts"][0]["current_version"], 2)

        # New routes are advertised.
        status, routes = self._get("/routes")
        self.assertEqual(status, 200)
        paths = {route["path"] for route in routes["routes"]}
        self.assertIn("/api/guardrail/adjudicate", paths)
        self.assertIn("/api/experiments/revisions", paths)


if __name__ == "__main__":
    unittest.main()
