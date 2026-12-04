from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from campus_canteen_ab.auto_kill_switch import (
    AutoKillSwitchService,
    KillSwitchError,
    KillSwitchPolicy,
)
from campus_canteen_ab.canteen_exp_catalog import (
    CanteenExperimentCatalog,
    ExperimentStatus,
    StaleVersionError,
)
from campus_canteen_ab.queue_sla_monitor import SlaGuardrailResult
from campus_canteen_ab.traffic_skew_auditor import SrmAuditResult


def _make_srm(status_code: str, p_value: float = 0.5, drift: float = 1.0) -> SrmAuditResult:
    return SrmAuditResult(
        experiment_id="exp_north_lunch_stagger_v1",
        experiment_version=1,
        total_observed=1000,
        chi2_statistic=25.0 if status_code != "HEALTHY" else 0.4,
        degrees_of_freedom=2,
        p_value=p_value,
        max_relative_drift_pct=drift,
        status_code=status_code,
        is_srm_detected=(status_code != "HEALTHY"),
        severity="CRITICAL" if status_code in {"SRM_CRITICAL", "EMPTY_BUCKET"} else "OK",
        empty_bucket_arms=("stagger_ips_balanced",) if status_code == "EMPTY_BUCKET" else (),
        arm_diagnostics=(),
        reason=status_code.lower(),
    )


def _make_sla(overall_status: str) -> SlaGuardrailResult:
    return SlaGuardrailResult(
        experiment_id="exp_north_lunch_stagger_v1",
        experiment_version=1,
        cutoff_ts=1764734000,
        control_arm="control",
        overall_status=overall_status,
        breached_arms=("stagger_eta_penalized",) if overall_status == "BREACHED" else (),
        warning_arms=("stagger_eta_penalized",) if overall_status == "WARNING" else (),
        breach_reasons=("stagger_eta_penalized:wait_delta_exceeded:140.0s>=90.0s",)
        if overall_status == "BREACHED"
        else (),
        arm_summaries=(),
        historical_sample_count=30,
        evaluation_sample_count=60,
        future_events_excluded_from_baseline=60,
        stall_baselines={},
    )


class TestAutoKillSwitch(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "killswitch.sqlite3"
        self.catalog = CanteenExperimentCatalog(self.db_path)
        cfg = Path(__file__).resolve().parents[1] / "configs" / "canteen_experiments.json"
        self.catalog.bootstrap_from_config(cfg)
        self.service = AutoKillSwitchService(
            catalog=self.catalog,
            db_path=self.db_path,
            policy=KillSwitchPolicy(require_consecutive_warnings=2),
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_trap26_kill_switch_version_bump_rejects_stale_write(self) -> None:
        # TRAP-26: automatic rollback increments version and blocks stale concurrent status/weight overwrites
        decision = self.service.evaluate_and_apply(
            experiment_id="exp_north_lunch_stagger_v1",
            expected_version=1,
            srm_result=_make_srm("HEALTHY"),
            sla_result=_make_sla("BREACHED"),
            actor="guardrail_daemon",
        )
        self.assertTrue(decision.triggered)
        self.assertEqual(decision.action, "TRIGGER_ROLLBACK")
        self.assertEqual(decision.previous_version, 1)
        self.assertEqual(decision.new_version, 2)
        self.assertEqual(decision.new_status, ExperimentStatus.KILLED_FALLBACK_CONTROL.value)

        with self.assertRaises(StaleVersionError):
            self.service.evaluate_and_apply(
                experiment_id="exp_north_lunch_stagger_v1",
                expected_version=1,
                srm_result=_make_srm("HEALTHY"),
                sla_result=_make_sla("HEALTHY"),
                actor="stale_worker",
            )

        with self.assertRaises(StaleVersionError):
            self.catalog.update_experiment_weights(
                experiment_id="exp_north_lunch_stagger_v1",
                arm_weights={"control": 0.34, "stagger_eta_penalized": 0.33, "stagger_ips_balanced": 0.33},
                expected_version=1,
                actor="stale_console",
            )

        events = self.service.list_events("exp_north_lunch_stagger_v1")
        self.assertTrue(any(item.action == "STALE_WRITE_REJECTED" for item in events))

    def test_srm_critical_triggers_immediate_control_rollback(self) -> None:
        decision = self.service.evaluate_and_apply(
            experiment_id="exp_north_lunch_stagger_v1",
            expected_version=1,
            srm_result=_make_srm("SRM_CRITICAL", p_value=0.00001, drift=24.5),
            sla_result=_make_sla("HEALTHY"),
        )
        self.assertTrue(decision.triggered)
        self.assertEqual(decision.action, "TRIGGER_ROLLBACK")
        exp = self.catalog.get_experiment("exp_north_lunch_stagger_v1")
        self.assertEqual(exp.status, ExperimentStatus.KILLED_FALLBACK_CONTROL)
        self.assertAlmostEqual(exp.arm_weight_map()["control"], 1.0, places=6)

    def test_consecutive_warnings_escalate_to_rollback_on_second_hit(self) -> None:
        first = self.service.evaluate_and_apply(
            experiment_id="exp_north_lunch_stagger_v1",
            expected_version=1,
            srm_result=_make_srm("HEALTHY"),
            sla_result=_make_sla("WARNING"),
        )
        self.assertFalse(first.triggered)
        self.assertEqual(first.action, "WATCH_DEGRADED")
        self.assertEqual(first.consecutive_warning_count, 1)

        second = self.service.evaluate_and_apply(
            experiment_id="exp_north_lunch_stagger_v1",
            expected_version=1,
            srm_result=_make_srm("HEALTHY"),
            sla_result=_make_sla("WARNING"),
        )
        self.assertTrue(second.triggered)
        self.assertEqual(second.action, "TRIGGER_ROLLBACK")
        self.assertEqual(second.new_version, 2)

    def test_healthy_cycle_resets_warning_streak(self) -> None:
        self.service.evaluate_and_apply(
            experiment_id="exp_north_lunch_stagger_v1",
            expected_version=1,
            srm_result=_make_srm("HEALTHY"),
            sla_result=_make_sla("WARNING"),
        )
        recovered = self.service.evaluate_and_apply(
            experiment_id="exp_north_lunch_stagger_v1",
            expected_version=1,
            srm_result=_make_srm("HEALTHY"),
            sla_result=_make_sla("HEALTHY"),
        )
        self.assertEqual(recovered.action, "KEEP_RUNNING")
        self.assertEqual(recovered.consecutive_warning_count, 0)

    def test_already_killed_experiment_returns_idempotent_decision(self) -> None:
        self.service.evaluate_and_apply(
            experiment_id="exp_north_lunch_stagger_v1",
            expected_version=1,
            srm_result=_make_srm("EMPTY_BUCKET", p_value=0.0, drift=100.0),
        )
        again = self.service.evaluate_and_apply(
            experiment_id="exp_north_lunch_stagger_v1",
            expected_version=2,
            srm_result=_make_srm("EMPTY_BUCKET", p_value=0.0, drift=100.0),
        )
        self.assertEqual(again.action, "ALREADY_KILLED")
        self.assertFalse(again.triggered)
        self.assertEqual(again.new_version, 2)

    def test_manual_recovery_requires_latest_version_and_restores_active(self) -> None:
        self.service.evaluate_and_apply(
            experiment_id="exp_north_lunch_stagger_v1",
            expected_version=1,
            sla_result=_make_sla("BREACHED"),
        )
        recovered = self.service.manual_recover_experiment(
            experiment_id="exp_north_lunch_stagger_v1",
            expected_version=2,
            restored_weights={"control": 0.5, "stagger_eta_penalized": 0.25, "stagger_ips_balanced": 0.25},
            actor="canteen_lead",
            reason="fixed_kitchen_throughput_feature",
        )
        self.assertEqual(recovered.action, "MANUAL_RECOVER")
        self.assertEqual(recovered.new_status, ExperimentStatus.ACTIVE.value)
        self.assertEqual(recovered.new_version, 4)

    def test_manual_recovery_blank_reason_raises_error(self) -> None:
        with self.assertRaises(KillSwitchError):
            self.service.manual_recover_experiment(
                experiment_id="exp_north_lunch_stagger_v1",
                expected_version=1,
                restored_weights={"control": 0.5, "stagger_eta_penalized": 0.5},
                actor="canteen_lead",
                reason="   ",
            )


if __name__ == "__main__":
    unittest.main()
