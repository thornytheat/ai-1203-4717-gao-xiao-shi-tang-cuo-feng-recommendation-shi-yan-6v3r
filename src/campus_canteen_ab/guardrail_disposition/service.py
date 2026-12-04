from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

from campus_canteen_ab.canteen_exp_catalog.contracts import (
    BatchStaleVersionError,
    CanteenExperiment,
    MealOverrideChange,
)
from campus_canteen_ab.canteen_exp_catalog.service import CanteenExperimentCatalog
from campus_canteen_ab.queue_sla_monitor.contracts import (
    GuardrailThresholds,
    QueueTelemetryEvent,
)
from campus_canteen_ab.queue_sla_monitor.service import _mean_and_std, _percentile

from .contracts import (
    ACTION_COORDINATED_ROLLBACK,
    ACTION_LOCAL_PUSH_STOP,
    ACTION_NO_ACTION,
    BATCH_STATUS_APPLIED,
    BATCH_STATUS_NO_ACTION,
    BATCH_STATUS_REJECTED_STALE,
    BATCH_STATUS_REPLAYED,
    ACTION_RECORD_APPLIED,
    ACTION_RECORD_REJECTED,
    DispositionBatchReceipt,
    DispositionBatchRequest,
    DispositionItem,
    DispositionItemReceipt,
    GuardrailActionRecord,
    GuardrailDispositionOutcome,
    GuardrailDispositionPolicy,
    GuardrailDispositionError,
    BatchVersionConflictError,
    StallGuardrailReport,
    StallQueueEvidence,
    VersionConflict,
    canonical_json,
    derive_idempotency_key,
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _evidence_digest(payload: Mapping[str, Any]) -> str:
    import hashlib

    return hashlib.sha256(canonical_json(dict(payload)).encode("utf-8")).hexdigest()


class StallGuardrailEvaluator:
    """Evaluate queue SLA at ``(meal_period, stall_id)`` granularity.

    Unlike :class:`QueueSlaMonitor.evaluate_experiment_sla` which averages all
    stalls of an arm, this evaluator keeps every stall's own historical baseline
    and verification gate, so a single lunch stall surge cannot be diluted by
    healthy stalls in the experiment average.
    """

    def __init__(
        self,
        thresholds: GuardrailThresholds | None = None,
        policy: GuardrailDispositionPolicy | None = None,
    ) -> None:
        self.thresholds = thresholds or GuardrailThresholds()
        self.policy = policy or GuardrailDispositionPolicy()

    def _select_meal_events(
        self,
        experiment: CanteenExperiment,
        events: Sequence[QueueTelemetryEvent],
        meal_period: str,
        meal_time_windows: Mapping[str, tuple[int, int]] | None,
    ) -> list[QueueTelemetryEvent]:
        selected: list[QueueTelemetryEvent] = []
        windows = dict(meal_time_windows or {})
        for event in events:
            if event.experiment_id != experiment.experiment_id:
                continue
            if not meal_period:
                selected.append(event)
                continue
            if event.meal_period == meal_period:
                selected.append(event)
                continue
            if event.meal_period:
                continue
            # Untagged telemetry: fall back to an explicit meal time window when
            # provided; otherwise the caller is expected to have pre-filtered and
            # the events are accepted (backward compatible with existing feeds).
            window = windows.get(meal_period)
            if window is None or window[0] <= event.event_ts < window[1]:
                selected.append(event)
        return selected

    def evaluate(
        self,
        experiment: CanteenExperiment,
        events: Sequence[QueueTelemetryEvent],
        cutoff_ts: int,
        meal_period: str,
        meal_time_windows: Mapping[str, tuple[int, int]] | None = None,
        srm_status: str | None = None,
        evaluated_at: str | None = None,
    ) -> StallGuardrailReport:
        if cutoff_ts <= 0:
            raise GuardrailDispositionError(f"cutoff_ts must be positive, got {cutoff_ts}")
        meal_period = str(meal_period or "").strip()
        if not meal_period:
            raise GuardrailDispositionError("meal_period is required for meal-scoped guardrail evaluation")
        timestamp = evaluated_at or _utc_now_iso()
        policy = self.policy
        thresholds = self.thresholds

        meal_events = self._select_meal_events(
            experiment, events, meal_period, meal_time_windows
        )

        # Reuse the strict historical truncation / per-stall baseline machinery
        # (TRAP-42): history is event_ts < cutoff_ts only.
        from campus_canteen_ab.queue_sla_monitor.service import fit_historical_baselines

        baselines, _hist_count, _future_excluded = fit_historical_baselines(
            meal_events,
            cutoff_ts=cutoff_ts,
            n_folds=thresholds.oof_folds,
        )

        eval_events = [item for item in meal_events if item.event_ts >= cutoff_ts]
        by_stall: dict[str, list[QueueTelemetryEvent]] = defaultdict(list)
        for item in eval_events:
            by_stall[item.stall_id].append(item)

        evidence_list: list[StallQueueEvidence] = []
        for stall_id in sorted(by_stall):
            stall_events = sorted(by_stall[stall_id], key=lambda item: item.event_id)
            waits = [item.wait_seconds for item in stall_events]
            avg_wait, _std = _mean_and_std(waits)
            p90_wait = _percentile(waits, 0.90)
            cancel_rate = sum(1 for item in stall_events if item.cancelled) / float(len(stall_events))

            baseline = baselines.get(stall_id)
            hist_count = int(baseline.sample_count if baseline is not None else 0)
            base_mean = float(baseline.mean_wait_sec if baseline is not None else 0.0)
            base_p90 = float(baseline.p90_wait_sec if baseline is not None else 0.0)
            base_cancel = float(baseline.cancel_rate if baseline is not None else 0.0)
            residual = avg_wait - base_mean if baseline is not None else 0.0
            cancel_delta = cancel_rate - base_cancel if baseline is not None else 0.0

            ts_values = [item.event_ts for item in stall_events]
            max_ts = max(ts_values) if ts_values else cutoff_ts
            span_sec = max_ts - cutoff_ts

            verification_reasons: list[str] = []
            count_ok = len(stall_events) >= policy.min_stall_eval_events
            hist_ok = hist_count >= policy.min_stall_history_events
            span_ok = 0 <= span_sec <= policy.evidence_max_span_sec
            if not count_ok:
                verification_reasons.append(
                    f"eval_samples_below_min:{len(stall_events)}<{policy.min_stall_eval_events}"
                )
            if not hist_ok:
                verification_reasons.append(
                    f"history_samples_below_min:{hist_count}<{policy.min_stall_history_events}"
                )
            if not span_ok:
                verification_reasons.append(
                    f"evidence_span_out_of_range:{span_sec}s"
                )
            verifiable = count_ok and hist_ok and span_ok

            hard_reasons: list[str] = []
            warning_reasons: list[str] = []

            if hist_ok and residual >= thresholds.max_avg_wait_delta_sec:
                hard_reasons.append(
                    f"stall_wait_residual_exceeded:{residual:.1f}s>={thresholds.max_avg_wait_delta_sec:.1f}s"
                )
            elif hist_ok and residual >= thresholds.warning_avg_wait_delta_sec:
                warning_reasons.append(
                    f"stall_wait_residual_warning:{residual:.1f}s>={thresholds.warning_avg_wait_delta_sec:.1f}s"
                )

            if p90_wait >= thresholds.max_p90_wait_sec:
                hard_reasons.append(
                    f"stall_p90_exceeded:{p90_wait:.1f}s>={thresholds.max_p90_wait_sec:.1f}s"
                )

            if hist_ok and cancel_delta >= thresholds.max_cancel_rate_delta:
                hard_reasons.append(
                    f"stall_cancel_delta_exceeded:{cancel_delta:.4f}>={thresholds.max_cancel_rate_delta:.4f}"
                )
            elif hist_ok and cancel_delta >= thresholds.warning_cancel_rate_delta:
                warning_reasons.append(
                    f"stall_cancel_delta_warning:{cancel_delta:.4f}>={thresholds.warning_cancel_rate_delta:.4f}"
                )

            if cancel_rate >= thresholds.max_absolute_cancel_rate:
                hard_reasons.append(
                    f"stall_absolute_cancel_exceeded:{cancel_rate:.4f}>={thresholds.max_absolute_cancel_rate:.4f}"
                )

            breached = bool(hard_reasons)
            warning = (not breached) and bool(warning_reasons)

            evidence_payload = {
                "stall_id": stall_id,
                "meal_period": meal_period,
                "cutoff_ts": cutoff_ts,
                "event_ids": [item.event_id for item in stall_events],
                "avg_wait_sec": round(avg_wait, 6),
                "p90_wait_sec": round(p90_wait, 6),
                "cancel_rate": round(cancel_rate, 6),
                "baseline_mean_wait_sec": round(base_mean, 6),
            }
            evidence_list.append(
                StallQueueEvidence(
                    stall_id=stall_id,
                    meal_period=meal_period,
                    evaluation_sample_count=len(stall_events),
                    historical_sample_count=hist_count,
                    avg_wait_sec=avg_wait,
                    p90_wait_sec=p90_wait,
                    cancel_rate=cancel_rate,
                    baseline_mean_wait_sec=base_mean,
                    baseline_p90_wait_sec=base_p90,
                    baseline_cancel_rate=base_cancel,
                    wait_residual_sec=residual,
                    cancel_delta_vs_baseline=cancel_delta,
                    breached=breached,
                    warning=warning,
                    verifiable=verifiable,
                    breach_reasons=tuple(hard_reasons + warning_reasons),
                    verification_reasons=tuple(verification_reasons),
                    event_ids=tuple(item.event_id for item in stall_events),
                    evidence_sha256=_evidence_digest(evidence_payload),
                )
            )

        evidence_tuple = tuple(evidence_list)
        target_set = set(experiment.target_stalls)
        verifiable_breached = [item for item in evidence_tuple if item.breached and item.verifiable]
        unverifiable_breach = [item for item in evidence_tuple if item.breached and not item.verifiable]
        warning_stalls = tuple(item.stall_id for item in evidence_tuple if item.warning)
        usable_stalls = {
            item.stall_id for item in evidence_tuple if item.verifiable and not item.breached
        }

        actionable_breached = [
            item.stall_id for item in verifiable_breached if item.stall_id in target_set
        ]
        target_unverifiable = [
            item.stall_id for item in unverifiable_breach if item.stall_id in target_set
        ]
        remaining_basis = tuple(
            stall_id
            for stall_id in experiment.target_stalls
            if stall_id in usable_stalls and stall_id not in set(actionable_breached)
        )

        decision_reasons: list[str] = []
        srm_hard = srm_status in {"SRM_CRITICAL", "EMPTY_BUCKET"}
        recommended = ACTION_NO_ACTION
        overall_status = "HEALTHY"

        if srm_hard:
            recommended = ACTION_COORDINATED_ROLLBACK
            overall_status = "BREACHED"
            decision_reasons.append(f"srm_hard_status:{srm_status}")

        if verifiable_breached or unverifiable_breach:
            if overall_status != "BREACHED":
                overall_status = "BREACHED"
            for item in verifiable_breached:
                decision_reasons.append(
                    f"verifiable_stall_breach:{item.stall_id}:{','.join(item.breach_reasons)}"
                )
            for item in unverifiable_breach:
                decision_reasons.append(
                    f"unverifiable_stall_signal:{item.stall_id}:{','.join(item.breach_reasons)}"
                    f"[{','.join(item.verification_reasons)}]"
                )

            if not srm_hard:
                escalate: list[str] = []
                if target_unverifiable:
                    escalate.append(
                        "unverifiable_breach_cannot_bound_blast_radius:stalls="
                        + ",".join(target_unverifiable)
                    )
                if actionable_breached:
                    ratio = len(actionable_breached) / float(len(experiment.target_stalls) or 1)
                    if ratio >= policy.coordinated_breach_ratio:
                        escalate.append(
                            f"breach_ratio_too_large:{len(actionable_breached)}/{len(experiment.target_stalls)}"
                            f"={ratio:.2f}>={policy.coordinated_breach_ratio:.2f}"
                        )
                    if len(actionable_breached) > policy.max_local_stop_stalls:
                        escalate.append(
                            f"local_stop_stall_count_exceeded:{len(actionable_breached)}"
                            f">{policy.max_local_stop_stalls}"
                        )
                    if len(remaining_basis) < policy.min_remaining_ranking_stalls:
                        escalate.append(
                            f"ranking_basis_insufficient_after_stop:remaining="
                            f"{len(remaining_basis)}<{policy.min_remaining_ranking_stalls}"
                            f":stalls={','.join(remaining_basis) or 'none'}"
                        )

                if escalate:
                    recommended = ACTION_COORDINATED_ROLLBACK
                    decision_reasons.extend(f"coordinated:{reason}" for reason in escalate)
                elif actionable_breached:
                    recommended = ACTION_LOCAL_PUSH_STOP
                    decision_reasons.append(
                        f"local_stop_sufficient:stalls={','.join(actionable_breached)}"
                        f";remaining_verifiable_basis={','.join(remaining_basis)}"
                    )

        elif warning_stalls:
            overall_status = "WARNING"
            decision_reasons.append(f"stall_warnings_only:{','.join(warning_stalls)}")
        elif not eval_events:
            overall_status = "INSUFFICIENT_DATA"
            decision_reasons.append("no_evaluation_window_events_for_meal")
        else:
            decision_reasons.append("all_stall_evidence_healthy")

        digest_payload = {
            "experiment_id": experiment.experiment_id,
            "experiment_version": experiment.version,
            "meal_period": meal_period,
            "cutoff_ts": cutoff_ts,
            "recommended_action": recommended,
            "stalls": [item.to_dict() for item in evidence_tuple],
        }

        return StallGuardrailReport(
            experiment_id=experiment.experiment_id,
            experiment_version=experiment.version,
            canteen_id=experiment.canteen_id,
            meal_period=meal_period,
            cutoff_ts=cutoff_ts,
            evaluated_at=timestamp,
            recommended_action=recommended,
            overall_status=overall_status,
            stall_evidence=evidence_tuple,
            breached_stalls=tuple(item.stall_id for item in verifiable_breached),
            warning_stalls=warning_stalls,
            unverifiable_stalls=tuple(item.stall_id for item in unverifiable_breach),
            healthy_stalls=tuple(
                item.stall_id for item in evidence_tuple if item.verifiable and not item.breached
            ),
            target_stalls=tuple(experiment.target_stalls),
            remaining_verifiable_stalls=remaining_basis,
            decision_reasons=tuple(decision_reasons),
            policy=policy.to_dict(),
            evidence_digest=_evidence_digest(digest_payload),
        )


class GuardrailDispositionService:
    """Adjudicate stall evidence and apply idempotent, version-checked batches."""

    def __init__(
        self,
        catalog: CanteenExperimentCatalog,
        db_path: str | Path | None = None,
        policy: GuardrailDispositionPolicy | None = None,
        thresholds: GuardrailThresholds | None = None,
    ) -> None:
        self.catalog = catalog
        self.db_path = Path(db_path) if db_path is not None else catalog.db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.policy = policy or GuardrailDispositionPolicy()
        self.evaluator = StallGuardrailEvaluator(thresholds=thresholds, policy=self.policy)
        self._initialize_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _initialize_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS guardrail_disposition_batches (
                    idempotency_key TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    actor TEXT NOT NULL,
                    meal_period TEXT NOT NULL,
                    request_json TEXT NOT NULL,
                    receipt_json TEXT NOT NULL,
                    replay_count INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS guardrail_actions (
                    action_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    action_key TEXT NOT NULL UNIQUE,
                    idempotency_key TEXT NOT NULL,
                    batch_status TEXT NOT NULL,
                    experiment_id TEXT NOT NULL,
                    meal_period TEXT NOT NULL,
                    action TEXT NOT NULL,
                    stall_ids_json TEXT NOT NULL,
                    expected_versions_json TEXT NOT NULL,
                    before_versions_json TEXT NOT NULL,
                    after_versions_json TEXT NOT NULL,
                    state_rows_written INTEGER NOT NULL DEFAULT 0,
                    linked INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL,
                    reasons_json TEXT NOT NULL,
                    evidence_json TEXT NOT NULL DEFAULT '{}',
                    actor TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_guardrail_action_experiment
                    ON guardrail_actions(experiment_id, meal_period);
                CREATE INDEX IF NOT EXISTS idx_guardrail_action_batch
                    ON guardrail_actions(idempotency_key);
                """
            )

    # ---- evaluation / adjudication ----------------------------------------

    def evaluate_stall_guardrails(
        self,
        experiment_id: str,
        events: Sequence[QueueTelemetryEvent],
        cutoff_ts: int,
        meal_period: str,
        meal_time_windows: Mapping[str, tuple[int, int]] | None = None,
        srm_status: str | None = None,
    ) -> StallGuardrailReport:
        experiment = self.catalog.get_experiment(experiment_id)
        return self.evaluator.evaluate(
            experiment=experiment,
            events=events,
            cutoff_ts=cutoff_ts,
            meal_period=meal_period,
            meal_time_windows=meal_time_windows,
            srm_status=srm_status,
        )

    def resolve_linked_experiments(
        self,
        primary: CanteenExperiment,
        meal_period: str,
    ) -> list[CanteenExperiment]:
        """Downstream layer experiments in the same canteen/meal (联动范围).

        Uses the catalog dependency edges (e.g. ``layer_stagger_rank ->
        layer_pickup_eta`` where ranking feeds the pickup countdown card).
        """
        snapshot = self.catalog.export_snapshot()
        adjacency: dict[str, set[str]] = defaultdict(set)
        for upstream_id, downstream_id, _relation in snapshot.dependency_edges:
            adjacency[upstream_id].add(downstream_id)

        closure: set[str] = set()
        stack = [primary.layer_id]
        while stack:
            current = stack.pop()
            for next_layer in adjacency.get(current, ()):  # noqa: SIM118
                if next_layer not in closure:
                    closure.add(next_layer)
                    stack.append(next_layer)

        linked: list[CanteenExperiment] = []
        for exp in sorted(snapshot.experiments.values(), key=lambda item: item.experiment_id):
            if exp.experiment_id == primary.experiment_id:
                continue
            if exp.layer_id not in closure:
                continue
            if exp.canteen_id != primary.canteen_id:
                continue
            if meal_period not in exp.meal_periods:
                continue
            if exp.status.value not in {"ACTIVE", "PAUSED"}:
                continue
            linked.append(exp)
        return linked

    def build_batch_request(
        self,
        report: StallGuardrailReport,
        experiment: CanteenExperiment,
        *,
        idempotency_key: str | None = None,
        actor: str = "guardrail_daemon",
        source: str = "stall_guardrail",
        include_linked: bool | None = None,
    ) -> DispositionBatchRequest:
        if report.recommended_action == ACTION_NO_ACTION:
            key = idempotency_key or derive_idempotency_key(
                {"report_digest": report.evidence_digest, "action": ACTION_NO_ACTION}
            )
            return DispositionBatchRequest(
                idempotency_key=key,
                meal_period=report.meal_period,
                items=(),
                actor=actor,
                source=source,
                note="no_action",
            )

        target_set = set(experiment.target_stalls)
        if report.recommended_action == ACTION_LOCAL_PUSH_STOP:
            stall_ids = tuple(s for s in report.breached_stalls if s in target_set)
            primary_item = DispositionItem(
                experiment_id=experiment.experiment_id,
                meal_period=report.meal_period,
                action=ACTION_LOCAL_PUSH_STOP,
                stall_ids=stall_ids,
                expected_version=experiment.version,
                linked=False,
                reason="; ".join(report.decision_reasons),
            )
            items = [primary_item]
        else:
            primary_item = DispositionItem(
                experiment_id=experiment.experiment_id,
                meal_period=report.meal_period,
                action=ACTION_COORDINATED_ROLLBACK,
                stall_ids=(),
                expected_version=experiment.version,
                linked=False,
                reason="; ".join(report.decision_reasons),
            )
            items = [primary_item]
            should_link = self.policy.enable_linked_rollback if include_linked is None else include_linked
            if should_link:
                for linked_exp in self.resolve_linked_experiments(experiment, report.meal_period):
                    items.append(
                        DispositionItem(
                            experiment_id=linked_exp.experiment_id,
                            meal_period=report.meal_period,
                            action=ACTION_COORDINATED_ROLLBACK,
                            stall_ids=(),
                            expected_version=linked_exp.version,
                            linked=True,
                            reason=f"linked_downstream_of:{experiment.experiment_id}",
                        )
                    )

        key = idempotency_key or derive_idempotency_key(
            {
                "report_digest": report.evidence_digest,
                "items": [item.to_dict() for item in items],
            }
        )
        return DispositionBatchRequest(
            idempotency_key=key,
            meal_period=report.meal_period,
            items=tuple(items),
            actor=actor,
            source=source,
            note=report.recommended_action,
        )

    def adjudicate(
        self,
        experiment_id: str,
        events: Sequence[QueueTelemetryEvent],
        cutoff_ts: int,
        meal_period: str,
        *,
        idempotency_key: str | None = None,
        actor: str = "guardrail_daemon",
        apply: bool = True,
        srm_status: str | None = None,
        meal_time_windows: Mapping[str, tuple[int, int]] | None = None,
        include_linked: bool | None = None,
        evidence_by_experiment: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> GuardrailDispositionOutcome:
        """Evaluate stall evidence, build the batch and optionally apply it."""
        experiment = self.catalog.get_experiment(experiment_id)
        report = self.evaluator.evaluate(
            experiment=experiment,
            events=events,
            cutoff_ts=cutoff_ts,
            meal_period=meal_period,
            meal_time_windows=meal_time_windows,
            srm_status=srm_status,
        )
        request = self.build_batch_request(
            report=report,
            experiment=experiment,
            idempotency_key=idempotency_key,
            actor=actor,
            include_linked=include_linked,
        )
        receipt = (
            self.apply_batch(request, evidence_by_experiment=evidence_by_experiment)
            if apply
            else None
        )
        return GuardrailDispositionOutcome(
            report=report,
            batch_request=request,
            receipt=receipt,
        )

    # ---- persistence / apply ----------------------------------------------

    def _load_batch_row(self, key: str) -> sqlite3.Row | None:
        with self._connect() as conn:
            return conn.execute(
                "SELECT * FROM guardrail_disposition_batches WHERE idempotency_key = ?",
                (key,),
            ).fetchone()

    def _bump_replay_count(self, key: str) -> int:
        timestamp = _utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE guardrail_disposition_batches
                SET replay_count = replay_count + 1, updated_at = ?
                WHERE idempotency_key = ?
                """,
                (timestamp, key),
            )
            row = conn.execute(
                "SELECT replay_count FROM guardrail_disposition_batches WHERE idempotency_key = ?",
                (key,),
            ).fetchone()
        return int(row["replay_count"]) if row else 1

    def _persist_batch(
        self,
        request: DispositionBatchRequest,
        receipt: DispositionBatchReceipt,
    ) -> None:
        timestamp = receipt.created_at or _utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO guardrail_disposition_batches (
                    idempotency_key, status, actor, meal_period, request_json,
                    receipt_json, replay_count, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(idempotency_key) DO UPDATE SET
                    status = excluded.status,
                    receipt_json = excluded.receipt_json,
                    updated_at = excluded.updated_at
                """,
                (
                    request.idempotency_key,
                    receipt.status,
                    request.actor,
                    request.meal_period,
                    json.dumps(request.to_dict(), ensure_ascii=False),
                    json.dumps(receipt.to_dict(), ensure_ascii=False),
                    receipt.replay_count,
                    timestamp,
                    timestamp,
                ),
            )

    def _insert_action_records(
        self,
        request: DispositionBatchRequest,
        receipt: DispositionBatchReceipt,
        *,
        status: str,
        evidence_by_experiment: Mapping[str, Mapping[str, Any]] | None = None,
        conflicts: Sequence[VersionConflict] = (),
    ) -> None:
        evidence_map = dict(evidence_by_experiment or {})
        conflict_map = {item.experiment_id: item for item in conflicts}
        timestamp = receipt.created_at or _utc_now_iso()
        with self._connect() as conn:
            for item_receipt in receipt.items:
                item = next(
                    (candidate for candidate in request.items if candidate.experiment_id == item_receipt.experiment_id),
                    None,
                )
                action_key = f"{request.idempotency_key}::{item_receipt.experiment_id}::{item_receipt.meal_period}::{item_receipt.action}"
                expected_versions = {item_receipt.experiment_id: item_receipt.previous_version}
                before_versions = {item_receipt.experiment_id: item_receipt.previous_version}
                after_versions = {item_receipt.experiment_id: item_receipt.new_version}
                reasons = list(item_receipt.reasons)
                linked = item_receipt.linked
                stall_ids = list(item_receipt.stall_ids)
                state_rows = item_receipt.state_rows_written
                conn.execute(
                    """
                    INSERT OR IGNORE INTO guardrail_actions (
                        action_key, idempotency_key, batch_status, experiment_id, meal_period,
                        action, stall_ids_json, expected_versions_json, before_versions_json,
                        after_versions_json, state_rows_written, linked, status, reasons_json,
                        evidence_json, actor, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        action_key,
                        request.idempotency_key,
                        receipt.status,
                        item_receipt.experiment_id,
                        item_receipt.meal_period,
                        item_receipt.action,
                        json.dumps(stall_ids, ensure_ascii=False),
                        json.dumps(expected_versions),
                        json.dumps(before_versions),
                        json.dumps(after_versions),
                        state_rows,
                        1 if linked else 0,
                        status,
                        json.dumps(reasons, ensure_ascii=False),
                        json.dumps(evidence_map.get(item_receipt.experiment_id, {}), ensure_ascii=False),
                        request.actor,
                        timestamp,
                    ),
                )

            for item in request.items:
                if any(r.experiment_id == item.experiment_id for r in receipt.items):
                    continue
                conflict = conflict_map.get(item.experiment_id)
                action_key = (
                    f"{request.idempotency_key}::{item.experiment_id}::{item.meal_period}::"
                    f"{item.action}::REJECTED"
                )
                expected_version = item.expected_version or (
                    conflict.expected_version if conflict else 0
                )
                current_version = conflict.current_version if conflict else expected_version
                conn.execute(
                    """
                    INSERT OR IGNORE INTO guardrail_actions (
                        action_key, idempotency_key, batch_status, experiment_id, meal_period,
                        action, stall_ids_json, expected_versions_json, before_versions_json,
                        after_versions_json, state_rows_written, linked, status, reasons_json,
                        evidence_json, actor, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        action_key,
                        request.idempotency_key,
                        BATCH_STATUS_REJECTED_STALE,
                        item.experiment_id,
                        item.meal_period,
                        item.action,
                        json.dumps(list(item.stall_ids), ensure_ascii=False),
                        json.dumps({item.experiment_id: expected_version}),
                        json.dumps({item.experiment_id: expected_version}),
                        json.dumps({item.experiment_id: current_version}),
                        0,
                        1 if item.linked else 0,
                        ACTION_RECORD_REJECTED,
                        json.dumps(
                            [
                                f"batch_version_conflict:expected={expected_version}:current={current_version}",
                            ],
                            ensure_ascii=False,
                        ),
                        json.dumps(evidence_map.get(item.experiment_id, {}), ensure_ascii=False),
                        request.actor,
                        timestamp,
                    ),
                )

    def apply_batch(
        self,
        request: DispositionBatchRequest,
        *,
        evidence_by_experiment: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> DispositionBatchReceipt:
        """Apply a disposition batch with idempotency and whole-batch version guard.

        Retrying the same ``idempotency_key`` returns the original receipt (marked
        ``replayed=True``) and never applies the disposition a second time.
        """
        key = request.idempotency_key
        existing = self._load_batch_row(key)
        if existing is not None:
            stored = DispositionBatchReceipt.from_dict(json.loads(existing["receipt_json"]))
            replay_count = self._bump_replay_count(key)
            if stored.status == BATCH_STATUS_REJECTED_STALE:
                raise BatchVersionConflictError(stored.conflicts)
            return DispositionBatchReceipt(
                idempotency_key=stored.idempotency_key,
                status=BATCH_STATUS_REPLAYED,
                applied=stored.applied,
                replayed=True,
                actor=stored.actor,
                meal_period=stored.meal_period,
                items=stored.items,
                conflicts=stored.conflicts,
                decision_reasons=stored.decision_reasons,
                created_at=stored.created_at,
                replay_count=replay_count,
            )

        timestamp = _utc_now_iso()
        if not request.items:
            receipt = DispositionBatchReceipt(
                idempotency_key=key,
                status=BATCH_STATUS_NO_ACTION,
                applied=False,
                replayed=False,
                actor=request.actor,
                meal_period=request.meal_period,
                items=(),
                decision_reasons=("no_disposition_required",),
                created_at=timestamp,
            )
            self._persist_batch(request, receipt)
            return receipt

        changes: list[MealOverrideChange] = []
        for item in request.items:
            expected_version = item.expected_version
            if expected_version <= 0:
                current = self.catalog.get_experiment(item.experiment_id)
                expected_version = current.version
            action_key = f"{key}::{item.experiment_id}::{item.meal_period}"
            changes.append(
                MealOverrideChange(
                    experiment_id=item.experiment_id,
                    meal_period=item.meal_period,
                    action=item.action,
                    stall_ids=tuple(item.stall_ids),
                    expected_version=int(expected_version),
                    actor=request.actor,
                    reason=(
                        f"guardrail_{item.action}:meal={item.meal_period}"
                        + (f":stalls={','.join(item.stall_ids)}" if item.stall_ids else "")
                        + (f":linked={item.experiment_id}" if item.linked else "")
                        + (f":{item.reason[:240]}" if item.reason else "")
                    ),
                    action_key=action_key,
                )
            )

        try:
            catalog_receipts = self.catalog.apply_meal_overrides_batch(changes)
        except BatchStaleVersionError as exc:
            conflicts = tuple(
                VersionConflict(
                    experiment_id=conflict.experiment_id,
                    expected_version=conflict.expected_version,
                    current_version=conflict.current_version,
                )
                for conflict in exc.conflicts
            )
            receipt = DispositionBatchReceipt(
                idempotency_key=key,
                status=BATCH_STATUS_REJECTED_STALE,
                applied=False,
                replayed=False,
                actor=request.actor,
                meal_period=request.meal_period,
                items=(),
                conflicts=conflicts,
                decision_reasons=(
                    "batch_rejected_whole_due_to_version_drift",
                    *[
                        f"{c.experiment_id}:expected={c.expected_version}:current={c.current_version}"
                        for c in conflicts
                    ],
                ),
                created_at=timestamp,
            )
            self._persist_batch(request, receipt)
            self._insert_action_records(
                request,
                receipt,
                status=ACTION_RECORD_REJECTED,
                evidence_by_experiment=evidence_by_experiment,
                conflicts=conflicts,
            )
            raise BatchVersionConflictError(conflicts) from exc

        item_receipts: list[DispositionItemReceipt] = []
        for item, catalog_receipt in zip(request.items, catalog_receipts):
            state_rows = len(item.stall_ids) if item.action == ACTION_LOCAL_PUSH_STOP else 1
            item_receipts.append(
                DispositionItemReceipt(
                    experiment_id=item.experiment_id,
                    meal_period=item.meal_period,
                    action=item.action,
                    stall_ids=tuple(item.stall_ids),
                    previous_version=catalog_receipt.previous_version,
                    new_version=catalog_receipt.new_version,
                    linked=item.linked,
                    state_rows_written=state_rows,
                    reasons=tuple(
                        reason
                        for reason in (item.reason, catalog_receipt.reason)
                        if reason
                    ),
                )
            )

        receipt = DispositionBatchReceipt(
            idempotency_key=key,
            status=BATCH_STATUS_APPLIED,
            applied=True,
            replayed=False,
            actor=request.actor,
            meal_period=request.meal_period,
            items=tuple(item_receipts),
            conflicts=(),
            decision_reasons=tuple(
                f"{item.experiment_id}:{item.action}" for item in request.items
            ),
            created_at=timestamp,
            replay_count=0,
        )
        self._persist_batch(request, receipt)
        self._insert_action_records(
            request,
            receipt,
            status=ACTION_RECORD_APPLIED,
            evidence_by_experiment=evidence_by_experiment,
        )
        return receipt

    # ---- queries -----------------------------------------------------------

    def get_batch_receipt(self, idempotency_key: str) -> DispositionBatchReceipt | None:
        row = self._load_batch_row(idempotency_key)
        if row is None:
            return None
        return DispositionBatchReceipt.from_dict(json.loads(row["receipt_json"]))

    def list_action_records(
        self,
        experiment_id: str | None = None,
        meal_period: str | None = None,
        idempotency_key: str | None = None,
    ) -> list[GuardrailActionRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if experiment_id:
            clauses.append("experiment_id = ?")
            params.append(experiment_id)
        if meal_period:
            clauses.append("meal_period = ?")
            params.append(meal_period)
        if idempotency_key:
            clauses.append("idempotency_key = ?")
            params.append(idempotency_key)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM guardrail_actions {where} ORDER BY action_id ASC",
                params,
            ).fetchall()
        records: list[GuardrailActionRecord] = []
        for row in rows:
            records.append(
                GuardrailActionRecord(
                    action_id=int(row["action_id"]),
                    action_key=row["action_key"],
                    idempotency_key=row["idempotency_key"],
                    batch_status=row["batch_status"],
                    experiment_id=row["experiment_id"],
                    meal_period=row["meal_period"],
                    action=row["action"],
                    stall_ids=tuple(json.loads(row["stall_ids_json"])),
                    expected_versions=dict(json.loads(row["expected_versions_json"])),
                    before_versions=dict(json.loads(row["before_versions_json"])),
                    after_versions=dict(json.loads(row["after_versions_json"])),
                    status=row["status"],
                    linked=bool(row["linked"]),
                    reasons=tuple(json.loads(row["reasons_json"])),
                    evidence=dict(json.loads(row["evidence_json"] or "{}")),
                    actor=row["actor"],
                    created_at=row["created_at"],
                )
            )
        return records

    def list_active_meal_overrides(
        self,
        canteen_id: str | None = None,
        meal_period: str | None = None,
    ) -> list[dict[str, Any]]:
        """Current routing-enforced meal overrides (the direct 分流 effect)."""
        experiments = self.catalog.list_experiments(canteen_id=canteen_id)
        result: list[dict[str, Any]] = []
        for exp in sorted(experiments, key=lambda item: item.experiment_id):
            for period, override in sorted(exp.meal_overrides.items()):
                if meal_period and period != meal_period:
                    continue
                result.append(
                    {
                        "experiment_id": exp.experiment_id,
                        "canteen_id": exp.canteen_id,
                        "meal_period": period,
                        "experiment_version": exp.version,
                        "status": exp.status.value,
                        "control_only": override.control_only,
                        "blocked_stalls": list(override.blocked_stalls),
                        "action_key": override.action_key,
                        "updated_at": override.updated_at,
                        "base_arm_weights": exp.arm_weight_map(),
                    }
                )
        return result

    # ---- naming aliases ----------------------------------------------------

    def apply_disposition_batch(
        self,
        request: DispositionBatchRequest,
        *,
        evidence_by_experiment: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> DispositionBatchReceipt:
        """Alias for :meth:`apply_batch`."""
        return self.apply_batch(request, evidence_by_experiment=evidence_by_experiment)

    def submit_batch(
        self,
        request: DispositionBatchRequest,
        *,
        evidence_by_experiment: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> DispositionBatchReceipt:
        """Alias for :meth:`apply_batch`."""
        return self.apply_batch(request, evidence_by_experiment=evidence_by_experiment)

    def list_actions(
        self,
        experiment_id: str | None = None,
        meal_period: str | None = None,
        idempotency_key: str | None = None,
    ) -> list[GuardrailActionRecord]:
        """Alias for :meth:`list_action_records`."""
        return self.list_action_records(
            experiment_id=experiment_id,
            meal_period=meal_period,
            idempotency_key=idempotency_key,
        )


def filter_candidates_for_guardrail(
    candidates: Sequence[Any],
    blocked_stalls: Sequence[str] = (),
    min_remaining_stalls: int = 2,
) -> tuple[tuple[Any, ...], tuple[str, ...], bool, list[str]]:
    """Remove push-stopped stalls from a ranking candidate set.

    Returns ``(kept_candidates, excluded_stall_ids, basis_verified, reasons)``.
    The basis flag is the explicit signal that the ranking / pickup-countdown
    chain still has enough verifiable stalls after a local stop.
    """
    blocked = {str(stall).strip() for stall in blocked_stalls if str(stall).strip()}
    kept: list[Any] = []
    excluded: list[str] = []
    for candidate in candidates:
        stall_id = str(getattr(candidate, "stall_id", ""))
        if stall_id in blocked:
            excluded.append(stall_id)
        else:
            kept.append(candidate)
    reasons: list[str] = []
    basis_verified = len(kept) >= max(1, int(min_remaining_stalls))
    if not basis_verified:
        reasons.append(
            f"ranking_basis_insufficient:remaining={len(kept)}<{min_remaining_stalls}"
        )
    if excluded:
        reasons.append(f"stalls_excluded_by_local_push_stop:{','.join(sorted(excluded))}")
    return tuple(kept), tuple(sorted(excluded)), basis_verified, reasons


# Naming aliases for callers that prefer an "orchestrator/action service" vocabulary.
GuardrailOrchestrator = GuardrailDispositionService
MealGuardrailOrchestrator = GuardrailDispositionService
StallGuardrailService = GuardrailDispositionService
GuardrailActionService = GuardrailDispositionService
