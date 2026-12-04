from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Sequence

from campus_canteen_ab.ab_exposure_ledger import (
    AbExposureLedger,
    AtomicExportReceipt,
    LedgerConsistencyReport,
)
from campus_canteen_ab.auto_kill_switch import (
    AutoKillSwitchService,
    KillSwitchDecision,
    KillSwitchPolicy,
)
from campus_canteen_ab.canteen_exp_catalog import (
    CanteenExperiment,
    CanteenExperimentCatalog,
    CatalogSnapshot,
    ExperimentStatus,
)
from campus_canteen_ab.guardrail_disposition import (
    BatchVersionConflictError,
    DispositionBatchRequest,
    GuardrailDispositionOutcome,
    GuardrailDispositionPolicy,
    GuardrailDispositionService,
    StallGuardrailReport,
    filter_candidates_for_guardrail,
)
from campus_canteen_ab.queue_sla_monitor import (
    DebiasedRankItem,
    GuardrailThresholds,
    QueueSlaMonitor,
    QueueTelemetryEvent,
    SlaGuardrailResult,
    StallCandidateScore,
    fuse_and_debias_candidates,
)
from campus_canteen_ab.salt_bucket_router import (
    DiningRequest,
    RoutedBatchResult,
    SaltBucketRouter,
)
from campus_canteen_ab.slot_conflict_matrix import (
    MatrixAuditReport,
    SlotConflictMatrixService,
)
from campus_canteen_ab.traffic_skew_auditor import (
    SrmAuditResult,
    TrafficSkewAuditor,
)

from .runtime_config import RuntimeConfig, load_runtime_config


class CanteenExperimentPipeline:
    def __init__(self, config: RuntimeConfig | None = None) -> None:
        self.config = config or load_runtime_config()
        self.catalog = CanteenExperimentCatalog(self.config.db_path)
        self.conflict_matrix = SlotConflictMatrixService(code_version=self.config.code_version)
        self.skew_auditor = TrafficSkewAuditor(
            alpha_warning=float(self.config.srm_settings.get("alpha_warning", 0.01)),
            alpha_critical=float(self.config.srm_settings.get("alpha_critical", 0.001)),
            min_total_samples=int(self.config.srm_settings.get("min_total_samples", 100)),
            max_relative_drift_pct=float(
                self.config.srm_settings.get("max_relative_drift_pct", 8.0)
            ),
        )
        self.sla_monitor = QueueSlaMonitor(
            thresholds=GuardrailThresholds.from_dict(self.config.queue_sla_settings)
        )
        self.kill_switch = AutoKillSwitchService(
            catalog=self.catalog,
            db_path=self.config.db_path,
            policy=KillSwitchPolicy.from_dict(self.config.kill_switch_settings),
        )
        self.guardrail = GuardrailDispositionService(
            catalog=self.catalog,
            db_path=self.config.db_path,
            policy=GuardrailDispositionPolicy.from_dict(
                self.config.guardrail_disposition_settings
            ),
            thresholds=self.sla_monitor.thresholds,
        )
        self.ledger = AbExposureLedger(self.config.db_path)
        self._router: SaltBucketRouter | None = None

    def bootstrap(self) -> dict[str, Any]:
        snapshot = self.catalog.bootstrap_from_config(self.config.experiments_config_path)
        self._router = SaltBucketRouter(
            snapshot=snapshot,
            allowed_lateness_sec=self.config.allowed_lateness_sec,
        )
        conflict_report = self.conflict_matrix.audit_conflicts(snapshot)
        return {
            "catalog_digest": snapshot.catalog_digest,
            "layer_count": len(snapshot.layers),
            "experiment_count": len(snapshot.experiments),
            "conflict_audit": conflict_report.to_dict(),
        }

    def _ensure_router(self) -> tuple[CatalogSnapshot, SaltBucketRouter]:
        snapshot = self.catalog.export_snapshot()
        if self._router is None:
            self._router = SaltBucketRouter(
                snapshot=snapshot,
                allowed_lateness_sec=self.config.allowed_lateness_sec,
            )
        else:
            self._router.refresh_snapshot(snapshot)
        return snapshot, self._router

    def audit_conflicts(self, rule_config: dict[str, Any] | None = None) -> MatrixAuditReport:
        snapshot = self.catalog.export_snapshot()
        return self.conflict_matrix.audit_conflicts(snapshot, rule_config=rule_config)

    def route_dining_batch(
        self,
        requests: Sequence[DiningRequest],
        record_to_ledger: bool = True,
        rule_config: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        snapshot, router = self._ensure_router()
        conflict_report = self.conflict_matrix.audit_conflicts(snapshot, rule_config=rule_config)
        routed: RoutedBatchResult = router.route_batch(list(requests))

        ledger_write = {"inserted": 0, "skipped_duplicates": 0}
        if record_to_ledger and routed.assignments:
            state_map = {
                exp_id: exp.status.value for exp_id, exp in snapshot.experiments.items()
            }
            ledger_write = self.ledger.record_assignments(
                assignments=routed.assignments,
                conflict_matrix_hash=conflict_report.matrix_hash,
                kill_switch_states=state_map,
            )

        enforcement: dict[str, Any] = {
            "local_push_stop_assignments": 0,
            "meal_rollback_assignments": 0,
            "blocked_stall_hits": 0,
            "by_experiment": {},
        }
        for assignment in routed.assignments:
            if assignment.guardrail_action == "LOCAL_PUSH_STOP":
                enforcement["local_push_stop_assignments"] += 1
                enforcement["blocked_stall_hits"] += len(assignment.guardrail_blocked_stalls)
            elif assignment.guardrail_action == "COORDINATED_ROLLBACK":
                enforcement["meal_rollback_assignments"] += 1
            if assignment.guardrail_action:
                bucket = enforcement["by_experiment"].setdefault(
                    assignment.experiment_id,
                    {
                        "guardrail_action": assignment.guardrail_action,
                        "assignments": 0,
                        "blocked_stalls": sorted(
                            {
                                stall
                                for item in routed.assignments
                                if item.experiment_id == assignment.experiment_id
                                for stall in item.guardrail_blocked_stalls
                            }
                        ),
                    },
                )
                bucket["assignments"] += 1

        return {
            "catalog_digest": snapshot.catalog_digest,
            "conflict_matrix_hash": conflict_report.matrix_hash,
            "has_hard_conflict": conflict_report.has_hard_conflict,
            "routed": routed.to_dict(),
            "ledger_write": ledger_write,
            "guardrail_enforcement": enforcement,
        }

    def audit_experiment_srm(
        self,
        experiment_id: str,
        observed_counts: dict[str, int] | None = None,
    ) -> SrmAuditResult:
        experiment = self.catalog.get_experiment(experiment_id)
        counts = (
            observed_counts
            if observed_counts is not None
            else self.ledger.count_arms(experiment_id, experiment_version=experiment.version)
        )
        return self.skew_auditor.audit_experiment_srm(experiment, counts)

    def evaluate_queue_sla(
        self,
        experiment_id: str,
        events: Sequence[QueueTelemetryEvent],
        cutoff_ts: int,
    ) -> SlaGuardrailResult:
        experiment = self.catalog.get_experiment(experiment_id)
        return self.sla_monitor.evaluate_experiment_sla(experiment, events, cutoff_ts=cutoff_ts)

    def rank_debiased_stalls(
        self,
        candidates: Sequence[StallCandidateScore],
        method: str = "zscore",
        blocked_stalls: Sequence[str] | None = None,
        min_remaining_stalls: int | None = None,
    ) -> tuple[DebiasedRankItem, ...]:
        raw_props = dict(self.config.fusion_settings.get("position_propensities", {}))
        prop_map = {int(key): float(val) for key, val in raw_props.items()}
        kept_candidates = list(candidates)
        if blocked_stalls:
            min_remaining = int(
                min_remaining_stalls
                if min_remaining_stalls is not None
                else self.guardrail.policy.min_remaining_ranking_stalls
            )
            kept, _excluded, _basis_ok, _reasons = filter_candidates_for_guardrail(
                candidates,
                blocked_stalls=blocked_stalls,
                min_remaining_stalls=min_remaining,
            )
            kept_candidates = list(kept)
        return fuse_and_debias_candidates(
            candidates=kept_candidates,
            channel_weights=dict(self.config.fusion_settings.get("channel_weights", {})),
            position_propensities=prop_map or None,
            rrf_k=int(self.config.fusion_settings.get("rrf_k", 60)),
            ips_weight_clip=float(self.config.fusion_settings.get("ips_weight_clip", 6.0)),
            method=method,
        )

    def rank_stalls_with_guardrail_basis(
        self,
        candidates: Sequence[StallCandidateScore],
        blocked_stalls: Sequence[str] = (),
        method: str = "zscore",
        min_remaining_stalls: int | None = None,
    ) -> dict[str, Any]:
        min_remaining = int(
            min_remaining_stalls
            if min_remaining_stalls is not None
            else self.guardrail.policy.min_remaining_ranking_stalls
        )
        kept, excluded, basis_verified, reasons = filter_candidates_for_guardrail(
            candidates,
            blocked_stalls=blocked_stalls,
            min_remaining_stalls=min_remaining,
        )
        ranked = self.rank_debiased_stalls(
            kept,
            method=method,
        )
        return {
            "method": method,
            "ranked_stalls": [item.to_dict() for item in ranked],
            "excluded_stalls": list(excluded),
            "remaining_candidate_count": len(kept),
            "min_remaining_stalls": min_remaining,
            "ranking_basis_verified": basis_verified,
            "basis_reasons": reasons,
        }

    # ---- meal-scoped stall guardrail disposition (TRAP-55/56/57) ----------

    def evaluate_stall_guardrails(
        self,
        experiment_id: str,
        events: Sequence[QueueTelemetryEvent],
        cutoff_ts: int,
        meal_period: str,
        meal_time_windows: dict[str, tuple[int, int]] | None = None,
        srm_status: str | None = None,
    ) -> StallGuardrailReport:
        return self.guardrail.evaluate_stall_guardrails(
            experiment_id=experiment_id,
            events=events,
            cutoff_ts=cutoff_ts,
            meal_period=meal_period,
            meal_time_windows=meal_time_windows,
            srm_status=srm_status,
        )

    def adjudicate_guardrail_disposition(
        self,
        experiment_id: str,
        events: Sequence[QueueTelemetryEvent],
        cutoff_ts: int,
        meal_period: str,
        *,
        idempotency_key: str | None = None,
        actor: str = "guardrail_daemon",
        apply: bool = True,
        observed_counts: dict[str, int] | None = None,
        srm_result: SrmAuditResult | None = None,
        meal_time_windows: dict[str, tuple[int, int]] | None = None,
        include_linked: bool | None = None,
    ) -> GuardrailDispositionOutcome:
        experiment = self.catalog.get_experiment(experiment_id)
        if srm_result is None and observed_counts is not None:
            srm_result = self.audit_experiment_srm(
                experiment_id, observed_counts=observed_counts
            )
        report = self.guardrail.evaluator.evaluate(
            experiment=experiment,
            events=events,
            cutoff_ts=cutoff_ts,
            meal_period=meal_period,
            meal_time_windows=meal_time_windows,
            srm_status=srm_result.status_code if srm_result is not None else None,
        )
        batch_request = self.guardrail.build_batch_request(
            report=report,
            experiment=experiment,
            idempotency_key=idempotency_key,
            actor=actor,
            source="pipeline_adjudication",
            include_linked=include_linked,
        )
        receipt = None
        if apply:
            evidence_by_experiment = {
                experiment_id: {
                    "evidence_digest": report.evidence_digest,
                    "stall_evidence": [item.to_dict() for item in report.stall_evidence],
                    "decision_reasons": list(report.decision_reasons),
                }
            }
            receipt = self.guardrail.apply_batch(
                batch_request,
                evidence_by_experiment=evidence_by_experiment,
            )
        return GuardrailDispositionOutcome(
            report=report,
            batch_request=batch_request,
            receipt=receipt,
        )

    def apply_guardrail_batch(
        self,
        payload: DispositionBatchRequest | dict[str, Any],
        *,
        evidence_by_experiment: dict[str, dict[str, Any]] | None = None,
    ) -> Any:
        request = (
            payload
            if isinstance(payload, DispositionBatchRequest)
            else DispositionBatchRequest.from_dict(payload)
        )
        return self.guardrail.apply_batch(
            request, evidence_by_experiment=evidence_by_experiment
        )

    def list_guardrail_actions(
        self,
        experiment_id: str | None = None,
        meal_period: str | None = None,
        idempotency_key: str | None = None,
    ) -> list[dict[str, Any]]:
        return [
            record.to_dict()
            for record in self.guardrail.list_action_records(
                experiment_id=experiment_id,
                meal_period=meal_period,
                idempotency_key=idempotency_key,
            )
        ]

    def list_active_guardrail_overrides(
        self,
        canteen_id: str | None = None,
        meal_period: str | None = None,
    ) -> list[dict[str, Any]]:
        return self.guardrail.list_active_meal_overrides(
            canteen_id=canteen_id, meal_period=meal_period
        )

    def get_experiment_revisions(self, experiment_id: str) -> dict[str, Any]:
        experiment = self.catalog.get_experiment(experiment_id)
        return {
            "experiment_id": experiment_id,
            "current_version": experiment.version,
            "current_status": experiment.status.value,
            "meal_overrides": {
                period: override.to_dict()
                for period, override in sorted(experiment.meal_overrides.items())
            },
            "revisions": self.catalog.list_revisions(experiment_id),
            "guardrail_actions": self.list_guardrail_actions(experiment_id=experiment_id),
        }

    # ---- short-name aliases ------------------------------------------------

    def adjudicate_guardrail(self, *args: Any, **kwargs: Any) -> GuardrailDispositionOutcome:
        """Alias for :meth:`adjudicate_guardrail_disposition`."""
        return self.adjudicate_guardrail_disposition(*args, **kwargs)

    def apply_guardrail_disposition(
        self,
        payload: DispositionBatchRequest | dict[str, Any],
        *,
        evidence_by_experiment: dict[str, dict[str, Any]] | None = None,
    ) -> Any:
        """Alias for :meth:`apply_guardrail_batch`."""
        return self.apply_guardrail_batch(payload, evidence_by_experiment=evidence_by_experiment)

    def guardrail_action_history(self, experiment_id: str) -> list[dict[str, Any]]:
        """Alias for :meth:`list_guardrail_actions`."""
        return self.list_guardrail_actions(experiment_id=experiment_id)

    def run_guardrail_cycle(
        self,
        experiment_id: str,
        observed_counts: dict[str, int] | None = None,
        telemetry_events: Sequence[QueueTelemetryEvent] | None = None,
        cutoff_ts: int | None = None,
        actor: str = "guardrail_daemon",
    ) -> dict[str, Any]:
        experiment: CanteenExperiment = self.catalog.get_experiment(experiment_id)
        srm_res = self.audit_experiment_srm(experiment_id, observed_counts=observed_counts)
        sla_res: SlaGuardrailResult | None = None
        if telemetry_events is not None and cutoff_ts is not None:
            sla_res = self.evaluate_queue_sla(experiment_id, telemetry_events, cutoff_ts)

        decision: KillSwitchDecision = self.kill_switch.evaluate_and_apply(
            experiment_id=experiment_id,
            expected_version=experiment.version,
            srm_result=srm_res,
            sla_result=sla_res,
            actor=actor,
        )
        updated_experiment = self.catalog.get_experiment(experiment_id)
        consistency: LedgerConsistencyReport = self.ledger.verify_consistency(updated_experiment)
        return {
            "experiment_id": experiment_id,
            "srm_audit": srm_res.to_dict(),
            "sla_guardrail": sla_res.to_dict() if sla_res is not None else None,
            "kill_switch_decision": decision.to_dict(),
            "current_experiment_status": updated_experiment.status.value,
            "current_experiment_version": updated_experiment.version,
            "ledger_consistency": consistency.to_dict(),
        }

    def export_ledger_snapshot(
        self,
        output_path: str | Path | None = None,
        experiment_id: str | None = None,
    ) -> AtomicExportReceipt:
        filename = f"exposure_ledger_{experiment_id or 'all'}.json"
        target = Path(output_path) if output_path is not None else (self.config.export_dir / filename)
        return self.ledger.export_atomic_json(target, experiment_id=experiment_id)

    def process_scenario_file(self, scenario_path: str | Path) -> dict[str, Any]:
        payload = json.loads(Path(scenario_path).read_text(encoding="utf-8"))
        self.bootstrap()

        result: dict[str, Any] = {
            "scenario_name": str(payload.get("scenario_name", Path(scenario_path).stem)),
            "experiment_id": str(payload.get("experiment_id", "")),
        }
        raw_requests = payload.get("dining_requests", [])
        if raw_requests:
            requests = [DiningRequest.from_dict(item) for item in raw_requests]
            result["routing"] = self.route_dining_batch(requests, record_to_ledger=True)

        raw_logits = payload.get("extreme_arm_logits")
        if isinstance(raw_logits, dict) and raw_logits:
            result["logit_calibration"] = self.skew_auditor.calibrate_arm_logits(
                {str(key): float(val) for key, val in raw_logits.items()}
            ).to_dict()

        raw_binary = payload.get("alert_eval_samples")
        if isinstance(raw_binary, dict):
            result["alert_classifier_eval"] = self.skew_auditor.evaluate_alert_classifier(
                labels=list(raw_binary.get("labels", [])),
                scores=list(raw_binary.get("scores", [])),
            ).to_dict()

        raw_candidates = payload.get("stall_candidates_for_ranking", [])
        if raw_candidates:
            candidates = [StallCandidateScore.from_dict(item) for item in raw_candidates]
            ranked = self.rank_debiased_stalls(candidates, method="zscore")
            result["debiased_ranking"] = [item.to_dict() for item in ranked]

        exp_id = str(payload.get("experiment_id", "")).strip()
        if exp_id:
            observed_counts = payload.get("observed_arm_counts")
            raw_telemetry = payload.get("queue_telemetry_events")
            cutoff_ts = payload.get("cutoff_ts")
            events = (
                [QueueTelemetryEvent.from_dict(item) for item in raw_telemetry]
                if raw_telemetry
                else None
            )
            result["guardrail_cycle"] = self.run_guardrail_cycle(
                experiment_id=exp_id,
                observed_counts=dict(observed_counts) if isinstance(observed_counts, dict) else None,
                telemetry_events=events,
                cutoff_ts=int(cutoff_ts) if cutoff_ts is not None else None,
                actor="scenario_runner",
            )
            post_requests = payload.get("post_kill_requests", [])
            if post_requests:
                follow_reqs = [DiningRequest.from_dict(item) for item in post_requests]
                result["post_kill_routing"] = self.route_dining_batch(
                    follow_reqs, record_to_ledger=True
                )
                exp_now = self.catalog.get_experiment(exp_id)
                result["post_kill_consistency"] = self.ledger.verify_consistency(exp_now).to_dict()

        guardrail_section = payload.get("guardrail_disposition")
        if isinstance(guardrail_section, dict) and exp_id:
            gd_meal = str(guardrail_section.get("meal_period", "lunch"))
            gd_cutoff = guardrail_section.get("cutoff_ts", cutoff_ts)
            if gd_cutoff is None:
                raise ValueError("guardrail_disposition.cutoff_ts (or top-level cutoff_ts) is required")
            raw_gd_events = guardrail_section.get("events")
            if raw_gd_events is None:
                events_field = str(guardrail_section.get("events_field", "stall_queue_events"))
                raw_gd_events = payload.get(events_field, [])
            gd_events = [QueueTelemetryEvent.from_dict(item) for item in raw_gd_events]
            gd_observed = guardrail_section.get("observed_arm_counts", observed_counts)
            outcome = self.adjudicate_guardrail_disposition(
                experiment_id=exp_id,
                events=gd_events,
                cutoff_ts=int(gd_cutoff),
                meal_period=gd_meal,
                idempotency_key=guardrail_section.get("idempotency_key") or None,
                actor=str(guardrail_section.get("actor", "scenario_guardrail")),
                apply=bool(guardrail_section.get("apply", True)),
                observed_counts=dict(gd_observed) if isinstance(gd_observed, dict) else None,
                include_linked=guardrail_section.get("include_linked"),
            )
            result["guardrail_disposition"] = outcome.to_dict()

            blocked = list(outcome.report.breached_stalls)
            if outcome.receipt is not None:
                blocked = sorted(
                    {
                        stall
                        for item in outcome.receipt.items
                        for stall in item.stall_ids
                    }
                )
            raw_gd_candidates = guardrail_section.get("stall_candidates_for_ranking")
            if raw_gd_candidates:
                gd_candidates = [StallCandidateScore.from_dict(item) for item in raw_gd_candidates]
                result["guardrail_aware_ranking"] = self.rank_stalls_with_guardrail_basis(
                    gd_candidates,
                    blocked_stalls=blocked,
                    method=str(guardrail_section.get("ranking_method", "zscore")),
                )

            post_gd_requests = payload.get("post_disposition_requests", [])
            if post_gd_requests:
                gd_follow_reqs = [DiningRequest.from_dict(item) for item in post_gd_requests]
                result["post_disposition_routing"] = self.route_dining_batch(
                    gd_follow_reqs, record_to_ledger=True
                )
                exp_after = self.catalog.get_experiment(exp_id)
                result["post_disposition_consistency"] = self.ledger.verify_consistency(exp_after).to_dict()
                result["experiment_revisions_after_disposition"] = self.get_experiment_revisions(exp_id)

        receipt = self.export_ledger_snapshot(experiment_id=exp_id or None)
        result["ledger_export"] = receipt.to_dict()
        return result
