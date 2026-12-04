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

        return {
            "catalog_digest": snapshot.catalog_digest,
            "conflict_matrix_hash": conflict_report.matrix_hash,
            "has_hard_conflict": conflict_report.has_hard_conflict,
            "routed": routed.to_dict(),
            "ledger_write": ledger_write,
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
    ) -> tuple[DebiasedRankItem, ...]:
        raw_props = dict(self.config.fusion_settings.get("position_propensities", {}))
        prop_map = {int(key): float(val) for key, val in raw_props.items()}
        return fuse_and_debias_candidates(
            candidates=candidates,
            channel_weights=dict(self.config.fusion_settings.get("channel_weights", {})),
            position_propensities=prop_map or None,
            rrf_k=int(self.config.fusion_settings.get("rrf_k", 60)),
            ips_weight_clip=float(self.config.fusion_settings.get("ips_weight_clip", 6.0)),
            method=method,
        )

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

        receipt = self.export_ledger_snapshot(experiment_id=exp_id or None)
        result["ledger_export"] = receipt.to_dict()
        return result
