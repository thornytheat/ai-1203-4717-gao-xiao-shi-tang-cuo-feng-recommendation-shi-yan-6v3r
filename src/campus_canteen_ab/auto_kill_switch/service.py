from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from campus_canteen_ab.canteen_exp_catalog.contracts import (
    ExperimentStatus,
    StaleVersionError,
)
from campus_canteen_ab.canteen_exp_catalog.service import CanteenExperimentCatalog
from campus_canteen_ab.queue_sla_monitor.contracts import SlaGuardrailResult
from campus_canteen_ab.traffic_skew_auditor.contracts import SrmAuditResult

from .contracts import (
    KillSwitchDecision,
    KillSwitchError,
    KillSwitchEventRecord,
    KillSwitchPolicy,
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


class AutoKillSwitchService:
    def __init__(
        self,
        catalog: CanteenExperimentCatalog,
        db_path: str | Path | None = None,
        policy: KillSwitchPolicy | None = None,
    ) -> None:
        self.catalog = catalog
        self.db_path = Path(db_path) if db_path is not None else catalog.db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.policy = policy or KillSwitchPolicy()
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
                CREATE TABLE IF NOT EXISTS kill_switch_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    experiment_id TEXT NOT NULL,
                    action TEXT NOT NULL,
                    previous_version INTEGER NOT NULL,
                    new_version INTEGER NOT NULL,
                    previous_status TEXT NOT NULL,
                    new_status TEXT NOT NULL,
                    actor TEXT NOT NULL,
                    reasons_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS kill_switch_warning_streak (
                    experiment_id TEXT PRIMARY KEY,
                    warning_count INTEGER NOT NULL,
                    updated_at TEXT NOT NULL
                );
                """
            )

    def _get_warning_streak(self, experiment_id: str) -> int:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT warning_count FROM kill_switch_warning_streak WHERE experiment_id = ?",
                (experiment_id,),
            ).fetchone()
        return int(row["warning_count"]) if row else 0

    def _set_warning_streak(self, experiment_id: str, count: int) -> None:
        timestamp = _utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO kill_switch_warning_streak (experiment_id, warning_count, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(experiment_id) DO UPDATE SET
                    warning_count = excluded.warning_count,
                    updated_at = excluded.updated_at
                """,
                (experiment_id, int(count), timestamp),
            )

    def _record_event(
        self,
        experiment_id: str,
        action: str,
        previous_version: int,
        new_version: int,
        previous_status: str,
        new_status: str,
        actor: str,
        reasons: tuple[str, ...],
        timestamp: str,
    ) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO kill_switch_events (
                    experiment_id, action, previous_version, new_version,
                    previous_status, new_status, actor, reasons_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    experiment_id,
                    action,
                    previous_version,
                    new_version,
                    previous_status,
                    new_status,
                    actor,
                    json.dumps(list(reasons), ensure_ascii=False),
                    timestamp,
                ),
            )

    def evaluate_and_apply(
        self,
        experiment_id: str,
        expected_version: int,
        srm_result: SrmAuditResult | None = None,
        sla_result: SlaGuardrailResult | None = None,
        actor: str = "auto_kill_switch",
    ) -> KillSwitchDecision:
        experiment = self.catalog.get_experiment(experiment_id)
        timestamp = _utc_now_iso()
        srm_status = srm_result.status_code if srm_result is not None else "SKIPPED"
        sla_status = sla_result.overall_status if sla_result is not None else "SKIPPED"

        if experiment.version != expected_version:
            reasons = (
                f"stale_expected_version:{expected_version}!=current:{experiment.version}",
            )
            self._record_event(
                experiment_id=experiment_id,
                action="STALE_WRITE_REJECTED",
                previous_version=experiment.version,
                new_version=experiment.version,
                previous_status=experiment.status.value,
                new_status=experiment.status.value,
                actor=actor,
                reasons=reasons,
                timestamp=timestamp,
            )
            raise StaleVersionError(experiment_id, expected_version, experiment.version)

        if experiment.status == ExperimentStatus.KILLED_FALLBACK_CONTROL:
            return KillSwitchDecision(
                experiment_id=experiment_id,
                action="ALREADY_KILLED",
                triggered=False,
                previous_version=experiment.version,
                new_version=experiment.version,
                previous_status=experiment.status.value,
                new_status=experiment.status.value,
                srm_status=srm_status,
                sla_status=sla_status,
                consecutive_warning_count=self._get_warning_streak(experiment_id),
                trigger_reasons=("experiment_already_on_control_fallback",),
                stale_write_rejected=False,
                decided_at=timestamp,
            )

        hard_reasons: list[str] = []
        soft_reasons: list[str] = []

        if srm_result is not None:
            if srm_result.status_code in {"SRM_CRITICAL", "EMPTY_BUCKET"} and self.policy.auto_rollback_on_srm_critical:
                hard_reasons.append(
                    f"srm_critical:{srm_result.status_code}:p={srm_result.p_value:.6f}:drift={srm_result.max_relative_drift_pct:.2f}%"
                )
            elif srm_result.status_code == "SRM_WARNING":
                soft_reasons.append(f"srm_warning:p={srm_result.p_value:.6f}")

        if sla_result is not None:
            if sla_result.overall_status == "BREACHED" and self.policy.auto_rollback_on_sla_breach:
                for reason in sla_result.breach_reasons:
                    hard_reasons.append(f"sla_breach:{reason}")
                if not sla_result.breach_reasons:
                    hard_reasons.append("sla_breach:guardrail_violated")
            elif sla_result.overall_status == "WARNING":
                soft_reasons.append(
                    f"sla_warning:arms={','.join(sla_result.warning_arms)}"
                )

        current_streak = self._get_warning_streak(experiment_id)
        if hard_reasons:
            should_rollback = True
            new_streak = 0
            reasons_tuple = tuple(hard_reasons)
        elif soft_reasons:
            new_streak = current_streak + 1
            should_rollback = new_streak >= self.policy.require_consecutive_warnings
            reasons_tuple = tuple(
                soft_reasons
                + (
                    [f"consecutive_warnings_reached:{new_streak}/{self.policy.require_consecutive_warnings}"]
                    if should_rollback
                    else [f"warning_streak:{new_streak}/{self.policy.require_consecutive_warnings}"]
                )
            )
        else:
            should_rollback = False
            new_streak = 0
            reasons_tuple = ("all_guardrails_healthy",)

        if should_rollback:
            receipt = self.catalog.transition_experiment_status(
                experiment_id=experiment_id,
                new_status=ExperimentStatus.KILLED_FALLBACK_CONTROL,
                expected_version=expected_version,
                actor=actor,
                reason="; ".join(reasons_tuple),
                force_control_only=True,
            )
            self._set_warning_streak(experiment_id, 0)
            self._record_event(
                experiment_id=experiment_id,
                action="TRIGGER_ROLLBACK",
                previous_version=receipt.previous_version,
                new_version=receipt.new_version,
                previous_status=experiment.status.value,
                new_status=receipt.status.value,
                actor=actor,
                reasons=reasons_tuple,
                timestamp=timestamp,
            )
            return KillSwitchDecision(
                experiment_id=experiment_id,
                action="TRIGGER_ROLLBACK",
                triggered=True,
                previous_version=receipt.previous_version,
                new_version=receipt.new_version,
                previous_status=experiment.status.value,
                new_status=receipt.status.value,
                srm_status=srm_status,
                sla_status=sla_status,
                consecutive_warning_count=0,
                trigger_reasons=reasons_tuple,
                stale_write_rejected=False,
                decided_at=timestamp,
            )

        self._set_warning_streak(experiment_id, new_streak)
        action_name = "WATCH_DEGRADED" if soft_reasons else "KEEP_RUNNING"
        self._record_event(
            experiment_id=experiment_id,
            action=action_name,
            previous_version=experiment.version,
            new_version=experiment.version,
            previous_status=experiment.status.value,
            new_status=experiment.status.value,
            actor=actor,
            reasons=reasons_tuple,
            timestamp=timestamp,
        )
        return KillSwitchDecision(
            experiment_id=experiment_id,
            action=action_name,
            triggered=False,
            previous_version=experiment.version,
            new_version=experiment.version,
            previous_status=experiment.status.value,
            new_status=experiment.status.value,
            srm_status=srm_status,
            sla_status=sla_status,
            consecutive_warning_count=new_streak,
            trigger_reasons=reasons_tuple,
            stale_write_rejected=False,
            decided_at=timestamp,
        )

    def manual_recover_experiment(
        self,
        experiment_id: str,
        expected_version: int,
        restored_weights: dict[str, float],
        actor: str,
        reason: str,
    ) -> KillSwitchDecision:
        if not actor.strip() or not reason.strip():
            raise KillSwitchError("manual recovery requires non-empty actor and reason")
        experiment = self.catalog.get_experiment(experiment_id)
        timestamp = _utc_now_iso()
        try:
            weight_receipt = self.catalog.update_experiment_weights(
                experiment_id=experiment_id,
                arm_weights=restored_weights,
                expected_version=expected_version,
                actor=actor,
                reason=f"recover_weights:{reason}",
            )
            status_receipt = self.catalog.transition_experiment_status(
                experiment_id=experiment_id,
                new_status=ExperimentStatus.ACTIVE,
                expected_version=weight_receipt.new_version,
                actor=actor,
                reason=f"manual_recover:{reason}",
                force_control_only=False,
            )
        except StaleVersionError:
            self._record_event(
                experiment_id=experiment_id,
                action="STALE_WRITE_REJECTED",
                previous_version=experiment.version,
                new_version=experiment.version,
                previous_status=experiment.status.value,
                new_status=experiment.status.value,
                actor=actor,
                reasons=(f"stale_recovery_attempt:expected={expected_version}",),
                timestamp=timestamp,
            )
            raise

        self._set_warning_streak(experiment_id, 0)
        reasons_tuple = (f"manual_recovery:{reason}",)
        self._record_event(
            experiment_id=experiment_id,
            action="MANUAL_RECOVER",
            previous_version=expected_version,
            new_version=status_receipt.new_version,
            previous_status=experiment.status.value,
            new_status=status_receipt.status.value,
            actor=actor,
            reasons=reasons_tuple,
            timestamp=timestamp,
        )
        return KillSwitchDecision(
            experiment_id=experiment_id,
            action="MANUAL_RECOVER",
            triggered=False,
            previous_version=expected_version,
            new_version=status_receipt.new_version,
            previous_status=experiment.status.value,
            new_status=status_receipt.status.value,
            srm_status="MANUAL_OVERRIDE",
            sla_status="MANUAL_OVERRIDE",
            consecutive_warning_count=0,
            trigger_reasons=reasons_tuple,
            stale_write_rejected=False,
            decided_at=timestamp,
        )

    def list_events(self, experiment_id: str | None = None) -> list[KillSwitchEventRecord]:
        with self._connect() as conn:
            if experiment_id:
                rows = conn.execute(
                    "SELECT * FROM kill_switch_events WHERE experiment_id = ? ORDER BY event_id ASC",
                    (experiment_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM kill_switch_events ORDER BY event_id ASC"
                ).fetchall()
        return [
            KillSwitchEventRecord(
                event_id=int(row["event_id"]),
                experiment_id=row["experiment_id"],
                action=row["action"],
                previous_version=int(row["previous_version"]),
                new_version=int(row["new_version"]),
                previous_status=row["previous_status"],
                new_status=row["new_status"],
                actor=row["actor"],
                reasons=tuple(json.loads(row["reasons_json"])),
                created_at=row["created_at"],
            )
            for row in rows
        ]
