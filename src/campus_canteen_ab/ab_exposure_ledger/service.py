from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

from campus_canteen_ab.canteen_exp_catalog.contracts import (
    CanteenExperiment,
    ExperimentStatus,
)
from campus_canteen_ab.salt_bucket_router.contracts import BucketAssignment

from .contracts import (
    AtomicExportReceipt,
    ExposureLedgerEntry,
    LedgerConsistencyReport,
    LedgerIntegrityError,
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _build_exposure_id(assignment: BucketAssignment) -> str:
    raw = (
        f"{assignment.request_id}::{assignment.layer_id}::"
        f"{assignment.experiment_id}::v{assignment.experiment_version}"
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


class AbExposureLedger:
    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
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
                CREATE TABLE IF NOT EXISTS ab_exposure_ledger (
                    exposure_id TEXT PRIMARY KEY,
                    request_id TEXT NOT NULL,
                    student_id TEXT NOT NULL,
                    canteen_id TEXT NOT NULL,
                    meal_period TEXT NOT NULL,
                    layer_id TEXT NOT NULL,
                    experiment_id TEXT NOT NULL,
                    experiment_version INTEGER NOT NULL,
                    bucket_id INTEGER NOT NULL,
                    assigned_arm TEXT NOT NULL,
                    is_fallback INTEGER NOT NULL,
                    is_late INTEGER NOT NULL,
                    lateness_sec INTEGER NOT NULL,
                    watermark_ts INTEGER NOT NULL,
                    routing_status TEXT NOT NULL,
                    conflict_matrix_hash TEXT NOT NULL,
                    kill_switch_state TEXT NOT NULL,
                    recorded_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_ledger_experiment
                    ON ab_exposure_ledger(experiment_id, experiment_version);
                CREATE INDEX IF NOT EXISTS idx_ledger_canteen_period
                    ON ab_exposure_ledger(canteen_id, meal_period);
                """
            )

    def record_assignments(
        self,
        assignments: Sequence[BucketAssignment],
        conflict_matrix_hash: str,
        kill_switch_states: dict[str, str] | None = None,
    ) -> dict[str, int]:
        clean_hash = str(conflict_matrix_hash).strip()
        if not clean_hash:
            raise LedgerIntegrityError("conflict_matrix_hash must be non-empty when recording exposures")
        state_map = dict(kill_switch_states or {})
        timestamp = _utc_now_iso()
        inserted = 0
        skipped_duplicates = 0

        with self._connect() as conn:
            for item in assignments:
                if item.experiment_version <= 0:
                    raise LedgerIntegrityError(
                        f"Invalid experiment_version {item.experiment_version} for {item.experiment_id}"
                    )
                exposure_id = _build_exposure_id(item)
                if item.reason_code in {
                    "KILL_SWITCH_CONTROL_FALLBACK",
                    "GUARDRAIL_MEAL_COORDINATED_ROLLBACK",
                }:
                    # Both global kill-switch rollback and meal-scoped coordinated
                    # rollback route the request to the control arm; bind the ledger
                    # row to the killed/fallback state so the zero-cross-stream
                    # consistency invariant covers meal-scoped dispositions too.
                    ks_state = ExperimentStatus.KILLED_FALLBACK_CONTROL.value
                else:
                    ks_state = state_map.get(
                        item.experiment_id,
                        ExperimentStatus.ACTIVE.value,
                    )
                cursor = conn.execute(
                    """
                    INSERT OR IGNORE INTO ab_exposure_ledger (
                        exposure_id, request_id, student_id, canteen_id, meal_period,
                        layer_id, experiment_id, experiment_version, bucket_id, assigned_arm,
                        is_fallback, is_late, lateness_sec, watermark_ts, routing_status,
                        conflict_matrix_hash, kill_switch_state, recorded_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        exposure_id,
                        item.request_id,
                        item.student_id,
                        item.canteen_id,
                        item.meal_period,
                        item.layer_id,
                        item.experiment_id,
                        item.experiment_version,
                        item.bucket_id,
                        item.assigned_arm,
                        1 if item.is_fallback else 0,
                        1 if item.is_late else 0,
                        item.lateness_sec,
                        item.watermark_ts,
                        item.routing_status,
                        clean_hash,
                        ks_state,
                        timestamp,
                    ),
                )
                if cursor.rowcount == 1:
                    inserted += 1
                else:
                    skipped_duplicates += 1

        return {"inserted": inserted, "skipped_duplicates": skipped_duplicates}

    def _row_to_entry(self, row: sqlite3.Row) -> ExposureLedgerEntry:
        return ExposureLedgerEntry(
            exposure_id=row["exposure_id"],
            request_id=row["request_id"],
            student_id=row["student_id"],
            canteen_id=row["canteen_id"],
            meal_period=row["meal_period"],
            layer_id=row["layer_id"],
            experiment_id=row["experiment_id"],
            experiment_version=int(row["experiment_version"]),
            bucket_id=int(row["bucket_id"]),
            assigned_arm=row["assigned_arm"],
            is_fallback=bool(row["is_fallback"]),
            is_late=bool(row["is_late"]),
            lateness_sec=int(row["lateness_sec"]),
            watermark_ts=int(row["watermark_ts"]),
            routing_status=row["routing_status"],
            conflict_matrix_hash=row["conflict_matrix_hash"],
            kill_switch_state=row["kill_switch_state"],
            recorded_at=row["recorded_at"],
        )

    def list_entries(
        self,
        experiment_id: str | None = None,
        limit: int | None = None,
    ) -> list[ExposureLedgerEntry]:
        params: list[object] = []
        where_sql = ""
        if experiment_id:
            where_sql = "WHERE experiment_id = ?"
            params.append(experiment_id)
        limit_sql = ""
        if limit is not None and limit > 0:
            limit_sql = "LIMIT ?"
            params.append(int(limit))
        query = (
            f"SELECT * FROM ab_exposure_ledger {where_sql} "
            f"ORDER BY recorded_at ASC, exposure_id ASC {limit_sql}"
        )
        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
        return [self._row_to_entry(row) for row in rows]

    def count_arms(self, experiment_id: str, experiment_version: int | None = None) -> dict[str, int]:
        with self._connect() as conn:
            if experiment_version is not None:
                rows = conn.execute(
                    """
                    SELECT assigned_arm, COUNT(*) AS cnt
                    FROM ab_exposure_ledger
                    WHERE experiment_id = ? AND experiment_version = ?
                    GROUP BY assigned_arm
                    ORDER BY assigned_arm ASC
                    """,
                    (experiment_id, int(experiment_version)),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT assigned_arm, COUNT(*) AS cnt
                    FROM ab_exposure_ledger
                    WHERE experiment_id = ?
                    GROUP BY assigned_arm
                    ORDER BY assigned_arm ASC
                    """,
                    (experiment_id,),
                ).fetchall()
        return {row["assigned_arm"]: int(row["cnt"]) for row in rows}

    def verify_consistency(self, experiment: CanteenExperiment) -> LedgerConsistencyReport:
        entries = self.list_entries(experiment_id=experiment.experiment_id)
        arm_counts: dict[str, int] = defaultdict(int)
        versions: set[int] = set()
        hashes: set[str] = set()
        on_time = 0
        late_accepted = 0
        killed_entries = 0
        killed_violations = 0
        missing_hash_violations = 0
        violations: list[str] = []

        for entry in entries:
            arm_counts[entry.assigned_arm] += 1
            versions.add(entry.experiment_version)
            if entry.conflict_matrix_hash.strip():
                hashes.add(entry.conflict_matrix_hash)
            else:
                missing_hash_violations += 1

            if entry.is_late:
                late_accepted += 1
            else:
                on_time += 1

            if entry.kill_switch_state == ExperimentStatus.KILLED_FALLBACK_CONTROL.value:
                killed_entries += 1
                if entry.assigned_arm != experiment.control_arm:
                    killed_violations += 1

        total = len(entries)
        if on_time + late_accepted != total:
            violations.append(f"time_partition_mismatch:{on_time}+{late_accepted}!={total}")
        if killed_violations > 0:
            violations.append(f"killed_state_non_control_leakage:{killed_violations}")
        if missing_hash_violations > 0:
            violations.append(f"missing_conflict_matrix_hash:{missing_hash_violations}")

        return LedgerConsistencyReport(
            experiment_id=experiment.experiment_id,
            total_entries=total,
            on_time_entries=on_time,
            late_accepted_entries=late_accepted,
            killed_state_entries=killed_entries,
            killed_non_control_violations=killed_violations,
            missing_hash_violations=missing_hash_violations,
            arm_counts=dict(sorted(arm_counts.items())),
            distinct_versions=tuple(sorted(versions)),
            distinct_matrix_hashes=tuple(sorted(hashes)),
            is_consistent=not violations,
            violation_messages=tuple(violations),
        )

    def export_atomic_json(
        self,
        output_path: str | Path,
        experiment_id: str | None = None,
    ) -> AtomicExportReceipt:
        target = Path(output_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        entries = self.list_entries(experiment_id=experiment_id)
        exported_at = _utc_now_iso()
        records_payload = [entry.to_dict() for entry in entries]
        canonical_records = json.dumps(
            records_payload, sort_keys=True, ensure_ascii=False
        ).encode("utf-8")
        checksum = hashlib.sha256(canonical_records).hexdigest()

        envelope = {
            "schema_version": "1.0",
            "exported_at": exported_at,
            "filter_experiment_id": experiment_id,
            "record_count": len(records_payload),
            "sha256_checksum": checksum,
            "records": records_payload,
        }
        serialized = json.dumps(envelope, indent=2, ensure_ascii=False) + "\n"
        tmp_path = target.parent / f".{target.name}.{os.getpid()}.tmp"
        try:
            with tmp_path.open("w", encoding="utf-8") as handle:
                handle.write(serialized)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, target)
        finally:
            if tmp_path.exists():
                tmp_path.unlink()

        return AtomicExportReceipt(
            output_path=str(target),
            record_count=len(records_payload),
            sha256_checksum=checksum,
            exported_at=exported_at,
            filter_experiment_id=experiment_id,
        )
