from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class LedgerIntegrityError(Exception):
    """Raised when exposure ledger records violate version, hash, or kill-switch invariants."""


@dataclass(frozen=True)
class ExposureLedgerEntry:
    exposure_id: str
    request_id: str
    student_id: str
    canteen_id: str
    meal_period: str
    layer_id: str
    experiment_id: str
    experiment_version: int
    bucket_id: int
    assigned_arm: str
    is_fallback: bool
    is_late: bool
    lateness_sec: int
    watermark_ts: int
    routing_status: str
    conflict_matrix_hash: str
    kill_switch_state: str
    recorded_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "exposure_id": self.exposure_id,
            "request_id": self.request_id,
            "student_id": self.student_id,
            "canteen_id": self.canteen_id,
            "meal_period": self.meal_period,
            "layer_id": self.layer_id,
            "experiment_id": self.experiment_id,
            "experiment_version": self.experiment_version,
            "bucket_id": self.bucket_id,
            "assigned_arm": self.assigned_arm,
            "is_fallback": self.is_fallback,
            "is_late": self.is_late,
            "lateness_sec": self.lateness_sec,
            "watermark_ts": self.watermark_ts,
            "routing_status": self.routing_status,
            "conflict_matrix_hash": self.conflict_matrix_hash,
            "kill_switch_state": self.kill_switch_state,
            "recorded_at": self.recorded_at,
        }


@dataclass(frozen=True)
class LedgerConsistencyReport:
    experiment_id: str
    total_entries: int
    on_time_entries: int
    late_accepted_entries: int
    killed_state_entries: int
    killed_non_control_violations: int
    missing_hash_violations: int
    arm_counts: dict[str, int]
    distinct_versions: tuple[int, ...]
    distinct_matrix_hashes: tuple[str, ...]
    is_consistent: bool
    violation_messages: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "total_entries": self.total_entries,
            "on_time_entries": self.on_time_entries,
            "late_accepted_entries": self.late_accepted_entries,
            "killed_state_entries": self.killed_state_entries,
            "killed_non_control_violations": self.killed_non_control_violations,
            "missing_hash_violations": self.missing_hash_violations,
            "arm_counts": self.arm_counts,
            "distinct_versions": list(self.distinct_versions),
            "distinct_matrix_hashes": list(self.distinct_matrix_hashes),
            "is_consistent": self.is_consistent,
            "violation_messages": list(self.violation_messages),
        }


@dataclass(frozen=True)
class AtomicExportReceipt:
    output_path: str
    record_count: int
    sha256_checksum: str
    exported_at: str
    filter_experiment_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "output_path": self.output_path,
            "record_count": self.record_count,
            "sha256_checksum": self.sha256_checksum,
            "exported_at": self.exported_at,
            "filter_experiment_id": self.filter_experiment_id,
        }
