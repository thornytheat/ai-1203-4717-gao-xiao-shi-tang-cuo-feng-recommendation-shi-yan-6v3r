from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from campus_canteen_ab.ab_exposure_ledger import (
    AbExposureLedger,
    LedgerIntegrityError,
)
from campus_canteen_ab.canteen_exp_catalog import (
    CanteenExperimentCatalog,
    ExperimentStatus,
)
from campus_canteen_ab.salt_bucket_router import BucketAssignment


def _make_assignment(
    request_id: str,
    arm_name: str,
    version: int = 1,
    is_late: bool = False,
    lateness_sec: int = 0,
    reason_code: str = "BUCKET_MATCH",
) -> BucketAssignment:
    return BucketAssignment(
        request_id=request_id,
        student_id=f"stu-{request_id}",
        canteen_id="north_hall_1",
        meal_period="lunch",
        layer_id="layer_stagger_rank",
        experiment_id="exp_north_lunch_stagger_v1",
        experiment_version=version,
        bucket_id=1234,
        assigned_arm=arm_name,
        is_fallback=(reason_code == "KILL_SWITCH_CONTROL_FALLBACK"),
        is_late=is_late,
        lateness_sec=lateness_sec,
        watermark_ts=1764735600,
        routing_status="LATE_ACCEPTED" if is_late else "ON_TIME",
        reason_code=reason_code,
    )


class TestAbExposureLedger(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "ledger.sqlite3"
        self.catalog = CanteenExperimentCatalog(self.db_path)
        cfg = Path(__file__).resolve().parents[1] / "configs" / "canteen_experiments.json"
        self.catalog.bootstrap_from_config(cfg)
        self.ledger = AbExposureLedger(self.db_path)
        self.exp = self.catalog.get_experiment("exp_north_lunch_stagger_v1")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_record_assignments_is_idempotent_on_replay(self) -> None:
        batch = [
            _make_assignment("req-001", "control"),
            _make_assignment("req-002", "stagger_eta_penalized"),
        ]
        first = self.ledger.record_assignments(batch, conflict_matrix_hash="abc123hash")
        second = self.ledger.record_assignments(batch, conflict_matrix_hash="abc123hash")
        self.assertEqual(first, {"inserted": 2, "skipped_duplicates": 0})
        self.assertEqual(second, {"inserted": 0, "skipped_duplicates": 2})
        self.assertEqual(len(self.ledger.list_entries("exp_north_lunch_stagger_v1")), 2)

    def test_binds_version_matrix_hash_and_late_markers(self) -> None:
        batch = [
            _make_assignment("req-on-time", "control", version=1, is_late=False, lateness_sec=0),
            _make_assignment("req-late", "stagger_ips_balanced", version=1, is_late=True, lateness_sec=420),
        ]
        self.ledger.record_assignments(batch, conflict_matrix_hash="matrix-hash-v1")
        report = self.ledger.verify_consistency(self.exp)
        self.assertTrue(report.is_consistent)
        self.assertEqual(report.total_entries, 2)
        self.assertEqual(report.on_time_entries, 1)
        self.assertEqual(report.late_accepted_entries, 1)
        self.assertEqual(report.distinct_matrix_hashes, ("matrix-hash-v1",))
        self.assertEqual(report.distinct_versions, (1,))

    def test_consistency_detects_killed_state_non_control_leakage(self) -> None:
        leaked = _make_assignment(
            "req-leak",
            "stagger_eta_penalized",
            version=2,
            reason_code="BUCKET_MATCH",
        )
        self.ledger.record_assignments(
            [leaked],
            conflict_matrix_hash="matrix-hash-v2",
            kill_switch_states={
                "exp_north_lunch_stagger_v1": ExperimentStatus.KILLED_FALLBACK_CONTROL.value
            },
        )
        report = self.ledger.verify_consistency(self.exp)
        self.assertFalse(report.is_consistent)
        self.assertEqual(report.killed_non_control_violations, 1)

    def test_consistency_passes_when_killed_state_routes_only_control(self) -> None:
        safe_fallback = _make_assignment(
            "req-safe-ctrl",
            "control",
            version=2,
            reason_code="KILL_SWITCH_CONTROL_FALLBACK",
        )
        self.ledger.record_assignments(
            [safe_fallback],
            conflict_matrix_hash="matrix-hash-v2",
            kill_switch_states={
                "exp_north_lunch_stagger_v1": ExperimentStatus.KILLED_FALLBACK_CONTROL.value
            },
        )
        report = self.ledger.verify_consistency(self.exp)
        self.assertTrue(report.is_consistent)
        self.assertEqual(report.killed_state_entries, 1)
        self.assertEqual(report.killed_non_control_violations, 0)

    def test_atomic_json_export_produces_valid_checksum_and_no_tmp_files(self) -> None:
        batch = [
            _make_assignment("req-e1", "control"),
            _make_assignment("req-e2", "stagger_eta_penalized"),
        ]
        self.ledger.record_assignments(batch, conflict_matrix_hash="hash-export-01")
        export_path = Path(self._tmp.name) / "exports" / "ledger_snapshot.json"
        receipt = self.ledger.export_atomic_json(export_path, experiment_id="exp_north_lunch_stagger_v1")
        self.assertEqual(receipt.record_count, 2)
        self.assertTrue(export_path.is_file())
        leftover_tmp = list(export_path.parent.glob("*.tmp"))
        self.assertEqual(leftover_tmp, [])

        loaded = json.loads(export_path.read_text(encoding="utf-8"))
        recomputed = hashlib.sha256(
            json.dumps(loaded["records"], sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()
        self.assertEqual(loaded["sha256_checksum"], receipt.sha256_checksum)
        self.assertEqual(recomputed, receipt.sha256_checksum)

    def test_count_arms_filters_by_experiment_version(self) -> None:
        self.ledger.record_assignments(
            [
                _make_assignment("req-v1-a", "control", version=1),
                _make_assignment("req-v1-b", "stagger_eta_penalized", version=1),
                _make_assignment("req-v2-a", "control", version=2),
            ],
            conflict_matrix_hash="hash-ver",
        )
        v1_counts = self.ledger.count_arms("exp_north_lunch_stagger_v1", experiment_version=1)
        v2_counts = self.ledger.count_arms("exp_north_lunch_stagger_v1", experiment_version=2)
        self.assertEqual(v1_counts, {"control": 1, "stagger_eta_penalized": 1})
        self.assertEqual(v2_counts, {"control": 1})

    def test_blank_matrix_hash_or_invalid_version_raises_integrity_error(self) -> None:
        with self.assertRaises(LedgerIntegrityError):
            self.ledger.record_assignments(
                [_make_assignment("req-bad-hash", "control")],
                conflict_matrix_hash="   ",
            )
        with self.assertRaises(LedgerIntegrityError):
            self.ledger.record_assignments(
                [_make_assignment("req-bad-ver", "control", version=0)],
                conflict_matrix_hash="valid-hash",
            )


if __name__ == "__main__":
    unittest.main()
