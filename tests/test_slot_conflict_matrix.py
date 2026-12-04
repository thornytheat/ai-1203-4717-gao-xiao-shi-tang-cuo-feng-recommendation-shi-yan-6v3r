from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from campus_canteen_ab.canteen_exp_catalog import (
    CanteenExperiment,
    CanteenExperimentCatalog,
    ExperimentLayerConfig,
    ExperimentStatus,
    allocate_buckets_largest_remainder,
)
from campus_canteen_ab.slot_conflict_matrix import (
    CycleDependencyError,
    DependencyEdge,
    SlotConflictError,
    SlotConflictMatrixService,
    detect_dependency_cycles,
)


class TestSlotConflictMatrix(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "matrix.sqlite3"
        self.catalog = CanteenExperimentCatalog(self.db_path)
        cfg = Path(__file__).resolve().parents[1] / "configs" / "canteen_experiments.json"
        self.snapshot = self.catalog.bootstrap_from_config(cfg)
        self.matrix_svc = SlotConflictMatrixService(code_version="1.0.0")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_default_orthogonal_config_has_no_hard_conflict(self) -> None:
        report = self.matrix_svc.audit_conflicts(self.snapshot)
        self.assertFalse(report.has_hard_conflict)
        self.assertEqual(len(report.hard_conflicts), 0)
        self.assertGreaterEqual(len(report.orthogonal_overlaps), 1)
        self.assertTrue(len(report.matrix_hash) == 64)

    def test_same_layer_overlapping_stall_detected_as_hard_conflict(self) -> None:
        self.catalog.create_experiment(
            experiment_id="exp_north_lunch_conflict_v2",
            name="同层同档口冲突实验",
            layer_id="layer_stagger_rank",
            canteen_id="north_hall_1",
            meal_periods=["lunch"],
            target_stalls=["N1-02", "N1-07"],
            arm_weights={"control": 0.5, "alt": 0.5},
        )
        report = self.matrix_svc.audit_conflicts(self.catalog.export_snapshot())
        self.assertTrue(report.has_hard_conflict)
        self.assertEqual(len(report.hard_conflicts), 1)
        self.assertEqual(report.hard_conflicts[0].overlapping_stalls, ("N1-02",))
        self.assertEqual(report.hard_conflicts[0].reason, "same_layer_stall_overlap")

    def test_same_mutex_group_across_layers_blocks_candidate_admission(self) -> None:
        self.catalog.upsert_layer(
            ExperimentLayerConfig(
                layer_id="layer_stagger_shadow",
                layer_name="共享互斥域影子层",
                salt="salt-shadow",
                total_buckets=10000,
                mutex_group="home_feed_rank",
            )
        )
        snap = self.catalog.export_snapshot()
        candidate = CanteenExperiment(
            experiment_id="exp_candidate_blocked",
            name="候选冲突实验",
            layer_id="layer_stagger_shadow",
            canteen_id="north_hall_1",
            meal_periods=("lunch",),
            target_stalls=("N1-01", "N1-08"),
            control_arm="control",
            total_buckets=10000,
            bucket_slices=allocate_buckets_largest_remainder({"control": 0.5, "new": 0.5}, 10000),
            status=ExperimentStatus.ACTIVE,
            version=1,
        )
        with self.assertRaises(SlotConflictError) as ctx:
            self.matrix_svc.validate_candidate_admission(snap, candidate)
        self.assertEqual(ctx.exception.candidate_id, "exp_candidate_blocked")

    def test_trap54_config_change_invalidates_conflict_cache_and_detects_cycle(self) -> None:
        # TRAP-54: cache key binds code_version + catalog_digest + rule_digest + upstream_digest;
        # any upstream config change invalidates stale cache, and dependency cycles are rejected.
        report_first = self.matrix_svc.audit_conflicts(self.snapshot)
        self.assertFalse(report_first.cache_meta.cache_hit)

        report_second = self.matrix_svc.audit_conflicts(self.snapshot)
        self.assertTrue(report_second.cache_meta.cache_hit)
        self.assertEqual(report_second.cache_meta.total_hits, 1)
        self.assertEqual(report_second.cache_meta.total_invalidations, 0)

        self.catalog.update_experiment_weights(
            experiment_id="exp_north_lunch_stagger_v1",
            arm_weights={"control": 0.4, "stagger_eta_penalized": 0.3, "stagger_ips_balanced": 0.3},
            expected_version=1,
            target_stalls=["N1-01", "N1-02", "N1-03", "N1-04", "N1-08"],
        )
        updated_snapshot = self.catalog.export_snapshot()
        report_third = self.matrix_svc.audit_conflicts(updated_snapshot)
        self.assertFalse(report_third.cache_meta.cache_hit)
        self.assertEqual(report_third.cache_meta.total_invalidations, 1)
        self.assertNotEqual(report_first.matrix_hash, report_third.matrix_hash)

        cyclic_edges = [
            DependencyEdge("layer_stagger_rank", "layer_coupon_nudge", "feeds"),
            DependencyEdge("layer_coupon_nudge", "layer_pickup_eta", "feeds"),
            DependencyEdge("layer_pickup_eta", "layer_stagger_rank", "feedback_loop"),
        ]
        with self.assertRaises(CycleDependencyError) as cycle_ctx:
            self.matrix_svc.audit_conflicts(updated_snapshot, extra_edges=cyclic_edges)
        self.assertGreaterEqual(len(cycle_ctx.exception.cycle_path), 3)

    def test_exclusive_stall_rule_invalidates_cache_and_flags_cross_layer(self) -> None:
        report_normal = self.matrix_svc.audit_conflicts(self.snapshot)
        self.assertFalse(report_normal.has_hard_conflict)
        report_exclusive = self.matrix_svc.audit_conflicts(
            self.snapshot,
            rule_config={"exclusive_stalls": ["N1-03"]},
        )
        self.assertFalse(report_exclusive.cache_meta.cache_hit)
        self.assertEqual(report_exclusive.cache_meta.total_invalidations, 1)
        self.assertTrue(report_exclusive.has_hard_conflict)
        self.assertEqual(report_exclusive.hard_conflicts[0].severity, "EXCLUSIVE_STALL_CONFLICT")

    def test_paused_or_killed_experiment_does_not_conflict_with_active(self) -> None:
        self.catalog.create_experiment(
            experiment_id="exp_paused_overlap",
            name="已暂停同档口实验",
            layer_id="layer_stagger_rank",
            canteen_id="north_hall_1",
            meal_periods=["lunch"],
            target_stalls=["N1-01"],
            arm_weights={"control": 0.5, "treat": 0.5},
            status=ExperimentStatus.PAUSED,
        )
        report = self.matrix_svc.audit_conflicts(self.catalog.export_snapshot())
        self.assertFalse(report.has_hard_conflict)

    def test_detect_dependency_cycles_returns_valid_topological_order(self) -> None:
        edges = [
            DependencyEdge("layer_a", "layer_b", "feeds"),
            DependencyEdge("layer_b", "layer_c", "feeds"),
            DependencyEdge("layer_a", "layer_c", "aux"),
        ]
        order = detect_dependency_cycles(edges)
        self.assertEqual(order, ("layer_a", "layer_b", "layer_c"))


if __name__ == "__main__":
    unittest.main()
