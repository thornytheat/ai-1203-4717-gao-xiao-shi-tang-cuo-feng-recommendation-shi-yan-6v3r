from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from campus_canteen_ab.canteen_exp_catalog import (
    CanteenExperimentCatalog,
    CatalogValidationError,
    ExperimentLayerConfig,
    ExperimentNotFoundError,
    ExperimentStatus,
    StaleVersionError,
    allocate_buckets_largest_remainder,
)


class TestCanteenExpCatalog(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "catalog.sqlite3"
        self.catalog = CanteenExperimentCatalog(self.db_path)
        self.catalog.upsert_layer(
            ExperimentLayerConfig(
                layer_id="layer_stagger_rank",
                layer_name="午高峰错峰排序层",
                salt="salt-stagger-01",
                total_buckets=10000,
                mutex_group="home_feed",
            )
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_trap24_largest_remainder_bucket_conservation(self) -> None:
        # TRAP-24: equal thirds and repeating decimals must conserve total buckets exactly
        slices_thirds = allocate_buckets_largest_remainder(
            {"control": 1.0, "arm_a": 1.0, "arm_b": 1.0},
            total_buckets=10000,
        )
        self.assertEqual(sum(item.bucket_count for item in slices_thirds), 10000)
        self.assertEqual(slices_thirds[0].start_bucket, 0)
        self.assertEqual(slices_thirds[-1].end_bucket, 10000)

        slices_seven = allocate_buckets_largest_remainder(
            {f"arm_{idx}": 1.0 for idx in range(7)},
            total_buckets=100,
        )
        self.assertEqual(sum(item.bucket_count for item in slices_seven), 100)
        for prev_slice, next_slice in zip(slices_seven, slices_seven[1:]):
            self.assertEqual(prev_slice.end_bucket, next_slice.start_bucket)

    def test_trap26_stale_version_update_rejected(self) -> None:
        # TRAP-26: optimistic locking rejects stale version overwrites
        exp = self.catalog.create_experiment(
            experiment_id="exp_lock_demo",
            name="北园乐观锁测试实验",
            layer_id="layer_stagger_rank",
            canteen_id="north_hall_1",
            meal_periods=["lunch"],
            target_stalls=["N1-01", "N1-02"],
            arm_weights={"control": 0.5, "treat": 0.5},
        )
        self.assertEqual(exp.version, 1)
        receipt = self.catalog.update_experiment_weights(
            experiment_id="exp_lock_demo",
            arm_weights={"control": 0.6, "treat": 0.4},
            expected_version=1,
            actor="lead_a",
            reason="ramp_down_treatment",
        )
        self.assertEqual(receipt.new_version, 2)

        with self.assertRaises(StaleVersionError) as ctx:
            self.catalog.update_experiment_weights(
                experiment_id="exp_lock_demo",
                arm_weights={"control": 0.2, "treat": 0.8},
                expected_version=1,
                actor="stale_worker_b",
                reason="stale_commit",
            )
        self.assertEqual(ctx.exception.expected_version, 1)
        self.assertEqual(ctx.exception.current_version, 2)
        persisted = self.catalog.get_experiment("exp_lock_demo")
        self.assertEqual(persisted.version, 2)
        self.assertAlmostEqual(persisted.arm_weight_map()["control"], 0.6, places=4)

    def test_transition_status_force_control_only_conserves_buckets(self) -> None:
        self.catalog.create_experiment(
            experiment_id="exp_ctrl_fallback",
            name="基线回切实验",
            layer_id="layer_stagger_rank",
            canteen_id="north_hall_1",
            meal_periods=["lunch"],
            target_stalls=["N1-03"],
            arm_weights={"control": 0.34, "arm_a": 0.33, "arm_b": 0.33},
        )
        receipt = self.catalog.transition_experiment_status(
            experiment_id="exp_ctrl_fallback",
            new_status=ExperimentStatus.KILLED_FALLBACK_CONTROL,
            expected_version=1,
            actor="kill_switch",
            reason="queue_wait_breached",
            force_control_only=True,
        )
        self.assertEqual(receipt.new_version, 2)
        updated = self.catalog.get_experiment("exp_ctrl_fallback")
        self.assertEqual(updated.status, ExperimentStatus.KILLED_FALLBACK_CONTROL)
        self.assertEqual(sum(item.bucket_count for item in updated.bucket_slices), 10000)
        control_slice = next(item for item in updated.bucket_slices if item.arm_name == "control")
        self.assertEqual(control_slice.bucket_count, 10000)

    def test_validation_rejects_missing_control_or_negative_weight(self) -> None:
        with self.assertRaises(CatalogValidationError):
            self.catalog.create_experiment(
                experiment_id="exp_bad_ctrl",
                name="缺少基线臂",
                layer_id="layer_stagger_rank",
                canteen_id="north_hall_1",
                meal_periods=["lunch"],
                target_stalls=["N1-01"],
                arm_weights={"treat_a": 0.5, "treat_b": 0.5},
                control_arm="control",
            )
        with self.assertRaises(CatalogValidationError):
            allocate_buckets_largest_remainder({"control": -0.2, "treat": 1.2}, 1000)

    def test_snapshot_digest_changes_when_stalls_or_weights_change(self) -> None:
        self.catalog.create_experiment(
            experiment_id="exp_digest",
            name="配置摘要实验",
            layer_id="layer_stagger_rank",
            canteen_id="north_hall_1",
            meal_periods=["lunch"],
            target_stalls=["N1-01", "N1-02"],
            arm_weights={"control": 0.5, "treat": 0.5},
        )
        snap_before = self.catalog.export_snapshot()
        self.catalog.update_experiment_weights(
            experiment_id="exp_digest",
            arm_weights={"control": 0.5, "treat": 0.5},
            expected_version=1,
            target_stalls=["N1-01", "N1-02", "N1-04"],
        )
        snap_after = self.catalog.export_snapshot()
        self.assertNotEqual(snap_before.catalog_digest, snap_after.catalog_digest)

    def test_bootstrap_idempotent_from_default_config(self) -> None:
        config_path = Path(__file__).resolve().parents[1] / "configs" / "canteen_experiments.json"
        snap_first = self.catalog.bootstrap_from_config(config_path)
        snap_second = self.catalog.bootstrap_from_config(config_path)
        self.assertEqual(snap_first.catalog_digest, snap_second.catalog_digest)
        self.assertGreaterEqual(len(snap_second.experiments), 4)
        self.assertGreaterEqual(len(snap_second.layers), 3)

    def test_missing_experiment_and_revision_history(self) -> None:
        with self.assertRaises(ExperimentNotFoundError):
            self.catalog.get_experiment("exp_nonexistent")
        self.catalog.create_experiment(
            experiment_id="exp_hist",
            name="修订日志测试",
            layer_id="layer_stagger_rank",
            canteen_id="north_hall_1",
            meal_periods=["dinner"],
            target_stalls=["N1-05"],
            arm_weights={"control": 0.5, "treat": 0.5},
        )
        self.catalog.update_experiment_weights(
            experiment_id="exp_hist",
            arm_weights={"control": 0.7, "treat": 0.3},
            expected_version=1,
        )
        revisions = self.catalog.list_revisions("exp_hist")
        self.assertEqual(len(revisions), 2)
        self.assertEqual(revisions[-1]["new_version"], 2)


if __name__ == "__main__":
    unittest.main()
