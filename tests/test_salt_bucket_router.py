from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from campus_canteen_ab.canteen_exp_catalog import (
    CanteenExperimentCatalog,
    ExperimentStatus,
)
from campus_canteen_ab.salt_bucket_router import (
    DiningRequest,
    InvalidRequestError,
    SaltBucketRouter,
    compute_salted_bucket,
)


class TestSaltBucketRouter(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "router.sqlite3"
        self.catalog = CanteenExperimentCatalog(self.db_path)
        cfg = Path(__file__).resolve().parents[1] / "configs" / "canteen_experiments.json"
        self.snapshot = self.catalog.bootstrap_from_config(cfg)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_salted_bucket_determinism_and_layer_salt_isolation(self) -> None:
        bucket_a1 = compute_salted_bucket("stu20260015", "salt-layer-1", 10000)
        bucket_a2 = compute_salted_bucket("stu20260015", "salt-layer-1", 10000)
        bucket_b1 = compute_salted_bucket("stu20260015", "salt-layer-2", 10000)
        self.assertEqual(bucket_a1, bucket_a2)
        self.assertTrue(0 <= bucket_a1 < 10000)
        self.assertNotEqual(bucket_a1, bucket_b1)

    def test_trap13_late_out_of_order_event_accepted_and_marked(self) -> None:
        # TRAP-13: late event within allowed lateness window (600s) is counted and explicitly marked
        router = SaltBucketRouter(self.snapshot, allowed_lateness_sec=600)
        req_lead = DiningRequest(
            request_id="req-lead",
            student_id="stu1001",
            canteen_id="north_hall_1",
            meal_period="lunch",
            event_ts=1764735600,
            stall_candidates=("N1-01", "N1-03"),
        )
        req_late_ok = DiningRequest(
            request_id="req-late-10m",
            student_id="stu1002",
            canteen_id="north_hall_1",
            meal_period="lunch",
            event_ts=1764735000,
            stall_candidates=("N1-01", "N1-03"),
        )
        req_too_late = DiningRequest(
            request_id="req-late-20m",
            student_id="stu1003",
            canteen_id="north_hall_1",
            meal_period="lunch",
            event_ts=1764734400,
            stall_candidates=("N1-01", "N1-03"),
        )
        result = router.route_batch([req_lead, req_late_ok, req_too_late])

        late_assignments = [
            item for item in result.assignments if item.request_id == "req-late-10m"
        ]
        self.assertGreaterEqual(len(late_assignments), 1)
        for assignment in late_assignments:
            self.assertTrue(assignment.is_late)
            self.assertEqual(assignment.lateness_sec, 600)
            self.assertEqual(assignment.routing_status, "LATE_ACCEPTED")
            self.assertEqual(assignment.watermark_ts, 1764735600)

        self.assertEqual(len(result.dropped_requests), 1)
        self.assertEqual(result.dropped_requests[0]["request_id"], "req-late-20m")
        wm = result.watermark_states["north_hall_1"]
        self.assertEqual(wm.on_time_count, 1)
        self.assertEqual(wm.late_accepted_count, 1)
        self.assertEqual(wm.late_dropped_count, 1)

    def test_orthogonal_layers_produce_independent_assignments(self) -> None:
        router = SaltBucketRouter(self.snapshot, allowed_lateness_sec=600)
        requests = [
            DiningRequest(
                request_id=f"req-ortho-{idx}",
                student_id=f"stu-ortho-{idx:04d}",
                canteen_id="north_hall_1",
                meal_period="lunch",
                event_ts=1764735000 + idx,
                stall_candidates=("N1-03", "N1-04"),
            )
            for idx in range(300)
        ]
        batch = router.route_batch(requests)
        self.assertIn("layer_stagger_rank", batch.layer_arm_counts)
        self.assertIn("layer_coupon_nudge", batch.layer_arm_counts)
        self.assertEqual(len(batch.orthogonality_checks), 1)
        self.assertTrue(batch.orthogonality_checks[0].is_orthogonal)

    def test_killed_experiment_routes_all_students_to_control(self) -> None:
        self.catalog.transition_experiment_status(
            experiment_id="exp_north_lunch_stagger_v1",
            new_status=ExperimentStatus.KILLED_FALLBACK_CONTROL,
            expected_version=1,
            actor="guardrail",
            reason="sla_breach",
            force_control_only=True,
        )
        router = SaltBucketRouter(self.catalog.export_snapshot())
        requests = [
            DiningRequest(
                request_id=f"req-killed-{idx}",
                student_id=f"stu-killed-{idx}",
                canteen_id="north_hall_1",
                meal_period="lunch",
                event_ts=1764736000 + idx,
                stall_candidates=("N1-01", "N1-02"),
            )
            for idx in range(40)
        ]
        batch = router.route_batch(requests)
        stagger_rows = [
            item for item in batch.assignments if item.experiment_id == "exp_north_lunch_stagger_v1"
        ]
        self.assertEqual(len(stagger_rows), 40)
        for row in stagger_rows:
            self.assertEqual(row.assigned_arm, "control")
            self.assertTrue(row.is_fallback)
            self.assertEqual(row.reason_code, "KILL_SWITCH_CONTROL_FALLBACK")
            self.assertEqual(row.experiment_version, 2)

    def test_canteen_watermarks_are_partitioned_independently(self) -> None:
        router = SaltBucketRouter(self.snapshot, allowed_lateness_sec=300)
        req_north = DiningRequest("r-n1", "stu1", "north_hall_1", "lunch", 1764739000, stall_candidates=("N1-01",))
        req_south = DiningRequest("r-s1", "stu2", "south_hall_2", "lunch", 1764731000, stall_candidates=("S2-01",))
        batch = router.route_batch([req_north, req_south])
        south_rows = [item for item in batch.assignments if item.canteen_id == "south_hall_2"]
        self.assertEqual(len(south_rows), 1)
        self.assertFalse(south_rows[0].is_late)
        self.assertEqual(south_rows[0].routing_status, "ON_TIME")

    def test_stall_candidate_filter_skips_unmatched_experiments(self) -> None:
        router = SaltBucketRouter(self.snapshot)
        req = DiningRequest(
            request_id="req-unmatched-stall",
            student_id="stu555",
            canteen_id="north_hall_1",
            meal_period="lunch",
            event_ts=1764736000,
            stall_candidates=("N1-99",),
        )
        assignments, dropped = router.route_request(req)
        self.assertIsNone(dropped)
        self.assertEqual(assignments, [])

    def test_invalid_request_raises_error(self) -> None:
        router = SaltBucketRouter(self.snapshot)
        bad_req = DiningRequest(
            request_id="req-bad",
            student_id="",
            canteen_id="north_hall_1",
            meal_period="lunch",
            event_ts=1764736000,
        )
        with self.assertRaises(InvalidRequestError):
            router.route_request(bad_req)


if __name__ == "__main__":
    unittest.main()
