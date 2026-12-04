from __future__ import annotations

import unittest

from campus_canteen_ab.canteen_exp_catalog import (
    CanteenExperiment,
    ExperimentStatus,
    allocate_buckets_largest_remainder,
)
from campus_canteen_ab.queue_sla_monitor import (
    GuardrailThresholds,
    QueueSlaError,
    QueueSlaMonitor,
    QueueTelemetryEvent,
    StallCandidateScore,
    fit_historical_baselines,
    fuse_and_debias_candidates,
)


def _make_experiment() -> CanteenExperiment:
    return CanteenExperiment(
        experiment_id="exp_north_lunch_stagger_v1",
        name="北园午高峰错峰排序",
        layer_id="layer_stagger_rank",
        canteen_id="north_hall_1",
        meal_periods=("lunch",),
        target_stalls=("N1-01", "N1-02", "N1-03", "N1-04"),
        control_arm="control",
        total_buckets=10000,
        bucket_slices=allocate_buckets_largest_remainder(
            {"control": 0.5, "stagger_eta_penalized": 0.5}, 10000
        ),
        status=ExperimentStatus.ACTIVE,
        version=1,
    )


class TestQueueSlaMonitor(unittest.TestCase):
    def test_trap42_no_future_leakage_in_queue_baseline(self) -> None:
        # TRAP-42: mutating or injecting future events (>= cutoff_ts) must not alter historical baseline stats or OOF features
        cutoff_ts = 1764734000
        hist_events = [
            QueueTelemetryEvent(
                event_id=f"hist-{idx}",
                experiment_id="exp_north_lunch_stagger_v1",
                arm_name="control",
                canteen_id="north_hall_1",
                stall_id="N1-01" if idx % 2 == 0 else "N1-02",
                event_ts=cutoff_ts - 1000 + idx * 25,
                wait_seconds=180.0 + (idx % 5) * 20.0,
                cancelled=(idx % 10 == 0),
            )
            for idx in range(24)
        ]
        future_calm = [
            QueueTelemetryEvent(
                event_id=f"fut-{idx}",
                experiment_id="exp_north_lunch_stagger_v1",
                arm_name="stagger_eta_penalized",
                canteen_id="north_hall_1",
                stall_id="N1-01",
                event_ts=cutoff_ts + idx * 10,
                wait_seconds=190.0,
                cancelled=False,
            )
            for idx in range(15)
        ]
        future_extreme = [
            QueueTelemetryEvent(
                event_id=f"fut-{idx}",
                experiment_id="exp_north_lunch_stagger_v1",
                arm_name="stagger_eta_penalized",
                canteen_id="north_hall_1",
                stall_id="N1-01",
                event_ts=cutoff_ts + idx * 10,
                wait_seconds=9999.0,
                cancelled=True,
            )
            for idx in range(15)
        ]

        base_a, hist_cnt_a, fut_cnt_a = fit_historical_baselines(hist_events + future_calm, cutoff_ts)
        base_b, hist_cnt_b, fut_cnt_b = fit_historical_baselines(hist_events + future_extreme, cutoff_ts)

        self.assertEqual(hist_cnt_a, 24)
        self.assertEqual(hist_cnt_b, 24)
        self.assertEqual(fut_cnt_a, 15)
        self.assertEqual(fut_cnt_b, 15)
        for stall_id in ("N1-01", "N1-02"):
            self.assertEqual(base_a[stall_id].mean_wait_sec, base_b[stall_id].mean_wait_sec)
            self.assertEqual(base_a[stall_id].std_wait_sec, base_b[stall_id].std_wait_sec)
            self.assertEqual(base_a[stall_id].p90_wait_sec, base_b[stall_id].p90_wait_sec)
            self.assertEqual(base_a[stall_id].oof_mean_waits, base_b[stall_id].oof_mean_waits)

    def test_trap50_scale_invariant_fusion_and_ips_debiasing(self) -> None:
        # TRAP-50: scaling a single channel by 1000x preserves ranking; IPS lifts high-quality tail stalls
        base_candidates = [
            StallCandidateScore("N1-01", queue_penalty_raw=38.0, dish_affinity_raw=0.70, kitchen_throughput_raw=95.0, display_position=1, observed_click_rate=0.22),
            StallCandidateScore("N1-02", queue_penalty_raw=26.0, dish_affinity_raw=0.68, kitchen_throughput_raw=110.0, display_position=2, observed_click_rate=0.20),
            StallCandidateScore("N1-03", queue_penalty_raw=10.0, dish_affinity_raw=0.82, kitchen_throughput_raw=160.0, display_position=6, observed_click_rate=0.19),
            StallCandidateScore("N1-04", queue_penalty_raw=19.0, dish_affinity_raw=0.75, kitchen_throughput_raw=135.0, display_position=4, observed_click_rate=0.18),
        ]
        scaled_candidates = [
            StallCandidateScore(
                stall_id=item.stall_id,
                queue_penalty_raw=item.queue_penalty_raw * 1000.0,
                dish_affinity_raw=item.dish_affinity_raw,
                kitchen_throughput_raw=item.kitchen_throughput_raw,
                display_position=item.display_position,
                observed_click_rate=item.observed_click_rate,
            )
            for item in base_candidates
        ]

        ranked_base = fuse_and_debias_candidates(base_candidates, method="zscore")
        ranked_scaled = fuse_and_debias_candidates(scaled_candidates, method="zscore")
        self.assertEqual(
            [item.stall_id for item in ranked_base],
            [item.stall_id for item in ranked_scaled],
        )
        for item_a, item_b in zip(ranked_base, ranked_scaled):
            self.assertAlmostEqual(item_a.final_debiased_score, item_b.final_debiased_score, places=8)

        # Tail stall N1-03 at position 6 gets higher IPS weight and ranks top-1 after debiasing
        self.assertEqual(ranked_base[0].stall_id, "N1-03")
        pos1_ips = next(item.ips_weight for item in ranked_base if item.stall_id == "N1-01")
        pos6_ips = next(item.ips_weight for item in ranked_base if item.stall_id == "N1-03")
        self.assertGreater(pos6_ips, pos1_ips)

        ranked_rrf = fuse_and_debias_candidates(base_candidates, method="rrf")
        ranked_rrf_scaled = fuse_and_debias_candidates(scaled_candidates, method="rrf")
        self.assertEqual(
            [item.stall_id for item in ranked_rrf],
            [item.stall_id for item in ranked_rrf_scaled],
        )

    def test_healthy_queue_and_cancel_rate_passes_guardrail(self) -> None:
        exp = _make_experiment()
        cutoff_ts = 1764734000
        events = []
        for step in range(25):
            events.append(
                QueueTelemetryEvent(
                    f"c-{step}", exp.experiment_id, "control", "north_hall_1", "N1-01",
                    cutoff_ts + step * 10, 230.0 + (step % 4) * 10.0, step == 10
                )
            )
            events.append(
                QueueTelemetryEvent(
                    f"t-{step}", exp.experiment_id, "stagger_eta_penalized", "north_hall_1", "N1-02",
                    cutoff_ts + step * 10, 215.0 + (step % 4) * 10.0, step == 12
                )
            )
        monitor = QueueSlaMonitor()
        result = monitor.evaluate_experiment_sla(exp, events, cutoff_ts=cutoff_ts)
        self.assertEqual(result.overall_status, "HEALTHY")
        self.assertEqual(result.breached_arms, ())

    def test_queue_wait_spike_breaches_sla_guardrail(self) -> None:
        exp = _make_experiment()
        cutoff_ts = 1764734000
        events = []
        for step in range(25):
            events.append(
                QueueTelemetryEvent(
                    f"c-{step}", exp.experiment_id, "control", "north_hall_1", "N1-01",
                    cutoff_ts + step * 10, 220.0, False
                )
            )
            events.append(
                QueueTelemetryEvent(
                    f"t-{step}", exp.experiment_id, "stagger_eta_penalized", "north_hall_1", "N1-01",
                    cutoff_ts + step * 10, 380.0 + (step % 5) * 40.0, step % 4 == 0
                )
            )
        monitor = QueueSlaMonitor()
        result = monitor.evaluate_experiment_sla(exp, events, cutoff_ts=cutoff_ts)
        self.assertEqual(result.overall_status, "BREACHED")
        self.assertIn("stagger_eta_penalized", result.breached_arms)
        self.assertTrue(any("wait_delta_exceeded" in msg for msg in result.breach_reasons))

    def test_moderate_degradation_triggers_warning_status(self) -> None:
        exp = _make_experiment()
        cutoff_ts = 1764734000
        events = []
        for step in range(25):
            events.append(
                QueueTelemetryEvent(
                    f"c-{step}", exp.experiment_id, "control", "north_hall_1", "N1-01",
                    cutoff_ts + step * 10, 200.0, False
                )
            )
            events.append(
                QueueTelemetryEvent(
                    f"t-{step}", exp.experiment_id, "stagger_eta_penalized", "north_hall_1", "N1-01",
                    cutoff_ts + step * 10, 260.0, False
                )
            )
        monitor = QueueSlaMonitor(GuardrailThresholds(warning_avg_wait_delta_sec=45.0, max_avg_wait_delta_sec=90.0))
        result = monitor.evaluate_experiment_sla(exp, events, cutoff_ts=cutoff_ts)
        self.assertEqual(result.overall_status, "WARNING")
        self.assertIn("stagger_eta_penalized", result.warning_arms)

    def test_insufficient_events_returns_insufficient_data(self) -> None:
        exp = _make_experiment()
        cutoff_ts = 1764734000
        events = [
            QueueTelemetryEvent("c-1", exp.experiment_id, "control", "north_hall_1", "N1-01", cutoff_ts + 10, 210.0, False),
            QueueTelemetryEvent("t-1", exp.experiment_id, "stagger_eta_penalized", "north_hall_1", "N1-01", cutoff_ts + 20, 600.0, True),
        ]
        monitor = QueueSlaMonitor(GuardrailThresholds(min_events_per_arm=20))
        result = monitor.evaluate_experiment_sla(exp, events, cutoff_ts=cutoff_ts)
        self.assertEqual(result.overall_status, "HEALTHY")
        treat_summary = next(item for item in result.arm_summaries if item.arm_name == "stagger_eta_penalized")
        self.assertEqual(treat_summary.status, "INSUFFICIENT_DATA")

    def test_invalid_method_or_cutoff_raises_queue_sla_error(self) -> None:
        with self.assertRaises(QueueSlaError):
            fit_historical_baselines([], cutoff_ts=0)
        with self.assertRaises(QueueSlaError):
            fuse_and_debias_candidates(
                [StallCandidateScore("N1-01", 10.0, 0.5, 100.0, 1)],
                method="unsupported_method",
            )


if __name__ == "__main__":
    unittest.main()
