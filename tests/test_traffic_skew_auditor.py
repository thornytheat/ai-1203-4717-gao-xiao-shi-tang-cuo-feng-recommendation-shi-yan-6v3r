from __future__ import annotations

import math
import unittest
from decimal import Decimal, getcontext

from campus_canteen_ab.canteen_exp_catalog import (
    CanteenExperiment,
    ExperimentStatus,
    allocate_buckets_largest_remainder,
)
from campus_canteen_ab.traffic_skew_auditor import (
    SkewAuditError,
    TrafficSkewAuditor,
)


def _make_experiment(weights: dict[str, float]) -> CanteenExperiment:
    return CanteenExperiment(
        experiment_id="exp_srm_test",
        name="食堂流量偏移测试实验",
        layer_id="layer_stagger_rank",
        canteen_id="north_hall_1",
        meal_periods=("lunch",),
        target_stalls=("N1-01", "N1-02"),
        control_arm="control",
        total_buckets=10000,
        bucket_slices=allocate_buckets_largest_remainder(weights, 10000),
        status=ExperimentStatus.ACTIVE,
        version=1,
    )


class TestTrafficSkewAuditor(unittest.TestCase):
    def setUp(self) -> None:
        self.auditor = TrafficSkewAuditor(
            alpha_warning=0.01,
            alpha_critical=0.001,
            min_total_samples=100,
            max_relative_drift_pct=8.0,
        )

    def test_trap31_extreme_logits_logsumexp_softmax_stability(self) -> None:
        # TRAP-31: extreme logits +-500 must produce finite probabilities matching high-precision reference
        extreme_logits = {
            "control": 500.0,
            "stagger_a": 499.0,
            "stagger_b": -500.0,
        }
        result = self.auditor.calibrate_arm_logits(extreme_logits)
        self.assertTrue(result.all_finite)
        self.assertTrue(math.isfinite(result.log_sum_exp))
        self.assertAlmostEqual(sum(result.probabilities.values()), 1.0, places=9)

        getcontext().prec = 60
        shift = Decimal("500")
        exp_ctrl = (Decimal("500") - shift).exp()
        exp_a = (Decimal("499") - shift).exp()
        exp_b = (Decimal("-500") - shift).exp()
        ref_sum = exp_ctrl + exp_a + exp_b
        ref_lse = float(shift + ref_sum.ln())
        ref_prob_ctrl = float(exp_ctrl / ref_sum)
        ref_prob_a = float(exp_a / ref_sum)

        self.assertLess(abs(result.log_sum_exp - ref_lse), 1e-6)
        self.assertLess(abs(result.probabilities["control"] - ref_prob_ctrl), 1e-6)
        self.assertLess(abs(result.probabilities["stagger_a"] - ref_prob_a), 1e-6)
        self.assertEqual(result.probabilities["stagger_b"], 0.0)

    def test_trap43_empty_positive_and_zero_bucket_safe_metrics(self) -> None:
        # TRAP-43: zero-positive evaluation and empty traffic buckets must never divide by zero
        exp = _make_experiment({"control": 0.34, "arm_a": 0.33, "arm_b": 0.33})
        srm_empty_bucket = self.auditor.audit_experiment_srm(
            exp,
            {"control": 120, "arm_a": 110, "arm_b": 0},
        )
        self.assertEqual(srm_empty_bucket.status_code, "EMPTY_BUCKET")
        self.assertTrue(srm_empty_bucket.is_srm_detected)
        self.assertEqual(srm_empty_bucket.empty_bucket_arms, ("arm_b",))

        srm_zero_total = self.auditor.audit_experiment_srm(
            exp,
            {"control": 0, "arm_a": 0, "arm_b": 0},
        )
        self.assertEqual(srm_zero_total.status_code, "EMPTY_TRAFFIC")
        self.assertFalse(srm_zero_total.is_srm_detected)

        eval_all_neg = self.auditor.evaluate_alert_classifier(
            labels=[0, 0, 0, 0, 0, 0],
            scores=[0.1, 0.2, 0.3, 0.05, 0.4, 0.15],
        )
        self.assertEqual(eval_all_neg.status_code, "EMPTY_POSITIVES")
        self.assertEqual(eval_all_neg.empty_positive_buckets, 1)
        self.assertIsNone(eval_all_neg.pr_auc)
        self.assertIsNone(eval_all_neg.f1_positive)

        eval_empty = self.auditor.evaluate_alert_classifier(labels=[], scores=[])
        self.assertEqual(eval_empty.status_code, "EMPTY_DATASET")

    def test_healthy_balanced_traffic_passes_srm(self) -> None:
        exp = _make_experiment({"control": 0.5, "treat": 0.5})
        result = self.auditor.audit_experiment_srm(exp, {"control": 506, "treat": 494})
        self.assertEqual(result.status_code, "HEALTHY")
        self.assertFalse(result.is_srm_detected)
        self.assertGreater(result.p_value, 0.5)

    def test_severe_traffic_skew_triggers_srm_critical(self) -> None:
        exp = _make_experiment({"control": 0.4, "arm_a": 0.3, "arm_b": 0.3})
        result = self.auditor.audit_experiment_srm(
            exp,
            {"control": 620, "arm_a": 210, "arm_b": 170},
        )
        self.assertEqual(result.status_code, "SRM_CRITICAL")
        self.assertTrue(result.is_srm_detected)
        self.assertLess(result.p_value, 0.001)
        self.assertGreater(result.max_relative_drift_pct, 8.0)

    def test_small_sample_returns_insufficient_sample(self) -> None:
        exp = _make_experiment({"control": 0.5, "treat": 0.5})
        result = self.auditor.audit_experiment_srm(exp, {"control": 35, "treat": 15})
        self.assertEqual(result.status_code, "INSUFFICIENT_SAMPLE")
        self.assertFalse(result.is_srm_detected)

    def test_binary_classifier_metrics_on_imbalanced_positives(self) -> None:
        labels = [1, 1, 0, 0, 0, 0, 0, 0, 0, 0]
        scores = [0.92, 0.78, 0.61, 0.44, 0.35, 0.29, 0.18, 0.14, 0.08, 0.02]
        report = self.auditor.evaluate_alert_classifier(labels, scores, threshold=0.5)
        self.assertEqual(report.status_code, "OK")
        self.assertIsNotNone(report.pr_auc)
        self.assertGreater(report.pr_auc or 0.0, 0.95)
        self.assertAlmostEqual(report.recall or 0.0, 1.0, places=6)
        self.assertAlmostEqual(report.precision or 0.0, 2.0 / 3.0, places=6)

    def test_negative_counts_or_non_finite_logits_raise_error(self) -> None:
        exp = _make_experiment({"control": 0.5, "treat": 0.5})
        with self.assertRaises(SkewAuditError):
            self.auditor.audit_experiment_srm(exp, {"control": -1, "treat": 100})
        with self.assertRaises(SkewAuditError):
            self.auditor.calibrate_arm_logits({"control": float("nan"), "treat": 1.0})


if __name__ == "__main__":
    unittest.main()
