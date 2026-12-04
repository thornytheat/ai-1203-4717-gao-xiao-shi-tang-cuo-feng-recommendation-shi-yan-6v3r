from __future__ import annotations

import math
from typing import Sequence

from campus_canteen_ab.canteen_exp_catalog.contracts import CanteenExperiment

from .contracts import (
    ArmTrafficCount,
    BinaryEvalReport,
    SkewAuditError,
    SrmAuditResult,
    StableSoftmaxResult,
)
from .math_stats import (
    chi_square_p_value,
    compute_safe_binary_metrics,
    stable_logsumexp,
    stable_softmax,
    wilson_interval,
)


class TrafficSkewAuditor:
    def __init__(
        self,
        alpha_warning: float = 0.01,
        alpha_critical: float = 0.001,
        min_total_samples: int = 100,
        max_relative_drift_pct: float = 8.0,
    ) -> None:
        if not (0.0 < alpha_critical <= alpha_warning < 1.0):
            raise SkewAuditError("alpha thresholds must satisfy 0 < alpha_critical <= alpha_warning < 1")
        self.alpha_warning = float(alpha_warning)
        self.alpha_critical = float(alpha_critical)
        self.min_total_samples = int(min_total_samples)
        self.max_relative_drift_pct = float(max_relative_drift_pct)

    def calibrate_arm_logits(self, arm_logits: dict[str, float]) -> StableSoftmaxResult:
        if not arm_logits:
            raise SkewAuditError("arm_logits cannot be empty")
        ordered_names = list(arm_logits.keys())
        logit_values = [float(arm_logits[name]) for name in ordered_names]
        if any(not math.isfinite(item) for item in logit_values):
            raise SkewAuditError("arm_logits contains non-finite values")

        lse = stable_logsumexp(logit_values)
        probs = stable_softmax(logit_values)
        prob_map = {name: prob for name, prob in zip(ordered_names, probs)}
        entropy = -sum(prob * math.log(prob) for prob in probs if prob > 0.0)
        all_finite = math.isfinite(lse) and all(math.isfinite(val) for val in probs)
        return StableSoftmaxResult(
            log_sum_exp=lse,
            max_logit=max(logit_values),
            probabilities=prob_map,
            entropy_nats=entropy,
            all_finite=all_finite,
        )

    def audit_experiment_srm(
        self,
        experiment: CanteenExperiment,
        observed_counts: dict[str, int],
    ) -> SrmAuditResult:
        active_slices = [item for item in experiment.bucket_slices if item.bucket_count > 0]
        if not active_slices:
            raise SkewAuditError(f"Experiment '{experiment.experiment_id}' has no active bucket slices")

        total_buckets = sum(item.bucket_count for item in active_slices)
        for arm_name, raw_count in observed_counts.items():
            if int(raw_count) < 0:
                raise SkewAuditError(f"Negative observed count for arm '{arm_name}': {raw_count}")

        total_observed = sum(int(observed_counts.get(item.arm_name, 0)) for item in active_slices)
        if total_observed == 0:
            empty_arms = tuple(item.arm_name for item in active_slices)
            return SrmAuditResult(
                experiment_id=experiment.experiment_id,
                experiment_version=experiment.version,
                total_observed=0,
                chi2_statistic=0.0,
                degrees_of_freedom=max(0, len(active_slices) - 1),
                p_value=1.0,
                max_relative_drift_pct=0.0,
                status_code="EMPTY_TRAFFIC",
                is_srm_detected=False,
                severity="INFO",
                empty_bucket_arms=empty_arms,
                arm_diagnostics=tuple(),
                reason="no_observed_traffic_in_active_arms",
            )

        arm_diagnostics: list[ArmTrafficCount] = []
        empty_bucket_arms: list[str] = []
        chi2_stat = 0.0
        max_rel_drift = 0.0

        for bucket_slice in active_slices:
            arm_name = bucket_slice.arm_name
            expected_share = bucket_slice.bucket_count / float(total_buckets)
            expected_count = expected_share * float(total_observed)
            observed = int(observed_counts.get(arm_name, 0))
            observed_share = observed / float(total_observed)
            if observed == 0 and expected_share > 0.0:
                empty_bucket_arms.append(arm_name)

            if expected_count > 0.0:
                diff = observed - expected_count
                chi2_stat += (diff * diff) / expected_count
                pearson_res = diff / math.sqrt(expected_count)
                rel_drift = abs(diff) / expected_count * 100.0
            else:
                pearson_res = 0.0
                rel_drift = 0.0

            if rel_drift > max_rel_drift:
                max_rel_drift = rel_drift
            low_ci, high_ci = wilson_interval(observed, total_observed)
            arm_diagnostics.append(
                ArmTrafficCount(
                    arm_name=arm_name,
                    observed_count=observed,
                    expected_count=expected_count,
                    expected_share=expected_share,
                    observed_share=observed_share,
                    relative_drift_pct=rel_drift,
                    pearson_residual=pearson_res,
                    wilson_low=low_ci,
                    wilson_high=high_ci,
                )
            )

        degrees_of_freedom = max(0, len(active_slices) - 1)
        if degrees_of_freedom == 0:
            return SrmAuditResult(
                experiment_id=experiment.experiment_id,
                experiment_version=experiment.version,
                total_observed=total_observed,
                chi2_statistic=0.0,
                degrees_of_freedom=0,
                p_value=1.0,
                max_relative_drift_pct=0.0,
                status_code="SINGLE_ARM_FALLBACK",
                is_srm_detected=False,
                severity="INFO",
                empty_bucket_arms=tuple(empty_bucket_arms),
                arm_diagnostics=tuple(arm_diagnostics),
                reason="single_active_arm_no_srm_comparison",
            )

        p_value = chi_square_p_value(chi2_stat, degrees_of_freedom)

        if empty_bucket_arms and total_observed >= self.min_total_samples:
            return SrmAuditResult(
                experiment_id=experiment.experiment_id,
                experiment_version=experiment.version,
                total_observed=total_observed,
                chi2_statistic=chi2_stat,
                degrees_of_freedom=degrees_of_freedom,
                p_value=p_value,
                max_relative_drift_pct=max_rel_drift,
                status_code="EMPTY_BUCKET",
                is_srm_detected=True,
                severity="CRITICAL",
                empty_bucket_arms=tuple(empty_bucket_arms),
                arm_diagnostics=tuple(arm_diagnostics),
                reason=f"active_arms_received_zero_traffic:{','.join(empty_bucket_arms)}",
            )

        if total_observed < self.min_total_samples:
            return SrmAuditResult(
                experiment_id=experiment.experiment_id,
                experiment_version=experiment.version,
                total_observed=total_observed,
                chi2_statistic=chi2_stat,
                degrees_of_freedom=degrees_of_freedom,
                p_value=p_value,
                max_relative_drift_pct=max_rel_drift,
                status_code="INSUFFICIENT_SAMPLE",
                is_srm_detected=False,
                severity="INFO",
                empty_bucket_arms=tuple(empty_bucket_arms),
                arm_diagnostics=tuple(arm_diagnostics),
                reason=f"sample_below_minimum:{total_observed}<{self.min_total_samples}",
            )

        if p_value < self.alpha_critical and max_rel_drift >= self.max_relative_drift_pct:
            return SrmAuditResult(
                experiment_id=experiment.experiment_id,
                experiment_version=experiment.version,
                total_observed=total_observed,
                chi2_statistic=chi2_stat,
                degrees_of_freedom=degrees_of_freedom,
                p_value=p_value,
                max_relative_drift_pct=max_rel_drift,
                status_code="SRM_CRITICAL",
                is_srm_detected=True,
                severity="CRITICAL",
                empty_bucket_arms=tuple(empty_bucket_arms),
                arm_diagnostics=tuple(arm_diagnostics),
                reason="chi_square_p_below_critical_with_drift_exceeded",
            )

        if p_value < self.alpha_warning:
            return SrmAuditResult(
                experiment_id=experiment.experiment_id,
                experiment_version=experiment.version,
                total_observed=total_observed,
                chi2_statistic=chi2_stat,
                degrees_of_freedom=degrees_of_freedom,
                p_value=p_value,
                max_relative_drift_pct=max_rel_drift,
                status_code="SRM_WARNING",
                is_srm_detected=True,
                severity="WARNING",
                empty_bucket_arms=tuple(empty_bucket_arms),
                arm_diagnostics=tuple(arm_diagnostics),
                reason="chi_square_p_below_warning_threshold",
            )

        return SrmAuditResult(
            experiment_id=experiment.experiment_id,
            experiment_version=experiment.version,
            total_observed=total_observed,
            chi2_statistic=chi2_stat,
            degrees_of_freedom=degrees_of_freedom,
            p_value=p_value,
            max_relative_drift_pct=max_rel_drift,
            status_code="HEALTHY",
            is_srm_detected=False,
            severity="OK",
            empty_bucket_arms=tuple(empty_bucket_arms),
            arm_diagnostics=tuple(arm_diagnostics),
            reason="traffic_ratio_matches_allocated_buckets",
        )

    def evaluate_alert_classifier(
        self,
        labels: Sequence[int],
        scores: Sequence[float],
        threshold: float = 0.5,
    ) -> BinaryEvalReport:
        try:
            metrics = compute_safe_binary_metrics(labels, scores, threshold=threshold)
        except ValueError as exc:
            raise SkewAuditError(str(exc)) from exc
        return BinaryEvalReport(
            status_code=str(metrics["status_code"]),
            sample_count=int(metrics["sample_count"]),
            positive_count=int(metrics["positive_count"]),
            negative_count=int(metrics["negative_count"]),
            empty_positive_buckets=int(metrics["empty_positive_buckets"]),
            precision=metrics["precision"],
            recall=metrics["recall"],
            f1_positive=metrics["f1_positive"],
            macro_f1=metrics["macro_f1"],
            micro_f1=metrics["micro_f1"],
            pr_auc=metrics["pr_auc"],
            accuracy=metrics["accuracy"],
        )
