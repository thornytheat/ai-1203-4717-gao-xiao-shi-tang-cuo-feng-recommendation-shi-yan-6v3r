from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class SkewAuditError(Exception):
    """Raised when traffic skew audit inputs are invalid."""


@dataclass(frozen=True)
class ArmTrafficCount:
    arm_name: str
    observed_count: int
    expected_count: float
    expected_share: float
    observed_share: float
    relative_drift_pct: float
    pearson_residual: float
    wilson_low: float
    wilson_high: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "arm_name": self.arm_name,
            "observed_count": self.observed_count,
            "expected_count": round(self.expected_count, 4),
            "expected_share": round(self.expected_share, 6),
            "observed_share": round(self.observed_share, 6),
            "relative_drift_pct": round(self.relative_drift_pct, 4),
            "pearson_residual": round(self.pearson_residual, 4),
            "wilson_low": round(self.wilson_low, 6),
            "wilson_high": round(self.wilson_high, 6),
        }


@dataclass(frozen=True)
class SrmAuditResult:
    experiment_id: str
    experiment_version: int
    total_observed: int
    chi2_statistic: float
    degrees_of_freedom: int
    p_value: float
    max_relative_drift_pct: float
    status_code: str
    is_srm_detected: bool
    severity: str
    empty_bucket_arms: tuple[str, ...]
    arm_diagnostics: tuple[ArmTrafficCount, ...]
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "experiment_version": self.experiment_version,
            "total_observed": self.total_observed,
            "chi2_statistic": round(self.chi2_statistic, 6),
            "degrees_of_freedom": self.degrees_of_freedom,
            "p_value": round(self.p_value, 8),
            "max_relative_drift_pct": round(self.max_relative_drift_pct, 4),
            "status_code": self.status_code,
            "is_srm_detected": self.is_srm_detected,
            "severity": self.severity,
            "empty_bucket_arms": list(self.empty_bucket_arms),
            "arm_diagnostics": [item.to_dict() for item in self.arm_diagnostics],
            "reason": self.reason,
        }


@dataclass(frozen=True)
class StableSoftmaxResult:
    log_sum_exp: float
    max_logit: float
    probabilities: dict[str, float]
    entropy_nats: float
    all_finite: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "log_sum_exp": round(self.log_sum_exp, 8),
            "max_logit": round(self.max_logit, 8),
            "probabilities": {key: round(val, 8) for key, val in self.probabilities.items()},
            "entropy_nats": round(self.entropy_nats, 8),
            "all_finite": self.all_finite,
        }


@dataclass(frozen=True)
class BinaryEvalReport:
    status_code: str
    sample_count: int
    positive_count: int
    negative_count: int
    empty_positive_buckets: int
    precision: float | None
    recall: float | None
    f1_positive: float | None
    macro_f1: float | None
    micro_f1: float | None
    pr_auc: float | None
    accuracy: float | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "status_code": self.status_code,
            "sample_count": self.sample_count,
            "positive_count": self.positive_count,
            "negative_count": self.negative_count,
            "empty_positive_buckets": self.empty_positive_buckets,
            "precision": None if self.precision is None else round(self.precision, 6),
            "recall": None if self.recall is None else round(self.recall, 6),
            "f1_positive": None if self.f1_positive is None else round(self.f1_positive, 6),
            "macro_f1": None if self.macro_f1 is None else round(self.macro_f1, 6),
            "micro_f1": None if self.micro_f1 is None else round(self.micro_f1, 6),
            "pr_auc": None if self.pr_auc is None else round(self.pr_auc, 6),
            "accuracy": None if self.accuracy is None else round(self.accuracy, 6),
        }
