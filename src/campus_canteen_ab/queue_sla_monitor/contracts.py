from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class QueueSlaError(Exception):
    """Raised when queue SLA guardrail or candidate debiasing inputs are invalid."""


@dataclass(frozen=True)
class QueueTelemetryEvent:
    event_id: str
    experiment_id: str
    arm_name: str
    canteen_id: str
    stall_id: str
    event_ts: int
    wait_seconds: float
    cancelled: bool
    display_position: int = 1
    meal_period: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "experiment_id": self.experiment_id,
            "arm_name": self.arm_name,
            "canteen_id": self.canteen_id,
            "stall_id": self.stall_id,
            "event_ts": self.event_ts,
            "wait_seconds": self.wait_seconds,
            "cancelled": self.cancelled,
            "display_position": self.display_position,
            "meal_period": self.meal_period,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> QueueTelemetryEvent:
        return cls(
            event_id=str(payload["event_id"]),
            experiment_id=str(payload["experiment_id"]),
            arm_name=str(payload["arm_name"]),
            canteen_id=str(payload["canteen_id"]),
            stall_id=str(payload["stall_id"]),
            event_ts=int(payload["event_ts"]),
            wait_seconds=float(payload["wait_seconds"]),
            cancelled=bool(payload["cancelled"]),
            display_position=int(payload.get("display_position", 1)),
            meal_period=str(payload.get("meal_period", "") or ""),
        )


@dataclass(frozen=True)
class StallBaselineStats:
    stall_id: str
    sample_count: int
    mean_wait_sec: float
    std_wait_sec: float
    p90_wait_sec: float
    cancel_rate: float
    oof_mean_waits: dict[str, float] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "stall_id": self.stall_id,
            "sample_count": self.sample_count,
            "mean_wait_sec": round(self.mean_wait_sec, 4),
            "std_wait_sec": round(self.std_wait_sec, 4),
            "p90_wait_sec": round(self.p90_wait_sec, 4),
            "cancel_rate": round(self.cancel_rate, 6),
            "oof_count": len(self.oof_mean_waits),
        }


@dataclass(frozen=True)
class StallCandidateScore:
    stall_id: str
    queue_penalty_raw: float
    dish_affinity_raw: float
    kitchen_throughput_raw: float
    display_position: int
    observed_click_rate: float = 0.2

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> StallCandidateScore:
        return cls(
            stall_id=str(payload["stall_id"]),
            queue_penalty_raw=float(payload["queue_penalty_raw"]),
            dish_affinity_raw=float(payload["dish_affinity_raw"]),
            kitchen_throughput_raw=float(payload["kitchen_throughput_raw"]),
            display_position=int(payload.get("display_position", 1)),
            observed_click_rate=float(payload.get("observed_click_rate", 0.2)),
        )


@dataclass(frozen=True)
class DebiasedRankItem:
    stall_id: str
    calibrated_score: float
    rrf_score: float
    ips_weight: float
    final_debiased_score: float
    rank: int
    channel_zscores: dict[str, float]

    def to_dict(self) -> dict[str, Any]:
        return {
            "stall_id": self.stall_id,
            "calibrated_score": round(self.calibrated_score, 6),
            "rrf_score": round(self.rrf_score, 6),
            "ips_weight": round(self.ips_weight, 6),
            "final_debiased_score": round(self.final_debiased_score, 6),
            "rank": self.rank,
            "channel_zscores": {key: round(val, 6) for key, val in self.channel_zscores.items()},
        }


@dataclass(frozen=True)
class GuardrailThresholds:
    max_avg_wait_delta_sec: float = 90.0
    warning_avg_wait_delta_sec: float = 45.0
    max_p90_wait_sec: float = 720.0
    max_cancel_rate_delta: float = 0.035
    warning_cancel_rate_delta: float = 0.018
    max_absolute_cancel_rate: float = 0.12
    min_events_per_arm: int = 20
    oof_folds: int = 5

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> GuardrailThresholds:
        return cls(
            max_avg_wait_delta_sec=float(payload.get("max_avg_wait_delta_sec", 90.0)),
            warning_avg_wait_delta_sec=float(payload.get("warning_avg_wait_delta_sec", 45.0)),
            max_p90_wait_sec=float(payload.get("max_p90_wait_sec", 720.0)),
            max_cancel_rate_delta=float(payload.get("max_cancel_rate_delta", 0.035)),
            warning_cancel_rate_delta=float(payload.get("warning_cancel_rate_delta", 0.018)),
            max_absolute_cancel_rate=float(payload.get("max_absolute_cancel_rate", 0.12)),
            min_events_per_arm=int(payload.get("min_events_per_arm", 20)),
            oof_folds=int(payload.get("oof_folds", 5)),
        )


@dataclass(frozen=True)
class ArmSlaSummary:
    arm_name: str
    event_count: int
    avg_wait_sec: float
    p90_wait_sec: float
    cancel_rate: float
    wait_delta_vs_control_sec: float
    cancel_rate_delta_vs_control: float
    baseline_residual_sec: float
    welch_t_wait: float
    status: str
    reasons: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "arm_name": self.arm_name,
            "event_count": self.event_count,
            "avg_wait_sec": round(self.avg_wait_sec, 4),
            "p90_wait_sec": round(self.p90_wait_sec, 4),
            "cancel_rate": round(self.cancel_rate, 6),
            "wait_delta_vs_control_sec": round(self.wait_delta_vs_control_sec, 4),
            "cancel_rate_delta_vs_control": round(self.cancel_rate_delta_vs_control, 6),
            "baseline_residual_sec": round(self.baseline_residual_sec, 4),
            "welch_t_wait": round(self.welch_t_wait, 4),
            "status": self.status,
            "reasons": list(self.reasons),
        }


@dataclass(frozen=True)
class SlaGuardrailResult:
    experiment_id: str
    experiment_version: int
    cutoff_ts: int
    control_arm: str
    overall_status: str
    breached_arms: tuple[str, ...]
    warning_arms: tuple[str, ...]
    breach_reasons: tuple[str, ...]
    arm_summaries: tuple[ArmSlaSummary, ...]
    historical_sample_count: int
    evaluation_sample_count: int
    future_events_excluded_from_baseline: int
    stall_baselines: dict[str, StallBaselineStats]

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "experiment_version": self.experiment_version,
            "cutoff_ts": self.cutoff_ts,
            "control_arm": self.control_arm,
            "overall_status": self.overall_status,
            "breached_arms": list(self.breached_arms),
            "warning_arms": list(self.warning_arms),
            "breach_reasons": list(self.breach_reasons),
            "arm_summaries": [item.to_dict() for item in self.arm_summaries],
            "historical_sample_count": self.historical_sample_count,
            "evaluation_sample_count": self.evaluation_sample_count,
            "future_events_excluded_from_baseline": self.future_events_excluded_from_baseline,
            "stall_baselines": {
                key: value.to_dict() for key, value in sorted(self.stall_baselines.items())
            },
        }
