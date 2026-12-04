from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class InvalidRequestError(Exception):
    """Raised when an incoming campus dining routing request is malformed."""


@dataclass(frozen=True)
class DiningRequest:
    request_id: str
    student_id: str
    canteen_id: str
    meal_period: str
    event_ts: int
    channel: str = "campus_miniapp"
    stall_candidates: tuple[str, ...] = field(default_factory=tuple)
    extra_tags: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "student_id": self.student_id,
            "canteen_id": self.canteen_id,
            "meal_period": self.meal_period,
            "event_ts": self.event_ts,
            "channel": self.channel,
            "stall_candidates": list(self.stall_candidates),
            "extra_tags": dict(self.extra_tags),
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> DiningRequest:
        return cls(
            request_id=str(payload["request_id"]),
            student_id=str(payload["student_id"]),
            canteen_id=str(payload["canteen_id"]),
            meal_period=str(payload["meal_period"]),
            event_ts=int(payload["event_ts"]),
            channel=str(payload.get("channel", "campus_miniapp")),
            stall_candidates=tuple(str(item) for item in payload.get("stall_candidates", [])),
            extra_tags={
                str(key): str(val) for key, val in dict(payload.get("extra_tags", {})).items()
            },
        )


@dataclass(frozen=True)
class BucketAssignment:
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
    reason_code: str
    guardrail_action: str = ""
    guardrail_blocked_stalls: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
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
            "reason_code": self.reason_code,
            "guardrail_action": self.guardrail_action,
            "guardrail_blocked_stalls": list(self.guardrail_blocked_stalls),
        }


@dataclass(frozen=True)
class WatermarkStatus:
    canteen_id: str
    watermark_ts: int
    allowed_lateness_sec: int
    on_time_count: int
    late_accepted_count: int
    late_dropped_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "canteen_id": self.canteen_id,
            "watermark_ts": self.watermark_ts,
            "allowed_lateness_sec": self.allowed_lateness_sec,
            "on_time_count": self.on_time_count,
            "late_accepted_count": self.late_accepted_count,
            "late_dropped_count": self.late_dropped_count,
        }


@dataclass(frozen=True)
class OrthogonalityReport:
    layer_a: str
    layer_b: str
    sample_size: int
    chi2_independence: float
    max_cell_deviation: float
    is_orthogonal: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_a": self.layer_a,
            "layer_b": self.layer_b,
            "sample_size": self.sample_size,
            "chi2_independence": round(self.chi2_independence, 6),
            "max_cell_deviation": round(self.max_cell_deviation, 6),
            "is_orthogonal": self.is_orthogonal,
        }


@dataclass(frozen=True)
class RoutedBatchResult:
    assignments: tuple[BucketAssignment, ...]
    dropped_requests: tuple[dict[str, Any], ...]
    watermark_states: dict[str, WatermarkStatus]
    orthogonality_checks: tuple[OrthogonalityReport, ...]
    layer_arm_counts: dict[str, dict[str, int]]

    def to_dict(self) -> dict[str, Any]:
        return {
            "assignment_count": len(self.assignments),
            "dropped_count": len(self.dropped_requests),
            "assignments": [item.to_dict() for item in self.assignments],
            "dropped_requests": list(self.dropped_requests),
            "watermark_states": {
                key: value.to_dict() for key, value in sorted(self.watermark_states.items())
            },
            "orthogonality_checks": [item.to_dict() for item in self.orthogonality_checks],
            "layer_arm_counts": self.layer_arm_counts,
        }
