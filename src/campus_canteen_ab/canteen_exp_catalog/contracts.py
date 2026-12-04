from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class CatalogError(Exception):
    """Base exception for canteen experiment catalog operations."""


class CatalogValidationError(CatalogError):
    """Raised when experiment layer or allocation parameters are invalid."""


class ExperimentNotFoundError(CatalogError):
    """Raised when an experiment or layer cannot be located in storage."""


class QuotaConservationError(CatalogError):
    """Raised when traffic bucket allocations violate total bucket conservation."""


class StaleVersionError(CatalogError):
    """Raised when an optimistic-lock update targets an outdated experiment version."""

    def __init__(self, experiment_id: str, expected_version: int, current_version: int) -> None:
        self.experiment_id = experiment_id
        self.expected_version = expected_version
        self.current_version = current_version
        super().__init__(
            f"Stale version for experiment '{experiment_id}': "
            f"expected={expected_version}, current={current_version}"
        )


@dataclass(frozen=True)
class VersionConflictDetail:
    """One experiment whose current version drifted from a batch decision."""

    experiment_id: str
    expected_version: int
    current_version: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "expected_version": self.expected_version,
            "current_version": self.current_version,
        }


class BatchStaleVersionError(StaleVersionError):
    """Raised when a multi-experiment batch optimistic lock finds any drifted version.

    The catalog transaction rolls back the entire batch so no experiment is mutated.
    """

    def __init__(self, conflicts: list[VersionConflictDetail] | tuple[VersionConflictDetail, ...]) -> None:
        self.conflicts = tuple(conflicts)
        first = self.conflicts[0]
        super().__init__(first.experiment_id, first.expected_version, first.current_version)
        self.message = (
            "Batch version conflict rejected as a whole: "
            + "; ".join(
                f"{item.experiment_id}: expected={item.expected_version} current={item.current_version}"
                for item in self.conflicts
            )
        )

    def __str__(self) -> str:
        return self.message


@dataclass(frozen=True)
class MealSplitOverride:
    """Meal-period-scoped guardrail override for one experiment.

    ``control_only=True`` forces that meal's traffic to the control arm without
    rewriting the experiment's canonical ``bucket_slices`` (so other meal periods
    keep their configured split). ``blocked_stalls`` lists stalls under a local
    push-stop for that meal.
    """

    meal_period: str
    control_only: bool = False
    blocked_stalls: tuple[str, ...] = field(default_factory=tuple)
    action_key: str = ""
    updated_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "meal_period": self.meal_period,
            "control_only": self.control_only,
            "blocked_stalls": list(self.blocked_stalls),
            "action_key": self.action_key,
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "MealSplitOverride":
        return cls(
            meal_period=str(payload["meal_period"]),
            control_only=bool(payload.get("control_only", False)),
            blocked_stalls=tuple(str(item) for item in payload.get("blocked_stalls", [])),
            action_key=str(payload.get("action_key", "")),
            updated_at=str(payload.get("updated_at", "")),
        )


@dataclass(frozen=True)
class MealOverrideChange:
    """One atomic meal-scoped guardrail change inside a version-checked batch."""

    experiment_id: str
    meal_period: str
    action: str
    stall_ids: tuple[str, ...]
    expected_version: int
    actor: str
    reason: str
    action_key: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "meal_period": self.meal_period,
            "action": self.action,
            "stall_ids": list(self.stall_ids),
            "expected_version": self.expected_version,
            "actor": self.actor,
            "reason": self.reason,
            "action_key": self.action_key,
        }


class ExperimentStatus(str, Enum):
    ACTIVE = "ACTIVE"
    PAUSED = "PAUSED"
    KILLED_FALLBACK_CONTROL = "KILLED_FALLBACK_CONTROL"
    ARCHIVED = "ARCHIVED"


@dataclass(frozen=True)
class TrafficBucketSlice:
    arm_name: str
    target_weight: float
    start_bucket: int
    end_bucket: int
    bucket_count: int

    def contains(self, bucket_id: int) -> bool:
        return self.start_bucket <= bucket_id < self.end_bucket

    def to_dict(self) -> dict[str, Any]:
        return {
            "arm_name": self.arm_name,
            "target_weight": self.target_weight,
            "start_bucket": self.start_bucket,
            "end_bucket": self.end_bucket,
            "bucket_count": self.bucket_count,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> TrafficBucketSlice:
        return cls(
            arm_name=str(payload["arm_name"]),
            target_weight=float(payload["target_weight"]),
            start_bucket=int(payload["start_bucket"]),
            end_bucket=int(payload["end_bucket"]),
            bucket_count=int(payload["bucket_count"]),
        )


@dataclass(frozen=True)
class ExperimentLayerConfig:
    layer_id: str
    layer_name: str
    salt: str
    total_buckets: int
    mutex_group: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "layer_name": self.layer_name,
            "salt": self.salt,
            "total_buckets": self.total_buckets,
            "mutex_group": self.mutex_group,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> ExperimentLayerConfig:
        return cls(
            layer_id=str(payload["layer_id"]),
            layer_name=str(payload["layer_name"]),
            salt=str(payload["salt"]),
            total_buckets=int(payload["total_buckets"]),
            mutex_group=str(payload["mutex_group"]),
        )


@dataclass(frozen=True)
class CanteenExperiment:
    experiment_id: str
    name: str
    layer_id: str
    canteen_id: str
    meal_periods: tuple[str, ...]
    target_stalls: tuple[str, ...]
    control_arm: str
    total_buckets: int
    bucket_slices: tuple[TrafficBucketSlice, ...]
    status: ExperimentStatus
    version: int
    priority: int = 10
    updated_at: str = ""
    meal_overrides: dict[str, MealSplitOverride] = field(default_factory=dict)

    def arm_weight_map(self) -> dict[str, float]:
        if self.total_buckets <= 0:
            return {}
        return {
            item.arm_name: item.bucket_count / float(self.total_buckets)
            for item in self.bucket_slices
        }

    def meal_override(self, meal_period: str) -> MealSplitOverride | None:
        return self.meal_overrides.get(str(meal_period))

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "name": self.name,
            "layer_id": self.layer_id,
            "canteen_id": self.canteen_id,
            "meal_periods": list(self.meal_periods),
            "target_stalls": list(self.target_stalls),
            "control_arm": self.control_arm,
            "total_buckets": self.total_buckets,
            "bucket_slices": [item.to_dict() for item in self.bucket_slices],
            "status": self.status.value,
            "version": self.version,
            "priority": self.priority,
            "updated_at": self.updated_at,
            "meal_overrides": {
                key: value.to_dict() for key, value in sorted(self.meal_overrides.items())
            },
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> CanteenExperiment:
        raw_overrides = payload.get("meal_overrides", {}) or {}
        meal_overrides = {
            str(key): MealSplitOverride.from_dict(value)
            for key, value in raw_overrides.items()
            if isinstance(value, dict)
        }
        return cls(
            experiment_id=str(payload["experiment_id"]),
            name=str(payload["name"]),
            layer_id=str(payload["layer_id"]),
            canteen_id=str(payload["canteen_id"]),
            meal_periods=tuple(str(item) for item in payload["meal_periods"]),
            target_stalls=tuple(str(item) for item in payload["target_stalls"]),
            control_arm=str(payload["control_arm"]),
            total_buckets=int(payload["total_buckets"]),
            bucket_slices=tuple(
                TrafficBucketSlice.from_dict(item) for item in payload["bucket_slices"]
            ),
            status=ExperimentStatus(str(payload["status"])),
            version=int(payload["version"]),
            priority=int(payload.get("priority", 10)),
            updated_at=str(payload.get("updated_at", "")),
            meal_overrides=meal_overrides,
        )


@dataclass(frozen=True)
class CatalogSnapshot:
    catalog_digest: str
    layers: dict[str, ExperimentLayerConfig]
    experiments: dict[str, CanteenExperiment]
    generated_at: str
    dependency_edges: tuple[tuple[str, str, str], ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "catalog_digest": self.catalog_digest,
            "generated_at": self.generated_at,
            "layers": {key: value.to_dict() for key, value in sorted(self.layers.items())},
            "experiments": {
                key: value.to_dict() for key, value in sorted(self.experiments.items())
            },
            "dependency_edges": [
                {"upstream_id": edge[0], "downstream_id": edge[1], "relation": edge[2]}
                for edge in self.dependency_edges
            ],
        }


@dataclass(frozen=True)
class VersionUpdateReceipt:
    experiment_id: str
    previous_version: int
    new_version: int
    status: ExperimentStatus
    actor: str
    reason: str
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "previous_version": self.previous_version,
            "new_version": self.new_version,
            "status": self.status.value,
            "actor": self.actor,
            "reason": self.reason,
            "updated_at": self.updated_at,
        }
