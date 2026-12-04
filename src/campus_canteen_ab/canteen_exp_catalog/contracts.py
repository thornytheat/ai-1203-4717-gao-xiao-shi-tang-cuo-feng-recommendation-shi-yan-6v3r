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

    def arm_weight_map(self) -> dict[str, float]:
        if self.total_buckets <= 0:
            return {}
        return {
            item.arm_name: item.bucket_count / float(self.total_buckets)
            for item in self.bucket_slices
        }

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
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> CanteenExperiment:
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
