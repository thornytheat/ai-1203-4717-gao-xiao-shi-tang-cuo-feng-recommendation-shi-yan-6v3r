from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class CycleDependencyError(Exception):
    """Raised when experiment or layer dependency graph contains a directed cycle."""

    def __init__(self, cycle_path: tuple[str, ...]) -> None:
        self.cycle_path = cycle_path
        super().__init__(f"Dependency cycle detected: {' -> '.join(cycle_path)}")


class SlotConflictError(Exception):
    """Raised when admitting an experiment would violate canteen stall mutex constraints."""

    def __init__(self, candidate_id: str, conflicts: tuple[ConflictPair, ...]) -> None:
        self.candidate_id = candidate_id
        self.conflicts = conflicts
        summary = ", ".join(
            f"{item.experiment_a}<->{item.experiment_b}({','.join(item.overlapping_stalls)})"
            for item in conflicts
        )
        super().__init__(f"Slot conflict blocked admission for '{candidate_id}': {summary}")


@dataclass(frozen=True)
class DependencyEdge:
    upstream_id: str
    downstream_id: str
    relation: str = "depends_on"

    def to_dict(self) -> dict[str, Any]:
        return {
            "upstream_id": self.upstream_id,
            "downstream_id": self.downstream_id,
            "relation": self.relation,
        }


@dataclass(frozen=True)
class ConflictPair:
    experiment_a: str
    experiment_b: str
    canteen_id: str
    layer_a: str
    layer_b: str
    mutex_group_a: str
    mutex_group_b: str
    overlapping_meal_periods: tuple[str, ...]
    overlapping_stalls: tuple[str, ...]
    severity: str
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_a": self.experiment_a,
            "experiment_b": self.experiment_b,
            "canteen_id": self.canteen_id,
            "layer_a": self.layer_a,
            "layer_b": self.layer_b,
            "mutex_group_a": self.mutex_group_a,
            "mutex_group_b": self.mutex_group_b,
            "overlapping_meal_periods": list(self.overlapping_meal_periods),
            "overlapping_stalls": list(self.overlapping_stalls),
            "severity": self.severity,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class CacheMetadata:
    cache_key: str
    code_version: str
    catalog_digest: str
    rule_digest: str
    upstream_digest: str
    cache_hit: bool
    total_hits: int
    total_misses: int
    total_invalidations: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "cache_key": self.cache_key,
            "code_version": self.code_version,
            "catalog_digest": self.catalog_digest,
            "rule_digest": self.rule_digest,
            "upstream_digest": self.upstream_digest,
            "cache_hit": self.cache_hit,
            "total_hits": self.total_hits,
            "total_misses": self.total_misses,
            "total_invalidations": self.total_invalidations,
        }


@dataclass(frozen=True)
class MatrixAuditReport:
    matrix_hash: str
    has_hard_conflict: bool
    hard_conflicts: tuple[ConflictPair, ...]
    orthogonal_overlaps: tuple[ConflictPair, ...]
    occupied_slots: dict[str, tuple[str, ...]]
    topological_order: tuple[str, ...]
    cache_meta: CacheMetadata
    checked_experiment_count: int = 0
    exclusive_stalls_checked: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "matrix_hash": self.matrix_hash,
            "has_hard_conflict": self.has_hard_conflict,
            "checked_experiment_count": self.checked_experiment_count,
            "hard_conflicts": [item.to_dict() for item in self.hard_conflicts],
            "orthogonal_overlaps": [item.to_dict() for item in self.orthogonal_overlaps],
            "occupied_slots": {
                key: list(value) for key, value in sorted(self.occupied_slots.items())
            },
            "topological_order": list(self.topological_order),
            "exclusive_stalls_checked": list(self.exclusive_stalls_checked),
            "cache_meta": self.cache_meta.to_dict(),
        }
