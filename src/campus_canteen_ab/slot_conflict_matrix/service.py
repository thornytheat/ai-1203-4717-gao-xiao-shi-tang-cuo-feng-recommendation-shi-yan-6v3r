from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from typing import Any, Sequence

from campus_canteen_ab.canteen_exp_catalog.contracts import (
    CanteenExperiment,
    CatalogSnapshot,
    ExperimentStatus,
)

from .contracts import (
    CacheMetadata,
    ConflictPair,
    CycleDependencyError,
    DependencyEdge,
    MatrixAuditReport,
    SlotConflictError,
)


def detect_dependency_cycles(edges: Sequence[DependencyEdge]) -> tuple[str, ...]:
    adjacency: dict[str, list[str]] = defaultdict(list)
    nodes: set[str] = set()
    for edge in edges:
        nodes.add(edge.upstream_id)
        nodes.add(edge.downstream_id)
        adjacency[edge.upstream_id].append(edge.downstream_id)

    for node_id in list(adjacency):
        adjacency[node_id] = sorted(set(adjacency[node_id]))

    visit_state: dict[str, int] = {}
    active_stack: list[str] = []
    post_order: list[str] = []

    def dfs(node_id: str) -> None:
        visit_state[node_id] = 1
        active_stack.append(node_id)
        for next_node in adjacency.get(node_id, []):
            state = visit_state.get(next_node, 0)
            if state == 1:
                cycle_start = active_stack.index(next_node)
                cycle_path = tuple(active_stack[cycle_start:] + [next_node])
                raise CycleDependencyError(cycle_path)
            if state == 0:
                dfs(next_node)
        active_stack.pop()
        visit_state[node_id] = 2
        post_order.append(node_id)

    for node_id in sorted(nodes):
        if visit_state.get(node_id, 0) == 0:
            dfs(node_id)

    post_order.reverse()
    return tuple(post_order)


class SlotConflictMatrixService:
    def __init__(self, code_version: str = "1.0.0") -> None:
        self.code_version = str(code_version)
        self._cached_key: str | None = None
        self._cached_payload: dict[str, Any] | None = None
        self._total_hits = 0
        self._total_misses = 0
        self._total_invalidations = 0

    def _compute_digest(self, payload: Any) -> str:
        canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
        return hashlib.sha256(canonical).hexdigest()

    def _normalize_edges(
        self,
        snapshot: CatalogSnapshot,
        extra_edges: Sequence[DependencyEdge] | None,
    ) -> tuple[DependencyEdge, ...]:
        edge_set: dict[tuple[str, str, str], DependencyEdge] = {}
        for upstream_id, downstream_id, relation in snapshot.dependency_edges:
            key = (upstream_id, downstream_id, relation)
            edge_set[key] = DependencyEdge(
                upstream_id=upstream_id,
                downstream_id=downstream_id,
                relation=relation,
            )
        if extra_edges:
            for edge in extra_edges:
                key = (edge.upstream_id, edge.downstream_id, edge.relation)
                edge_set[key] = edge
        return tuple(edge_set[key] for key in sorted(edge_set))

    def _build_cache_key(
        self,
        snapshot: CatalogSnapshot,
        rule_config: dict[str, Any],
        edges: Sequence[DependencyEdge],
    ) -> tuple[str, str, str]:
        rule_digest = self._compute_digest(rule_config)
        upstream_digest = self._compute_digest([edge.to_dict() for edge in edges])
        combined_key = self._compute_digest(
            {
                "code_version": self.code_version,
                "catalog_digest": snapshot.catalog_digest,
                "rule_digest": rule_digest,
                "upstream_digest": upstream_digest,
            }
        )
        return combined_key, rule_digest, upstream_digest

    def audit_conflicts(
        self,
        snapshot: CatalogSnapshot,
        rule_config: dict[str, Any] | None = None,
        extra_edges: Sequence[DependencyEdge] | None = None,
    ) -> MatrixAuditReport:
        normalized_rules = dict(rule_config or {})
        exclusive_stalls = tuple(
            sorted({str(item).strip() for item in normalized_rules.get("exclusive_stalls", []) if str(item).strip()})
        )
        normalized_rules["exclusive_stalls"] = list(exclusive_stalls)
        edges = self._normalize_edges(snapshot, extra_edges)

        topological_order = detect_dependency_cycles(edges)
        cache_key, rule_digest, upstream_digest = self._build_cache_key(
            snapshot, normalized_rules, edges
        )

        if self._cached_key == cache_key and self._cached_payload is not None:
            self._total_hits += 1
            cache_meta = CacheMetadata(
                cache_key=cache_key,
                code_version=self.code_version,
                catalog_digest=snapshot.catalog_digest,
                rule_digest=rule_digest,
                upstream_digest=upstream_digest,
                cache_hit=True,
                total_hits=self._total_hits,
                total_misses=self._total_misses,
                total_invalidations=self._total_invalidations,
            )
            return MatrixAuditReport(
                matrix_hash=self._cached_payload["matrix_hash"],
                has_hard_conflict=self._cached_payload["has_hard_conflict"],
                hard_conflicts=self._cached_payload["hard_conflicts"],
                orthogonal_overlaps=self._cached_payload["orthogonal_overlaps"],
                occupied_slots=self._cached_payload["occupied_slots"],
                topological_order=self._cached_payload["topological_order"],
                cache_meta=cache_meta,
                checked_experiment_count=self._cached_payload["checked_experiment_count"],
                exclusive_stalls_checked=exclusive_stalls,
            )

        if self._cached_key is not None and self._cached_key != cache_key:
            self._total_invalidations += 1
        self._total_misses += 1

        active_experiments = sorted(
            (
                exp
                for exp in snapshot.experiments.values()
                if exp.status == ExperimentStatus.ACTIVE
            ),
            key=lambda item: item.experiment_id,
        )

        occupied_slots_map: dict[str, list[str]] = defaultdict(list)
        for exp in active_experiments:
            for period in exp.meal_periods:
                for stall_id in exp.target_stalls:
                    slot_key = f"{exp.canteen_id}::{period}::{stall_id}"
                    occupied_slots_map[slot_key].append(exp.experiment_id)

        occupied_slots = {
            key: tuple(sorted(values)) for key, values in sorted(occupied_slots_map.items())
        }
        exclusive_set = set(exclusive_stalls)
        hard_conflicts: list[ConflictPair] = []
        orthogonal_overlaps: list[ConflictPair] = []

        for idx_a in range(len(active_experiments)):
            exp_a = active_experiments[idx_a]
            layer_a = snapshot.layers[exp_a.layer_id]
            for idx_b in range(idx_a + 1, len(active_experiments)):
                exp_b = active_experiments[idx_b]
                if exp_a.canteen_id != exp_b.canteen_id:
                    continue
                overlap_periods = tuple(sorted(set(exp_a.meal_periods) & set(exp_b.meal_periods)))
                if not overlap_periods:
                    continue
                overlap_stalls = tuple(sorted(set(exp_a.target_stalls) & set(exp_b.target_stalls)))
                if not overlap_stalls:
                    continue

                layer_b = snapshot.layers[exp_b.layer_id]
                same_layer = exp_a.layer_id == exp_b.layer_id
                same_mutex = layer_a.mutex_group == layer_b.mutex_group
                hits_exclusive = bool(set(overlap_stalls) & exclusive_set)

                if same_layer or same_mutex:
                    hard_conflicts.append(
                        ConflictPair(
                            experiment_a=exp_a.experiment_id,
                            experiment_b=exp_b.experiment_id,
                            canteen_id=exp_a.canteen_id,
                            layer_a=exp_a.layer_id,
                            layer_b=exp_b.layer_id,
                            mutex_group_a=layer_a.mutex_group,
                            mutex_group_b=layer_b.mutex_group,
                            overlapping_meal_periods=overlap_periods,
                            overlapping_stalls=overlap_stalls,
                            severity="HARD_CONFLICT",
                            reason=(
                                "same_layer_stall_overlap"
                                if same_layer
                                else "same_mutex_group_stall_overlap"
                            ),
                        )
                    )
                elif hits_exclusive:
                    hard_conflicts.append(
                        ConflictPair(
                            experiment_a=exp_a.experiment_id,
                            experiment_b=exp_b.experiment_id,
                            canteen_id=exp_a.canteen_id,
                            layer_a=exp_a.layer_id,
                            layer_b=exp_b.layer_id,
                            mutex_group_a=layer_a.mutex_group,
                            mutex_group_b=layer_b.mutex_group,
                            overlapping_meal_periods=overlap_periods,
                            overlapping_stalls=overlap_stalls,
                            severity="EXCLUSIVE_STALL_CONFLICT",
                            reason="exclusive_stall_cross_layer_overlap",
                        )
                    )
                else:
                    orthogonal_overlaps.append(
                        ConflictPair(
                            experiment_a=exp_a.experiment_id,
                            experiment_b=exp_b.experiment_id,
                            canteen_id=exp_a.canteen_id,
                            layer_a=exp_a.layer_id,
                            layer_b=exp_b.layer_id,
                            mutex_group_a=layer_a.mutex_group,
                            mutex_group_b=layer_b.mutex_group,
                            overlapping_meal_periods=overlap_periods,
                            overlapping_stalls=overlap_stalls,
                            severity="ORTHOGONAL_OVERLAP",
                            reason="independent_orthogonal_layers",
                        )
                    )

        hard_tuple = tuple(hard_conflicts)
        ortho_tuple = tuple(orthogonal_overlaps)
        matrix_hash = self._compute_digest(
            {
                "catalog_digest": snapshot.catalog_digest,
                "rule_digest": rule_digest,
                "hard_conflicts": [item.to_dict() for item in hard_tuple],
                "occupied_slots": {key: list(val) for key, val in occupied_slots.items()},
            }
        )
        self._cached_key = cache_key
        self._cached_payload = {
            "matrix_hash": matrix_hash,
            "has_hard_conflict": bool(hard_tuple),
            "hard_conflicts": hard_tuple,
            "orthogonal_overlaps": ortho_tuple,
            "occupied_slots": occupied_slots,
            "topological_order": topological_order,
            "checked_experiment_count": len(active_experiments),
        }
        cache_meta = CacheMetadata(
            cache_key=cache_key,
            code_version=self.code_version,
            catalog_digest=snapshot.catalog_digest,
            rule_digest=rule_digest,
            upstream_digest=upstream_digest,
            cache_hit=False,
            total_hits=self._total_hits,
            total_misses=self._total_misses,
            total_invalidations=self._total_invalidations,
        )
        return MatrixAuditReport(
            matrix_hash=matrix_hash,
            has_hard_conflict=bool(hard_tuple),
            hard_conflicts=hard_tuple,
            orthogonal_overlaps=ortho_tuple,
            occupied_slots=occupied_slots,
            topological_order=topological_order,
            cache_meta=cache_meta,
            checked_experiment_count=len(active_experiments),
            exclusive_stalls_checked=exclusive_stalls,
        )

    def validate_candidate_admission(
        self,
        snapshot: CatalogSnapshot,
        candidate: CanteenExperiment,
        rule_config: dict[str, Any] | None = None,
    ) -> MatrixAuditReport:
        merged_experiments = dict(snapshot.experiments)
        merged_experiments[candidate.experiment_id] = candidate
        synthetic_digest = self._compute_digest(
            {
                "base_digest": snapshot.catalog_digest,
                "candidate": candidate.to_dict(),
            }
        )
        synthetic_snapshot = CatalogSnapshot(
            catalog_digest=synthetic_digest,
            layers=snapshot.layers,
            experiments=merged_experiments,
            generated_at=snapshot.generated_at,
            dependency_edges=snapshot.dependency_edges,
        )
        report = self.audit_conflicts(synthetic_snapshot, rule_config=rule_config)
        candidate_conflicts = tuple(
            pair
            for pair in report.hard_conflicts
            if candidate.experiment_id in {pair.experiment_a, pair.experiment_b}
        )
        if candidate_conflicts:
            raise SlotConflictError(candidate.experiment_id, candidate_conflicts)
        return report
