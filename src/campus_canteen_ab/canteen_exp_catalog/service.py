from __future__ import annotations

import hashlib
import json
import math
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

from .contracts import (
    BatchStaleVersionError,
    CanteenExperiment,
    CatalogSnapshot,
    CatalogValidationError,
    ExperimentLayerConfig,
    ExperimentNotFoundError,
    ExperimentStatus,
    MealOverrideChange,
    MealSplitOverride,
    QuotaConservationError,
    StaleVersionError,
    TrafficBucketSlice,
    VersionConflictDetail,
    VersionUpdateReceipt,
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def allocate_buckets_largest_remainder(
    arm_weights: dict[str, float],
    total_buckets: int,
) -> tuple[TrafficBucketSlice, ...]:
    if total_buckets <= 0:
        raise CatalogValidationError(f"total_buckets must be positive, got {total_buckets}")
    if not arm_weights:
        raise CatalogValidationError("arm_weights cannot be empty")

    cleaned: list[tuple[str, float]] = []
    weight_sum = 0.0
    for arm_name, raw_weight in arm_weights.items():
        normalized_name = str(arm_name).strip()
        if not normalized_name:
            raise CatalogValidationError("arm name cannot be blank")
        weight_val = float(raw_weight)
        if not math.isfinite(weight_val) or weight_val < 0.0:
            raise CatalogValidationError(
                f"arm '{normalized_name}' has invalid weight: {raw_weight}"
            )
        cleaned.append((normalized_name, weight_val))
        weight_sum += weight_val

    if weight_sum <= 0.0:
        raise CatalogValidationError("sum of arm_weights must be strictly positive")

    exact_entries: list[tuple[str, float, int, float]] = []
    allocated_floor_sum = 0
    for arm_name, weight_val in cleaned:
        normalized_share = weight_val / weight_sum
        exact_quota = normalized_share * float(total_buckets)
        floor_buckets = int(math.floor(exact_quota))
        remainder = exact_quota - float(floor_buckets)
        exact_entries.append((arm_name, normalized_share, floor_buckets, remainder))
        allocated_floor_sum += floor_buckets

    leftover = total_buckets - allocated_floor_sum
    if leftover < 0:
        raise QuotaConservationError(
            f"floor sum {allocated_floor_sum} exceeded total_buckets {total_buckets}"
        )

    ranked_indices = sorted(
        range(len(exact_entries)),
        key=lambda idx: (-exact_entries[idx][3], exact_entries[idx][0]),
    )
    final_counts = [entry[2] for entry in exact_entries]
    for rank_pos in range(leftover):
        chosen_idx = ranked_indices[rank_pos]
        final_counts[chosen_idx] += 1

    if sum(final_counts) != total_buckets:
        raise QuotaConservationError(
            f"bucket conservation violated: allocated={sum(final_counts)} != total={total_buckets}"
        )

    slices: list[TrafficBucketSlice] = []
    cursor = 0
    for idx, entry in enumerate(exact_entries):
        arm_name, normalized_share, _floor_val, _rem = entry
        count = final_counts[idx]
        bucket_slice = TrafficBucketSlice(
            arm_name=arm_name,
            target_weight=round(normalized_share, 8),
            start_bucket=cursor,
            end_bucket=cursor + count,
            bucket_count=count,
        )
        slices.append(bucket_slice)
        cursor += count

    if cursor != total_buckets:
        raise QuotaConservationError(
            f"contiguous cursor mismatch: end={cursor} != total={total_buckets}"
        )
    return tuple(slices)


class CanteenExperimentCatalog:
    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    def _initialize_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS experiment_layers (
                    layer_id TEXT PRIMARY KEY,
                    layer_name TEXT NOT NULL,
                    salt TEXT NOT NULL,
                    total_buckets INTEGER NOT NULL,
                    mutex_group TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS canteen_experiments (
                    experiment_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    layer_id TEXT NOT NULL,
                    canteen_id TEXT NOT NULL,
                    meal_periods_json TEXT NOT NULL,
                    target_stalls_json TEXT NOT NULL,
                    control_arm TEXT NOT NULL,
                    total_buckets INTEGER NOT NULL,
                    bucket_slices_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 10,
                    updated_at TEXT NOT NULL,
                    meal_overrides_json TEXT NOT NULL DEFAULT '{}',
                    FOREIGN KEY (layer_id) REFERENCES experiment_layers(layer_id)
                );

                CREATE TABLE IF NOT EXISTS experiment_revisions (
                    revision_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    experiment_id TEXT NOT NULL,
                    previous_version INTEGER NOT NULL,
                    new_version INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    actor TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS layer_dependencies (
                    upstream_id TEXT NOT NULL,
                    downstream_id TEXT NOT NULL,
                    relation TEXT NOT NULL,
                    PRIMARY KEY (upstream_id, downstream_id, relation)
                );
                """
            )
            existing_columns = {
                row["name"]
                for row in conn.execute("PRAGMA table_info(canteen_experiments)").fetchall()
            }
            if "meal_overrides_json" not in existing_columns:
                conn.execute(
                    "ALTER TABLE canteen_experiments "
                    "ADD COLUMN meal_overrides_json TEXT NOT NULL DEFAULT '{}'"
                )

    def upsert_layer(self, layer: ExperimentLayerConfig) -> ExperimentLayerConfig:
        if not layer.layer_id.strip() or not layer.salt.strip():
            raise CatalogValidationError("layer_id and salt must be non-empty")
        if layer.total_buckets <= 0:
            raise CatalogValidationError("layer total_buckets must be positive")
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO experiment_layers (layer_id, layer_name, salt, total_buckets, mutex_group)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(layer_id) DO UPDATE SET
                    layer_name = excluded.layer_name,
                    salt = excluded.salt,
                    total_buckets = excluded.total_buckets,
                    mutex_group = excluded.mutex_group
                """,
                (
                    layer.layer_id,
                    layer.layer_name,
                    layer.salt,
                    layer.total_buckets,
                    layer.mutex_group,
                ),
            )
        return layer

    def register_dependency_edge(self, upstream_id: str, downstream_id: str, relation: str) -> None:
        if not upstream_id.strip() or not downstream_id.strip():
            raise CatalogValidationError("dependency edge endpoints must be non-empty")
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO layer_dependencies (upstream_id, downstream_id, relation)
                VALUES (?, ?, ?)
                """,
                (upstream_id.strip(), downstream_id.strip(), relation.strip() or "depends_on"),
            )

    def get_layer(self, layer_id: str) -> ExperimentLayerConfig:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT layer_id, layer_name, salt, total_buckets, mutex_group "
                "FROM experiment_layers WHERE layer_id = ?",
                (layer_id,),
            ).fetchone()
        if row is None:
            raise ExperimentNotFoundError(f"Layer '{layer_id}' not found")
        return ExperimentLayerConfig(
            layer_id=row["layer_id"],
            layer_name=row["layer_name"],
            salt=row["salt"],
            total_buckets=int(row["total_buckets"]),
            mutex_group=row["mutex_group"],
        )

    def list_layers(self) -> list[ExperimentLayerConfig]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT layer_id, layer_name, salt, total_buckets, mutex_group "
                "FROM experiment_layers ORDER BY layer_id ASC"
            ).fetchall()
        return [
            ExperimentLayerConfig(
                layer_id=row["layer_id"],
                layer_name=row["layer_name"],
                salt=row["salt"],
                total_buckets=int(row["total_buckets"]),
                mutex_group=row["mutex_group"],
            )
            for row in rows
        ]

    def create_experiment(
        self,
        experiment_id: str,
        name: str,
        layer_id: str,
        canteen_id: str,
        meal_periods: list[str] | tuple[str, ...],
        target_stalls: list[str] | tuple[str, ...],
        arm_weights: dict[str, float],
        control_arm: str = "control",
        status: ExperimentStatus = ExperimentStatus.ACTIVE,
        priority: int = 10,
        actor: str = "system",
    ) -> CanteenExperiment:
        layer = self.get_layer(layer_id)
        clean_periods = tuple(sorted({str(item).strip() for item in meal_periods if str(item).strip()}))
        clean_stalls = tuple(sorted({str(item).strip() for item in target_stalls if str(item).strip()}))
        if not experiment_id.strip() or not canteen_id.strip():
            raise CatalogValidationError("experiment_id and canteen_id must be non-empty")
        if not clean_periods or not clean_stalls:
            raise CatalogValidationError("meal_periods and target_stalls must be non-empty")
        if control_arm not in arm_weights:
            raise CatalogValidationError(
                f"control_arm '{control_arm}' must appear in arm_weights"
            )

        slices = allocate_buckets_largest_remainder(arm_weights, layer.total_buckets)
        timestamp = _utc_now_iso()
        experiment = CanteenExperiment(
            experiment_id=experiment_id.strip(),
            name=name.strip() or experiment_id.strip(),
            layer_id=layer.layer_id,
            canteen_id=canteen_id.strip(),
            meal_periods=clean_periods,
            target_stalls=clean_stalls,
            control_arm=control_arm,
            total_buckets=layer.total_buckets,
            bucket_slices=slices,
            status=status,
            version=1,
            priority=int(priority),
            updated_at=timestamp,
        )
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO canteen_experiments (
                    experiment_id, name, layer_id, canteen_id, meal_periods_json,
                    target_stalls_json, control_arm, total_buckets, bucket_slices_json,
                    status, version, priority, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    experiment.experiment_id,
                    experiment.name,
                    experiment.layer_id,
                    experiment.canteen_id,
                    json.dumps(list(experiment.meal_periods), ensure_ascii=False),
                    json.dumps(list(experiment.target_stalls), ensure_ascii=False),
                    experiment.control_arm,
                    experiment.total_buckets,
                    json.dumps([item.to_dict() for item in experiment.bucket_slices], ensure_ascii=False),
                    experiment.status.value,
                    experiment.version,
                    experiment.priority,
                    experiment.updated_at,
                ),
            )
            conn.execute(
                """
                INSERT INTO experiment_revisions (
                    experiment_id, previous_version, new_version, status, actor, reason, payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    experiment.experiment_id,
                    0,
                    1,
                    experiment.status.value,
                    actor,
                    "initial_creation",
                    json.dumps(experiment.to_dict(), ensure_ascii=False),
                    timestamp,
                ),
            )
        return experiment

    def _row_to_experiment(self, row: sqlite3.Row) -> CanteenExperiment:
        raw_slices = json.loads(row["bucket_slices_json"])
        raw_overrides = json.loads(row["meal_overrides_json"] or "{}")
        meal_overrides = {
            str(meal_period): MealSplitOverride.from_dict(raw_override)
            for meal_period, raw_override in raw_overrides.items()
            if isinstance(raw_override, dict)
        }
        return CanteenExperiment(
            experiment_id=row["experiment_id"],
            name=row["name"],
            layer_id=row["layer_id"],
            canteen_id=row["canteen_id"],
            meal_periods=tuple(json.loads(row["meal_periods_json"])),
            target_stalls=tuple(json.loads(row["target_stalls_json"])),
            control_arm=row["control_arm"],
            total_buckets=int(row["total_buckets"]),
            bucket_slices=tuple(TrafficBucketSlice.from_dict(item) for item in raw_slices),
            status=ExperimentStatus(row["status"]),
            version=int(row["version"]),
            priority=int(row["priority"]),
            updated_at=row["updated_at"],
            meal_overrides=meal_overrides,
        )

    def get_experiment(self, experiment_id: str) -> CanteenExperiment:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM canteen_experiments WHERE experiment_id = ?",
                (experiment_id,),
            ).fetchone()
        if row is None:
            raise ExperimentNotFoundError(f"Experiment '{experiment_id}' not found")
        return self._row_to_experiment(row)

    def list_experiments(
        self,
        canteen_id: str | None = None,
        status: ExperimentStatus | None = None,
    ) -> list[CanteenExperiment]:
        clauses: list[str] = []
        params: list[Any] = []
        if canteen_id:
            clauses.append("canteen_id = ?")
            params.append(canteen_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status.value)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = f"SELECT * FROM canteen_experiments {where_sql} ORDER BY priority ASC, experiment_id ASC"
        with self._connect() as conn:
            rows = conn.execute(query, params).fetchall()
        return [self._row_to_experiment(row) for row in rows]

    def update_experiment_weights(
        self,
        experiment_id: str,
        arm_weights: dict[str, float],
        expected_version: int,
        actor: str = "operator",
        reason: str = "weight_rebalance",
        target_stalls: list[str] | tuple[str, ...] | None = None,
    ) -> VersionUpdateReceipt:
        current = self.get_experiment(experiment_id)
        if current.control_arm not in arm_weights:
            raise CatalogValidationError(
                f"control_arm '{current.control_arm}' must remain in arm_weights"
            )
        new_slices = allocate_buckets_largest_remainder(arm_weights, current.total_buckets)
        stalls_tuple = (
            tuple(sorted({str(item).strip() for item in target_stalls if str(item).strip()}))
            if target_stalls is not None
            else current.target_stalls
        )
        if not stalls_tuple:
            raise CatalogValidationError("target_stalls cannot be empty")

        timestamp = _utc_now_iso()
        new_version = expected_version + 1
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE canteen_experiments
                SET bucket_slices_json = ?,
                    target_stalls_json = ?,
                    version = ?,
                    updated_at = ?
                WHERE experiment_id = ? AND version = ?
                """,
                (
                    json.dumps([item.to_dict() for item in new_slices], ensure_ascii=False),
                    json.dumps(list(stalls_tuple), ensure_ascii=False),
                    new_version,
                    timestamp,
                    experiment_id,
                    expected_version,
                ),
            )
            if cursor.rowcount == 0:
                latest_row = conn.execute(
                    "SELECT version FROM canteen_experiments WHERE experiment_id = ?",
                    (experiment_id,),
                ).fetchone()
                latest_version = int(latest_row["version"]) if latest_row else -1
                raise StaleVersionError(experiment_id, expected_version, latest_version)

            conn.execute(
                """
                INSERT INTO experiment_revisions (
                    experiment_id, previous_version, new_version, status, actor, reason, payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    experiment_id,
                    expected_version,
                    new_version,
                    current.status.value,
                    actor,
                    reason,
                    json.dumps(
                        {
                            "arm_weights": arm_weights,
                            "target_stalls": list(stalls_tuple),
                        },
                        ensure_ascii=False,
                    ),
                    timestamp,
                ),
            )

        return VersionUpdateReceipt(
            experiment_id=experiment_id,
            previous_version=expected_version,
            new_version=new_version,
            status=current.status,
            actor=actor,
            reason=reason,
            updated_at=timestamp,
        )

    def transition_experiment_status(
        self,
        experiment_id: str,
        new_status: ExperimentStatus,
        expected_version: int,
        actor: str,
        reason: str,
        force_control_only: bool = False,
    ) -> VersionUpdateReceipt:
        current = self.get_experiment(experiment_id)
        slices_to_save = current.bucket_slices
        if force_control_only:
            control_only_weights = {
                item.arm_name: (1.0 if item.arm_name == current.control_arm else 0.0)
                for item in current.bucket_slices
            }
            slices_to_save = allocate_buckets_largest_remainder(
                control_only_weights, current.total_buckets
            )

        timestamp = _utc_now_iso()
        new_version = expected_version + 1
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE canteen_experiments
                SET status = ?,
                    bucket_slices_json = ?,
                    version = ?,
                    updated_at = ?
                WHERE experiment_id = ? AND version = ?
                """,
                (
                    new_status.value,
                    json.dumps([item.to_dict() for item in slices_to_save], ensure_ascii=False),
                    new_version,
                    timestamp,
                    experiment_id,
                    expected_version,
                ),
            )
            if cursor.rowcount == 0:
                latest_row = conn.execute(
                    "SELECT version FROM canteen_experiments WHERE experiment_id = ?",
                    (experiment_id,),
                ).fetchone()
                latest_version = int(latest_row["version"]) if latest_row else -1
                raise StaleVersionError(experiment_id, expected_version, latest_version)

            conn.execute(
                """
                INSERT INTO experiment_revisions (
                    experiment_id, previous_version, new_version, status, actor, reason, payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    experiment_id,
                    expected_version,
                    new_version,
                    new_status.value,
                    actor,
                    reason,
                    json.dumps(
                        {
                            "force_control_only": force_control_only,
                            "slices": [item.to_dict() for item in slices_to_save],
                        },
                        ensure_ascii=False,
                    ),
                    timestamp,
                ),
            )

        return VersionUpdateReceipt(
            experiment_id=experiment_id,
            previous_version=expected_version,
            new_version=new_version,
            status=new_status,
            actor=actor,
            reason=reason,
            updated_at=timestamp,
        )

    def list_revisions(self, experiment_id: str) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT revision_id, experiment_id, previous_version, new_version, status, actor, reason, created_at
                FROM experiment_revisions
                WHERE experiment_id = ?
                ORDER BY revision_id ASC
                """,
                (experiment_id,),
            ).fetchall()
        return [dict(row) for row in rows]

    def apply_meal_overrides_batch(
        self,
        changes: Sequence[MealOverrideChange],
    ) -> tuple[VersionUpdateReceipt, ...]:
        """Apply a whole batch of meal-scoped guardrail overrides atomically.

        Every change is checked against ``canteen_experiments.version`` inside one
        ``BEGIN IMMEDIATE`` transaction. If any experiment drifted (concurrent weight
        tuning / rollback), :class:`BatchStaleVersionError` is raised with ALL
        conflicts and the transaction rolls back — the entire decision batch is
        rejected and no experiment is mutated.

        The canonical ``bucket_slices`` are never rewritten: a lunch override only
        changes routing for the overridden ``meal_period``, so a shared experiment's
        dinner split stays intact.
        """
        if not changes:
            return ()

        timestamp = _utc_now_iso()
        receipts: list[VersionUpdateReceipt] = []
        conflicts: list[VersionConflictDetail] = []

        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            staged: list[
                tuple[MealOverrideChange, sqlite3.Row, dict[str, Any], MealSplitOverride]
            ] = []

            for change in changes:
                if not change.experiment_id.strip() or not change.meal_period.strip():
                    raise CatalogValidationError(
                        "MealOverrideChange requires experiment_id and meal_period"
                    )
                row = conn.execute(
                    "SELECT * FROM canteen_experiments WHERE experiment_id = ?",
                    (change.experiment_id,),
                ).fetchone()
                if row is None:
                    raise ExperimentNotFoundError(
                        f"Experiment '{change.experiment_id}' not found"
                    )
                current_version = int(row["version"])
                if current_version != change.expected_version:
                    conflicts.append(
                        VersionConflictDetail(
                            experiment_id=change.experiment_id,
                            expected_version=change.expected_version,
                            current_version=current_version,
                        )
                    )
                    continue

                raw_overrides = json.loads(row["meal_overrides_json"] or "{}")
                existing_raw = raw_overrides.get(change.meal_period)
                existing_override = (
                    MealSplitOverride.from_dict(existing_raw)
                    if isinstance(existing_raw, dict)
                    else None
                )
                if change.action == "COORDINATED_ROLLBACK":
                    new_override = MealSplitOverride(
                        meal_period=change.meal_period,
                        control_only=True,
                        blocked_stalls=(),
                        action_key=change.action_key,
                        updated_at=timestamp,
                    )
                elif change.action == "LOCAL_PUSH_STOP":
                    merged_blocked = tuple(
                        sorted(
                            set(
                                list(existing_override.blocked_stalls if existing_override else ())
                                + list(change.stall_ids)
                            )
                        )
                    )
                    new_override = MealSplitOverride(
                        meal_period=change.meal_period,
                        control_only=bool(existing_override.control_only if existing_override else False),
                        blocked_stalls=merged_blocked,
                        action_key=change.action_key or (existing_override.action_key if existing_override else ""),
                        updated_at=timestamp,
                    )
                else:
                    raise CatalogValidationError(
                        f"Unsupported meal override action: {change.action!r}"
                    )
                raw_overrides[change.meal_period] = new_override.to_dict()
                staged.append((change, row, raw_overrides, new_override))

            if conflicts:
                raise BatchStaleVersionError(conflicts)

            for change, row, raw_overrides, new_override in staged:
                new_version = change.expected_version + 1
                cursor = conn.execute(
                    """
                    UPDATE canteen_experiments
                    SET meal_overrides_json = ?,
                        version = ?,
                        updated_at = ?
                    WHERE experiment_id = ? AND version = ?
                    """,
                    (
                        json.dumps(raw_overrides, ensure_ascii=False),
                        new_version,
                        timestamp,
                        change.experiment_id,
                        change.expected_version,
                    ),
                )
                if cursor.rowcount == 0:
                    latest = conn.execute(
                        "SELECT version FROM canteen_experiments WHERE experiment_id = ?",
                        (change.experiment_id,),
                    ).fetchone()
                    raise BatchStaleVersionError(
                        [
                            VersionConflictDetail(
                                experiment_id=change.experiment_id,
                                expected_version=change.expected_version,
                                current_version=int(latest["version"]) if latest else -1,
                            )
                        ]
                    )

                conn.execute(
                    """
                    INSERT INTO experiment_revisions (
                        experiment_id, previous_version, new_version, status, actor, reason, payload_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        change.experiment_id,
                        change.expected_version,
                        new_version,
                        row["status"],
                        change.actor,
                        change.reason,
                        json.dumps(
                            {
                                "guardrail_batch": True,
                                "meal_period": change.meal_period,
                                "guardrail_action": change.action,
                                "stall_ids": list(change.stall_ids),
                                "action_key": change.action_key,
                                "meal_override": new_override.to_dict(),
                                "meal_overrides": raw_overrides,
                            },
                            ensure_ascii=False,
                        ),
                        timestamp,
                    ),
                )
                receipts.append(
                    VersionUpdateReceipt(
                        experiment_id=change.experiment_id,
                        previous_version=change.expected_version,
                        new_version=new_version,
                        status=ExperimentStatus(row["status"]),
                        actor=change.actor,
                        reason=change.reason,
                        updated_at=timestamp,
                    )
                )

        return tuple(receipts)

    def bootstrap_from_config(self, config_path: str | Path) -> CatalogSnapshot:
        payload = json.loads(Path(config_path).read_text(encoding="utf-8"))
        for raw_layer in payload.get("layers", []):
            self.upsert_layer(ExperimentLayerConfig.from_dict(raw_layer))
        for raw_edge in payload.get("dependency_edges", []):
            self.register_dependency_edge(
                str(raw_edge["upstream_id"]),
                str(raw_edge["downstream_id"]),
                str(raw_edge.get("relation", "depends_on")),
            )
        existing_ids = {item.experiment_id for item in self.list_experiments()}
        for raw_exp in payload.get("experiments", []):
            exp_id = str(raw_exp["experiment_id"])
            if exp_id in existing_ids:
                continue
            self.create_experiment(
                experiment_id=exp_id,
                name=str(raw_exp["name"]),
                layer_id=str(raw_exp["layer_id"]),
                canteen_id=str(raw_exp["canteen_id"]),
                meal_periods=list(raw_exp["meal_periods"]),
                target_stalls=list(raw_exp["target_stalls"]),
                arm_weights=dict(raw_exp["arm_weights"]),
                control_arm=str(raw_exp.get("control_arm", "control")),
                status=ExperimentStatus(str(raw_exp.get("status", "ACTIVE"))),
                priority=int(raw_exp.get("priority", 10)),
                actor="bootstrap",
            )
        return self.export_snapshot()

    def export_snapshot(self) -> CatalogSnapshot:
        layers = {item.layer_id: item for item in self.list_layers()}
        experiments = {item.experiment_id: item for item in self.list_experiments()}
        with self._connect() as conn:
            edge_rows = conn.execute(
                "SELECT upstream_id, downstream_id, relation FROM layer_dependencies "
                "ORDER BY upstream_id ASC, downstream_id ASC, relation ASC"
            ).fetchall()
        edges = tuple(
            (row["upstream_id"], row["downstream_id"], row["relation"]) for row in edge_rows
        )
        canonical_body = {
            "layers": {key: value.to_dict() for key, value in sorted(layers.items())},
            "experiments": {
                key: {
                    field_name: field_value
                    for field_name, field_value in value.to_dict().items()
                    if field_name != "updated_at"
                }
                for key, value in sorted(experiments.items())
            },
            "dependency_edges": [list(edge) for edge in edges],
        }
        encoded = json.dumps(canonical_body, sort_keys=True, ensure_ascii=False).encode("utf-8")
        digest = hashlib.sha256(encoded).hexdigest()
        return CatalogSnapshot(
            catalog_digest=digest,
            layers=layers,
            experiments=experiments,
            generated_at=_utc_now_iso(),
            dependency_edges=edges,
        )
