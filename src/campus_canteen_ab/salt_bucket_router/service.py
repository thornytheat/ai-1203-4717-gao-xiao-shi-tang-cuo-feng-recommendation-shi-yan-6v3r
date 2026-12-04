from __future__ import annotations

import hashlib
from collections import defaultdict
from typing import Any

from campus_canteen_ab.canteen_exp_catalog.contracts import (
    CanteenExperiment,
    CatalogSnapshot,
    ExperimentStatus,
)

from .contracts import (
    BucketAssignment,
    DiningRequest,
    InvalidRequestError,
    OrthogonalityReport,
    RoutedBatchResult,
    WatermarkStatus,
)


def compute_salted_bucket(student_id: str, layer_salt: str, total_buckets: int) -> int:
    if total_buckets <= 0:
        raise InvalidRequestError(f"total_buckets must be positive, got {total_buckets}")
    clean_student = str(student_id).strip()
    clean_salt = str(layer_salt).strip()
    if not clean_student or not clean_salt:
        raise InvalidRequestError("student_id and layer_salt must be non-empty")
    digest = hashlib.blake2b(
        f"{clean_salt}::{clean_student}".encode("utf-8"),
        digest_size=8,
    ).digest()
    unsigned_val = int.from_bytes(digest, byteorder="big", signed=False)
    return unsigned_val % total_buckets


class SaltBucketRouter:
    def __init__(
        self,
        snapshot: CatalogSnapshot,
        allowed_lateness_sec: int = 600,
    ) -> None:
        if allowed_lateness_sec < 0:
            raise InvalidRequestError("allowed_lateness_sec cannot be negative")
        self.snapshot = snapshot
        self.allowed_lateness_sec = int(allowed_lateness_sec)
        self._watermarks: dict[str, int] = {}
        self._on_time_counts: dict[str, int] = defaultdict(int)
        self._late_accepted_counts: dict[str, int] = defaultdict(int)
        self._late_dropped_counts: dict[str, int] = defaultdict(int)

    def refresh_snapshot(self, snapshot: CatalogSnapshot) -> None:
        self.snapshot = snapshot

    def get_watermark_status(self, canteen_id: str) -> WatermarkStatus:
        return WatermarkStatus(
            canteen_id=canteen_id,
            watermark_ts=self._watermarks.get(canteen_id, 0),
            allowed_lateness_sec=self.allowed_lateness_sec,
            on_time_count=self._on_time_counts.get(canteen_id, 0),
            late_accepted_count=self._late_accepted_counts.get(canteen_id, 0),
            late_dropped_count=self._late_dropped_counts.get(canteen_id, 0),
        )

    def _validate_request(self, request: DiningRequest) -> None:
        if not request.request_id.strip():
            raise InvalidRequestError("request_id must be non-empty")
        if not request.student_id.strip():
            raise InvalidRequestError("student_id must be non-empty")
        if not request.canteen_id.strip():
            raise InvalidRequestError("canteen_id must be non-empty")
        if not request.meal_period.strip():
            raise InvalidRequestError("meal_period must be non-empty")
        if request.event_ts <= 0:
            raise InvalidRequestError(f"event_ts must be positive unix timestamp, got {request.event_ts}")

    def _evaluate_watermark(self, canteen_id: str, event_ts: int) -> tuple[bool, int, int, str]:
        current_wm = self._watermarks.get(canteen_id)
        if current_wm is None or event_ts >= current_wm:
            self._watermarks[canteen_id] = event_ts
            self._on_time_counts[canteen_id] += 1
            return False, 0, event_ts, "ON_TIME"

        lateness = current_wm - event_ts
        if lateness <= self.allowed_lateness_sec:
            self._late_accepted_counts[canteen_id] += 1
            return True, lateness, current_wm, "LATE_ACCEPTED"

        self._late_dropped_counts[canteen_id] += 1
        return True, lateness, current_wm, "LATE_DROPPED"

    def _select_layer_experiments(
        self,
        canteen_id: str,
        meal_period: str,
        stall_candidates: tuple[str, ...],
    ) -> list[CanteenExperiment]:
        candidates_by_layer: dict[str, list[CanteenExperiment]] = defaultdict(list)
        candidate_set = set(stall_candidates)
        for exp in self.snapshot.experiments.values():
            if exp.canteen_id != canteen_id:
                continue
            if meal_period not in exp.meal_periods:
                continue
            if exp.status not in {
                ExperimentStatus.ACTIVE,
                ExperimentStatus.KILLED_FALLBACK_CONTROL,
            }:
                continue
            if candidate_set and not (candidate_set & set(exp.target_stalls)):
                continue
            candidates_by_layer[exp.layer_id].append(exp)

        selected: list[CanteenExperiment] = []
        for layer_id in sorted(candidates_by_layer):
            ranked = sorted(
                candidates_by_layer[layer_id],
                key=lambda item: (item.priority, item.experiment_id),
            )
            selected.append(ranked[0])
        return selected

    def _assign_single_experiment(
        self,
        request: DiningRequest,
        experiment: CanteenExperiment,
        is_late: bool,
        lateness_sec: int,
        watermark_ts: int,
        routing_status: str,
    ) -> BucketAssignment:
        layer = self.snapshot.layers[experiment.layer_id]
        bucket_id = compute_salted_bucket(request.student_id, layer.salt, layer.total_buckets)

        if experiment.status == ExperimentStatus.KILLED_FALLBACK_CONTROL:
            return BucketAssignment(
                request_id=request.request_id,
                student_id=request.student_id,
                canteen_id=request.canteen_id,
                meal_period=request.meal_period,
                layer_id=experiment.layer_id,
                experiment_id=experiment.experiment_id,
                experiment_version=experiment.version,
                bucket_id=bucket_id,
                assigned_arm=experiment.control_arm,
                is_fallback=True,
                is_late=is_late,
                lateness_sec=lateness_sec,
                watermark_ts=watermark_ts,
                routing_status=routing_status,
                reason_code="KILL_SWITCH_CONTROL_FALLBACK",
            )

        # Meal-scoped guardrail disposition (TRAP-55): a coordinated rollback for
        # one meal period forces the control arm ONLY for that meal. The canonical
        # bucket slices are untouched, so e.g. a shared lunch+dinner experiment's
        # dinner split keeps its original weights.
        meal_override = experiment.meal_overrides.get(request.meal_period)
        if meal_override is not None and meal_override.control_only:
            return BucketAssignment(
                request_id=request.request_id,
                student_id=request.student_id,
                canteen_id=request.canteen_id,
                meal_period=request.meal_period,
                layer_id=experiment.layer_id,
                experiment_id=experiment.experiment_id,
                experiment_version=experiment.version,
                bucket_id=bucket_id,
                assigned_arm=experiment.control_arm,
                is_fallback=True,
                is_late=is_late,
                lateness_sec=lateness_sec,
                watermark_ts=watermark_ts,
                routing_status=routing_status,
                reason_code="GUARDRAIL_MEAL_COORDINATED_ROLLBACK",
                guardrail_action="COORDINATED_ROLLBACK",
                guardrail_blocked_stalls=(),
            )

        matched_arm = experiment.control_arm
        is_fallback = True
        reason_code = "SLICE_UNMATCHED_FALLBACK"
        for bucket_slice in experiment.bucket_slices:
            if bucket_slice.contains(bucket_id):
                matched_arm = bucket_slice.arm_name
                is_fallback = False
                reason_code = "LATE_WINDOW_BUCKET_MATCH" if is_late else "BUCKET_MATCH"
                break

        # Local push-stop (TRAP-55): the stopped stalls are suppressed from this
        # request's candidate context and the assignment carries the enforcement
        # marker. Arm bucketing itself is unchanged (the experiment keeps running
        # for the rest of the same meal segment).
        guardrail_action = ""
        blocked_in_request: tuple[str, ...] = ()
        if meal_override is not None and meal_override.blocked_stalls:
            blocked_set = set(meal_override.blocked_stalls)
            blocked_in_request = tuple(
                stall_id for stall_id in request.stall_candidates if stall_id in blocked_set
            )
            if blocked_in_request:
                guardrail_action = "LOCAL_PUSH_STOP"
                reason_code = "GUARDRAIL_LOCAL_PUSH_STOP_ENFORCED"

        return BucketAssignment(
            request_id=request.request_id,
            student_id=request.student_id,
            canteen_id=request.canteen_id,
            meal_period=request.meal_period,
            layer_id=experiment.layer_id,
            experiment_id=experiment.experiment_id,
            experiment_version=experiment.version,
            bucket_id=bucket_id,
            assigned_arm=matched_arm,
            is_fallback=is_fallback,
            is_late=is_late,
            lateness_sec=lateness_sec,
            watermark_ts=watermark_ts,
            routing_status=routing_status,
            reason_code=reason_code,
            guardrail_action=guardrail_action,
            guardrail_blocked_stalls=blocked_in_request,
        )

    def route_request(
        self,
        request: DiningRequest,
    ) -> tuple[list[BucketAssignment], dict[str, Any] | None]:
        self._validate_request(request)
        is_late, lateness_sec, watermark_ts, routing_status = self._evaluate_watermark(
            request.canteen_id, request.event_ts
        )
        if routing_status == "LATE_DROPPED":
            dropped = {
                "request_id": request.request_id,
                "student_id": request.student_id,
                "canteen_id": request.canteen_id,
                "event_ts": request.event_ts,
                "watermark_ts": watermark_ts,
                "lateness_sec": lateness_sec,
                "allowed_lateness_sec": self.allowed_lateness_sec,
                "routing_status": "LATE_DROPPED",
                "reason_code": "EXCEEDED_ALLOWED_LATENESS_WINDOW",
            }
            return [], dropped

        matched_experiments = self._select_layer_experiments(
            request.canteen_id, request.meal_period, request.stall_candidates
        )
        assignments = [
            self._assign_single_experiment(
                request=request,
                experiment=exp,
                is_late=is_late,
                lateness_sec=lateness_sec,
                watermark_ts=watermark_ts,
                routing_status=routing_status,
            )
            for exp in matched_experiments
        ]
        return assignments, None

    def evaluate_layer_orthogonality(
        self,
        assignments: list[BucketAssignment],
    ) -> tuple[OrthogonalityReport, ...]:
        per_request: dict[str, dict[str, str]] = defaultdict(dict)
        for item in assignments:
            per_request[item.request_id][item.layer_id] = item.assigned_arm

        observed_layers = sorted({item.layer_id for item in assignments})
        reports: list[OrthogonalityReport] = []
        for first_idx in range(len(observed_layers)):
            for second_idx in range(first_idx + 1, len(observed_layers)):
                layer_a = observed_layers[first_idx]
                layer_b = observed_layers[second_idx]
                joint_counts: dict[tuple[str, str], int] = defaultdict(int)
                marginal_a: dict[str, int] = defaultdict(int)
                marginal_b: dict[str, int] = defaultdict(int)
                sample_size = 0
                for layer_map in per_request.values():
                    if layer_a in layer_map and layer_b in layer_map:
                        arm_a = layer_map[layer_a]
                        arm_b = layer_map[layer_b]
                        joint_counts[(arm_a, arm_b)] += 1
                        marginal_a[arm_a] += 1
                        marginal_b[arm_b] += 1
                        sample_size += 1

                if sample_size == 0 or len(marginal_a) < 2 or len(marginal_b) < 2:
                    continue

                chi2_val = 0.0
                max_dev = 0.0
                for arm_a, count_a in marginal_a.items():
                    for arm_b, count_b in marginal_b.items():
                        expected = (count_a * count_b) / float(sample_size)
                        if expected <= 0.0:
                            continue
                        observed = joint_counts.get((arm_a, arm_b), 0)
                        chi2_val += ((observed - expected) ** 2) / expected
                        rel_dev = abs(observed - expected) / float(sample_size)
                        if rel_dev > max_dev:
                            max_dev = rel_dev

                df = (len(marginal_a) - 1) * (len(marginal_b) - 1)
                threshold = max(12.0, df * 3.5)
                reports.append(
                    OrthogonalityReport(
                        layer_a=layer_a,
                        layer_b=layer_b,
                        sample_size=sample_size,
                        chi2_independence=chi2_val,
                        max_cell_deviation=max_dev,
                        is_orthogonal=chi2_val <= threshold,
                    )
                )
        return tuple(reports)

    def route_batch(self, requests: list[DiningRequest]) -> RoutedBatchResult:
        all_assignments: list[BucketAssignment] = []
        dropped_requests: list[dict[str, Any]] = []
        layer_arm_counts: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))

        for req in requests:
            req_assignments, dropped = self.route_request(req)
            if dropped is not None:
                dropped_requests.append(dropped)
                continue
            for item in req_assignments:
                all_assignments.append(item)
                layer_arm_counts[item.layer_id][item.assigned_arm] += 1

        watermark_states = {
            canteen_id: self.get_watermark_status(canteen_id)
            for canteen_id in sorted(self._watermarks)
        }
        orthogonality = self.evaluate_layer_orthogonality(all_assignments)
        normalized_counts = {
            layer_id: dict(sorted(arms.items()))
            for layer_id, arms in sorted(layer_arm_counts.items())
        }
        return RoutedBatchResult(
            assignments=tuple(all_assignments),
            dropped_requests=tuple(dropped_requests),
            watermark_states=watermark_states,
            orthogonality_checks=orthogonality,
            layer_arm_counts=normalized_counts,
        )
