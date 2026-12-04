from __future__ import annotations

import hashlib
import math
from collections import defaultdict
from typing import Sequence

from campus_canteen_ab.canteen_exp_catalog.contracts import CanteenExperiment

from .contracts import (
    ArmSlaSummary,
    DebiasedRankItem,
    GuardrailThresholds,
    QueueSlaError,
    QueueTelemetryEvent,
    SlaGuardrailResult,
    StallBaselineStats,
    StallCandidateScore,
)


def _percentile(values: Sequence[float], quantile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(float(item) for item in values)
    if len(ordered) == 1:
        return ordered[0]
    position = max(0.0, min(1.0, quantile)) * (len(ordered) - 1)
    lower_idx = int(math.floor(position))
    upper_idx = int(math.ceil(position))
    if lower_idx == upper_idx:
        return ordered[lower_idx]
    fraction = position - lower_idx
    return ordered[lower_idx] + fraction * (ordered[upper_idx] - ordered[lower_idx])


def _mean_and_std(values: Sequence[float]) -> tuple[float, float]:
    if not values:
        return 0.0, 0.0
    count = len(values)
    avg = sum(values) / float(count)
    if count < 2:
        return avg, 0.0
    variance = sum((val - avg) ** 2 for val in values) / float(count - 1)
    return avg, math.sqrt(max(0.0, variance))


def _deterministic_fold(event_id: str, num_folds: int) -> int:
    digest = hashlib.blake2b(event_id.encode("utf-8"), digest_size=4).digest()
    return int.from_bytes(digest, "big") % num_folds


def fit_historical_baselines(
    events: Sequence[QueueTelemetryEvent],
    cutoff_ts: int,
    n_folds: int = 5,
) -> tuple[dict[str, StallBaselineStats], int, int]:
    if cutoff_ts <= 0:
        raise QueueSlaError(f"cutoff_ts must be positive unix timestamp, got {cutoff_ts}")
    if n_folds < 2:
        raise QueueSlaError(f"n_folds must be >= 2 for out-of-fold fitting, got {n_folds}")

    historical_events: list[QueueTelemetryEvent] = []
    future_excluded = 0
    for event in events:
        if event.event_ts < cutoff_ts:
            historical_events.append(event)
        else:
            future_excluded += 1

    global_waits = [event.wait_seconds for event in historical_events]
    global_mean = sum(global_waits) / float(len(global_waits)) if global_waits else 0.0

    by_stall: dict[str, list[QueueTelemetryEvent]] = defaultdict(list)
    for event in historical_events:
        by_stall[event.stall_id].append(event)

    baselines: dict[str, StallBaselineStats] = {}
    for stall_id, stall_events in sorted(by_stall.items()):
        waits = [item.wait_seconds for item in stall_events]
        avg_wait, std_wait = _mean_and_std(waits)
        p90_wait = _percentile(waits, 0.90)
        cancel_rate = sum(1 for item in stall_events if item.cancelled) / float(len(stall_events))

        fold_groups: dict[int, list[QueueTelemetryEvent]] = defaultdict(list)
        for item in stall_events:
            fold_idx = _deterministic_fold(item.event_id, n_folds)
            fold_groups[fold_idx].append(item)

        oof_means: dict[str, float] = {}
        for fold_idx, fold_items in fold_groups.items():
            other_waits = [
                other.wait_seconds
                for other_fold, other_list in fold_groups.items()
                if other_fold != fold_idx
                for other in other_list
            ]
            oof_estimate = (
                sum(other_waits) / float(len(other_waits)) if other_waits else global_mean
            )
            for item in fold_items:
                oof_means[item.event_id] = oof_estimate

        baselines[stall_id] = StallBaselineStats(
            stall_id=stall_id,
            sample_count=len(stall_events),
            mean_wait_sec=avg_wait,
            std_wait_sec=std_wait,
            p90_wait_sec=p90_wait,
            cancel_rate=cancel_rate,
            oof_mean_waits=oof_means,
        )
    return baselines, len(historical_events), future_excluded


def _zscore_channel(values: Sequence[float]) -> list[float]:
    if not values:
        return []
    avg = sum(values) / float(len(values))
    variance = sum((item - avg) ** 2 for item in values) / float(len(values))
    std = math.sqrt(variance)
    if std <= 1e-12:
        return [0.0 for _ in values]
    return [(item - avg) / std for item in values]


def _rank_positions_descending(values: Sequence[float]) -> list[int]:
    indexed = sorted(enumerate(values), key=lambda pair: (-pair[1], pair[0]))
    ranks = [0] * len(values)
    for rank_pos, (orig_idx, _val) in enumerate(indexed, start=1):
        ranks[orig_idx] = rank_pos
    return ranks


def fuse_and_debias_candidates(
    candidates: Sequence[StallCandidateScore],
    channel_weights: dict[str, float] | None = None,
    position_propensities: dict[int, float] | None = None,
    rrf_k: int = 60,
    ips_weight_clip: float = 6.0,
    method: str = "zscore",
) -> tuple[DebiasedRankItem, ...]:
    if not candidates:
        return tuple()
    if method not in {"zscore", "rrf"}:
        raise QueueSlaError(f"Unsupported calibration method: {method}")

    weights = dict(
        channel_weights
        or {
            "queue_penalty": 0.45,
            "dish_affinity": 0.35,
            "kitchen_throughput": 0.20,
        }
    )
    total_weight = sum(max(0.0, float(val)) for val in weights.values())
    if total_weight <= 0.0:
        raise QueueSlaError("channel_weights sum must be positive")
    w_queue = max(0.0, float(weights.get("queue_penalty", 0.45))) / total_weight
    w_dish = max(0.0, float(weights.get("dish_affinity", 0.35))) / total_weight
    w_kitchen = max(0.0, float(weights.get("kitchen_throughput", 0.20))) / total_weight

    prop_map = dict(
        position_propensities
        or {1: 1.0, 2: 0.72, 3: 0.54, 4: 0.40, 5: 0.30, 6: 0.22}
    )

    queue_oriented = [-float(item.queue_penalty_raw) for item in candidates]
    dish_oriented = [float(item.dish_affinity_raw) for item in candidates]
    kitchen_oriented = [float(item.kitchen_throughput_raw) for item in candidates]

    z_queue = _zscore_channel(queue_oriented)
    z_dish = _zscore_channel(dish_oriented)
    z_kitchen = _zscore_channel(kitchen_oriented)

    r_queue = _rank_positions_descending(queue_oriented)
    r_dish = _rank_positions_descending(dish_oriented)
    r_kitchen = _rank_positions_descending(kitchen_oriented)

    scored_rows: list[tuple[float, str, DebiasedRankItem]] = []
    for idx, candidate in enumerate(candidates):
        calibrated = w_queue * z_queue[idx] + w_dish * z_dish[idx] + w_kitchen * z_kitchen[idx]
        rrf_score = (
            w_queue / float(rrf_k + r_queue[idx])
            + w_dish / float(rrf_k + r_dish[idx])
            + w_kitchen / float(rrf_k + r_kitchen[idx])
        )
        pos_key = max(1, int(candidate.display_position))
        raw_propensity = prop_map.get(pos_key)
        if raw_propensity is None:
            raw_propensity = max(0.12, 1.0 / float(pos_key))
        safe_propensity = max(0.05, min(1.0, float(raw_propensity)))
        ips_weight = min(float(ips_weight_clip), 1.0 / safe_propensity)

        base_score = calibrated if method == "zscore" else rrf_score * 100.0
        ips_click_signal = max(0.0, float(candidate.observed_click_rate)) * ips_weight
        final_score = base_score + 0.35 * math.log1p(ips_click_signal)

        draft_item = DebiasedRankItem(
            stall_id=candidate.stall_id,
            calibrated_score=calibrated,
            rrf_score=rrf_score,
            ips_weight=ips_weight,
            final_debiased_score=final_score,
            rank=0,
            channel_zscores={
                "queue_penalty": z_queue[idx],
                "dish_affinity": z_dish[idx],
                "kitchen_throughput": z_kitchen[idx],
            },
        )
        scored_rows.append((final_score, candidate.stall_id, draft_item))

    scored_rows.sort(key=lambda row: (-row[0], row[1]))
    ranked_items: list[DebiasedRankItem] = []
    for rank_idx, (_score, _stall, item) in enumerate(scored_rows, start=1):
        ranked_items.append(
            DebiasedRankItem(
                stall_id=item.stall_id,
                calibrated_score=item.calibrated_score,
                rrf_score=item.rrf_score,
                ips_weight=item.ips_weight,
                final_debiased_score=item.final_debiased_score,
                rank=rank_idx,
                channel_zscores=item.channel_zscores,
            )
        )
    return tuple(ranked_items)


class QueueSlaMonitor:
    def __init__(self, thresholds: GuardrailThresholds | None = None) -> None:
        self.thresholds = thresholds or GuardrailThresholds()

    def evaluate_experiment_sla(
        self,
        experiment: CanteenExperiment,
        events: Sequence[QueueTelemetryEvent],
        cutoff_ts: int,
    ) -> SlaGuardrailResult:
        exp_events = [
            item for item in events if item.experiment_id == experiment.experiment_id
        ]
        baselines, hist_count, future_excluded = fit_historical_baselines(
            exp_events,
            cutoff_ts=cutoff_ts,
            n_folds=self.thresholds.oof_folds,
        )

        eval_events = [item for item in exp_events if item.event_ts >= cutoff_ts]
        by_arm: dict[str, list[QueueTelemetryEvent]] = defaultdict(list)
        for item in eval_events:
            by_arm[item.arm_name].append(item)

        control_events = by_arm.get(experiment.control_arm, [])
        control_waits = [item.wait_seconds for item in control_events]
        control_avg, control_std = _mean_and_std(control_waits)
        control_cancel = (
            sum(1 for item in control_events if item.cancelled) / float(len(control_events))
            if control_events
            else 0.0
        )

        arm_names = sorted({item.arm_name for item in experiment.bucket_slices} | set(by_arm.keys()))
        summaries: list[ArmSlaSummary] = []
        breached_arms: list[str] = []
        warning_arms: list[str] = []
        breach_reasons: list[str] = []

        for arm_name in arm_names:
            arm_events = by_arm.get(arm_name, [])
            event_count = len(arm_events)
            if event_count == 0:
                summaries.append(
                    ArmSlaSummary(
                        arm_name=arm_name,
                        event_count=0,
                        avg_wait_sec=0.0,
                        p90_wait_sec=0.0,
                        cancel_rate=0.0,
                        wait_delta_vs_control_sec=0.0,
                        cancel_rate_delta_vs_control=0.0,
                        baseline_residual_sec=0.0,
                        welch_t_wait=0.0,
                        status="INSUFFICIENT_DATA",
                        reasons=("no_events_in_evaluation_window",),
                    )
                )
                continue

            waits = [item.wait_seconds for item in arm_events]
            avg_wait, std_wait = _mean_and_std(waits)
            p90_wait = _percentile(waits, 0.90)
            cancel_rate = sum(1 for item in arm_events if item.cancelled) / float(event_count)

            residuals = [
                item.wait_seconds - baselines[item.stall_id].mean_wait_sec
                for item in arm_events
                if item.stall_id in baselines
            ]
            avg_residual = sum(residuals) / float(len(residuals)) if residuals else 0.0

            wait_delta = avg_wait - control_avg if control_events else 0.0
            cancel_delta = cancel_rate - control_cancel if control_events else 0.0

            welch_t = 0.0
            if control_events and event_count >= 2 and len(control_events) >= 2:
                se_sq = (std_wait ** 2) / float(event_count) + (control_std ** 2) / float(len(control_events))
                if se_sq > 1e-12:
                    welch_t = wait_delta / math.sqrt(se_sq)

            arm_reasons: list[str] = []
            arm_status = "HEALTHY"

            if event_count < self.thresholds.min_events_per_arm:
                arm_status = "INSUFFICIENT_DATA"
                arm_reasons.append(f"events_below_min:{event_count}<{self.thresholds.min_events_per_arm}")
            elif arm_name != experiment.control_arm:
                is_breached = False
                is_warning = False
                if wait_delta >= self.thresholds.max_avg_wait_delta_sec:
                    is_breached = True
                    arm_reasons.append(
                        f"wait_delta_exceeded:{wait_delta:.1f}s>={self.thresholds.max_avg_wait_delta_sec:.1f}s"
                    )
                elif wait_delta >= self.thresholds.warning_avg_wait_delta_sec:
                    is_warning = True
                    arm_reasons.append(
                        f"wait_delta_warning:{wait_delta:.1f}s>={self.thresholds.warning_avg_wait_delta_sec:.1f}s"
                    )

                if p90_wait >= self.thresholds.max_p90_wait_sec:
                    is_breached = True
                    arm_reasons.append(
                        f"p90_wait_exceeded:{p90_wait:.1f}s>={self.thresholds.max_p90_wait_sec:.1f}s"
                    )

                if cancel_delta >= self.thresholds.max_cancel_rate_delta:
                    is_breached = True
                    arm_reasons.append(
                        f"cancel_rate_delta_exceeded:{cancel_delta:.4f}>={self.thresholds.max_cancel_rate_delta:.4f}"
                    )
                elif cancel_delta >= self.thresholds.warning_cancel_rate_delta:
                    is_warning = True
                    arm_reasons.append(
                        f"cancel_rate_delta_warning:{cancel_delta:.4f}>={self.thresholds.warning_cancel_rate_delta:.4f}"
                    )

                if cancel_rate >= self.thresholds.max_absolute_cancel_rate:
                    is_breached = True
                    arm_reasons.append(
                        f"absolute_cancel_rate_exceeded:{cancel_rate:.4f}>={self.thresholds.max_absolute_cancel_rate:.4f}"
                    )

                if is_breached:
                    arm_status = "BREACHED"
                    breached_arms.append(arm_name)
                    for reason in arm_reasons:
                        breach_reasons.append(f"{arm_name}:{reason}")
                elif is_warning:
                    arm_status = "WARNING"
                    warning_arms.append(arm_name)

            summaries.append(
                ArmSlaSummary(
                    arm_name=arm_name,
                    event_count=event_count,
                    avg_wait_sec=avg_wait,
                    p90_wait_sec=p90_wait,
                    cancel_rate=cancel_rate,
                    wait_delta_vs_control_sec=wait_delta,
                    cancel_rate_delta_vs_control=cancel_delta,
                    baseline_residual_sec=avg_residual,
                    welch_t_wait=welch_t,
                    status=arm_status,
                    reasons=tuple(arm_reasons),
                )
            )

        if breached_arms:
            overall_status = "BREACHED"
        elif warning_arms:
            overall_status = "WARNING"
        elif not eval_events or not control_events:
            overall_status = "INSUFFICIENT_DATA"
        else:
            overall_status = "HEALTHY"

        return SlaGuardrailResult(
            experiment_id=experiment.experiment_id,
            experiment_version=experiment.version,
            cutoff_ts=cutoff_ts,
            control_arm=experiment.control_arm,
            overall_status=overall_status,
            breached_arms=tuple(breached_arms),
            warning_arms=tuple(warning_arms),
            breach_reasons=tuple(breach_reasons),
            arm_summaries=tuple(summaries),
            historical_sample_count=hist_count,
            evaluation_sample_count=len(eval_events),
            future_events_excluded_from_baseline=future_excluded,
            stall_baselines=baselines,
        )
