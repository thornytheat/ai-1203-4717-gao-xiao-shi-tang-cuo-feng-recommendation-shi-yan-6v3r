from __future__ import annotations

import math
from typing import Any, Sequence


def stable_logsumexp(logits: Sequence[float]) -> float:
    if not logits:
        raise ValueError("logits cannot be empty")
    values = [float(item) for item in logits]
    if any(not math.isfinite(item) for item in values):
        raise ValueError("logits must be finite floats")
    max_val = max(values)
    shifted_sum = sum(math.exp(item - max_val) for item in values)
    return max_val + math.log(shifted_sum)


def stable_softmax(logits: Sequence[float]) -> tuple[float, ...]:
    if not logits:
        raise ValueError("logits cannot be empty")
    values = [float(item) for item in logits]
    if any(not math.isfinite(item) for item in values):
        raise ValueError("logits must be finite floats")
    lse = stable_logsumexp(values)
    raw_probs = [math.exp(item - lse) for item in values]
    total_prob = sum(raw_probs)
    if total_prob <= 0.0 or not math.isfinite(total_prob):
        uniform = 1.0 / float(len(values))
        return tuple(uniform for _ in values)
    return tuple(prob / total_prob for prob in raw_probs)


def _gamma_series_lower(shape_a: float, value_x: float) -> float:
    max_iter = 300
    eps = 1e-13
    log_gamma_a = math.lgamma(shape_a)
    ap_val = shape_a
    term = 1.0 / shape_a
    total = term
    for _step in range(1, max_iter + 1):
        ap_val += 1.0
        term *= value_x / ap_val
        total += term
        if abs(term) < abs(total) * eps:
            break
    log_prefix = -value_x + shape_a * math.log(value_x) - log_gamma_a
    return total * math.exp(log_prefix)


def _gamma_cf_upper(shape_a: float, value_x: float) -> float:
    max_iter = 300
    eps = 1e-13
    fp_min = 1e-300
    log_gamma_a = math.lgamma(shape_a)
    b_term = value_x + 1.0 - shape_a
    c_term = 1.0 / fp_min
    d_term = 1.0 / max(b_term, fp_min)
    h_val = d_term
    for step in range(1, max_iter + 1):
        an_term = -step * (step - shape_a)
        b_term += 2.0
        d_term = an_term * d_term + b_term
        if abs(d_term) < fp_min:
            d_term = fp_min
        c_term = b_term + an_term / c_term
        if abs(c_term) < fp_min:
            c_term = fp_min
        d_term = 1.0 / d_term
        delta = d_term * c_term
        h_val *= delta
        if abs(delta - 1.0) < eps:
            break
    log_prefix = -value_x + shape_a * math.log(value_x) - log_gamma_a
    return math.exp(log_prefix) * h_val


def chi_square_p_value(chi2_stat: float, degrees_of_freedom: int) -> float:
    if degrees_of_freedom <= 0:
        return 1.0
    if chi2_stat <= 0.0:
        return 1.0
    shape_a = degrees_of_freedom / 2.0
    value_x = chi2_stat / 2.0
    if value_x < shape_a + 1.0:
        lower = _gamma_series_lower(shape_a, value_x)
        return max(0.0, min(1.0, 1.0 - lower))
    upper = _gamma_cf_upper(shape_a, value_x)
    return max(0.0, min(1.0, upper))


def wilson_interval(successes: int, total: int, z_score: float = 1.96) -> tuple[float, float]:
    if total <= 0:
        return 0.0, 0.0
    prop = max(0.0, min(1.0, successes / float(total)))
    z_sq = z_score * z_score
    denom = 1.0 + z_sq / float(total)
    center = (prop + z_sq / (2.0 * total)) / denom
    radius = (
        z_score
        * math.sqrt((prop * (1.0 - prop) + z_sq / (4.0 * total)) / float(total))
        / denom
    )
    return max(0.0, center - radius), min(1.0, center + radius)


def compute_safe_binary_metrics(
    labels: Sequence[int],
    scores: Sequence[float],
    threshold: float = 0.5,
) -> dict[str, Any]:
    if len(labels) != len(scores):
        raise ValueError("labels and scores must have identical length")
    sample_count = len(labels)
    if sample_count == 0:
        return {
            "status_code": "EMPTY_DATASET",
            "sample_count": 0,
            "positive_count": 0,
            "negative_count": 0,
            "empty_positive_buckets": 1,
            "precision": None,
            "recall": None,
            "f1_positive": None,
            "macro_f1": None,
            "micro_f1": None,
            "pr_auc": None,
            "accuracy": None,
        }

    clean_labels = [1 if int(item) > 0 else 0 for item in labels]
    clean_scores = [float(item) for item in scores]
    positive_count = sum(clean_labels)
    negative_count = sample_count - positive_count

    true_pos = 0
    false_pos = 0
    true_neg = 0
    false_neg = 0
    for label_val, score_val in zip(clean_labels, clean_scores):
        pred_pos = score_val >= threshold
        if label_val == 1 and pred_pos:
            true_pos += 1
        elif label_val == 0 and pred_pos:
            false_pos += 1
        elif label_val == 0 and not pred_pos:
            true_neg += 1
        else:
            false_neg += 1

    accuracy = (true_pos + true_neg) / float(sample_count)
    neg_prec = true_neg / float(true_neg + false_neg) if (true_neg + false_neg) > 0 else 0.0
    neg_rec = true_neg / float(true_neg + false_pos) if (true_neg + false_pos) > 0 else 0.0
    f1_negative = (
        (2.0 * neg_prec * neg_rec) / (neg_prec + neg_rec)
        if (neg_prec + neg_rec) > 0.0
        else 0.0
    )

    if positive_count == 0:
        return {
            "status_code": "EMPTY_POSITIVES",
            "sample_count": sample_count,
            "positive_count": 0,
            "negative_count": negative_count,
            "empty_positive_buckets": 1,
            "precision": None,
            "recall": None,
            "f1_positive": None,
            "macro_f1": f1_negative,
            "micro_f1": accuracy,
            "pr_auc": None,
            "accuracy": accuracy,
        }

    precision = true_pos / float(true_pos + false_pos) if (true_pos + false_pos) > 0 else 0.0
    recall = true_pos / float(positive_count)
    f1_positive = (
        (2.0 * precision * recall) / (precision + recall)
        if (precision + recall) > 0.0
        else 0.0
    )

    paired = sorted(zip(clean_scores, clean_labels), key=lambda pair: -pair[0])
    cum_tp = 0
    cum_fp = 0
    prev_recall = 0.0
    pr_auc = 0.0
    for _score_val, label_val in paired:
        if label_val == 1:
            cum_tp += 1
        else:
            cum_fp += 1
        curr_recall = cum_tp / float(positive_count)
        curr_precision = cum_tp / float(cum_tp + cum_fp)
        if curr_recall > prev_recall:
            pr_auc += (curr_recall - prev_recall) * curr_precision
            prev_recall = curr_recall

    status_code = "EMPTY_NEGATIVES" if negative_count == 0 else "OK"
    macro_f1 = f1_positive if negative_count == 0 else 0.5 * (f1_positive + f1_negative)
    return {
        "status_code": status_code,
        "sample_count": sample_count,
        "positive_count": positive_count,
        "negative_count": negative_count,
        "empty_positive_buckets": 0,
        "precision": precision,
        "recall": recall,
        "f1_positive": f1_positive,
        "macro_f1": macro_f1,
        "micro_f1": accuracy,
        "pr_auc": pr_auc,
        "accuracy": accuracy,
    }
