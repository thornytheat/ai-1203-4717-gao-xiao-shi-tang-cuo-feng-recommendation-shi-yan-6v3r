"""餐段 x 档口级错峰护栏处置契约（TRAP-55/56/57）。

本包把原先“整场实验、按臂平均”的排队护栏判断下沉到
``(experiment_id, meal_period, stall_id)`` 证据粒度，并提供：

- 仅按“仍可核实”的排队证据裁定 ``LOCAL_PUSH_STOP``（局部停推）还是
  ``COORDINATED_ROLLBACK``（联动回切）；
- 以幂等键（``idempotency_key``）保证同一处置重试只生效一次；
- 以批次内每个受影响实验的 ``expected_version`` 做整批乐观锁校验，
  任一实验被并发调权改版本则整批拒收；
- 所有处置以“餐段作用域覆盖（meal override）”落库，午餐处置只影响
  午餐分流，不改动共享实验晚餐的基线桶切片。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field, replace
from enum import Enum
from typing import Any, Mapping, Sequence


class GuardrailDispositionError(Exception):
    """Base class for meal-scoped guardrail disposition failures."""


class GuardrailEvidenceError(GuardrailDispositionError):
    """Raised when stall queue evidence cannot be evaluated."""


# ---- 处置动作码（canonical）与输入别名 -------------------------------------

ACTION_NO_ACTION = "NO_ACTION"
ACTION_LOCAL_PUSH_STOP = "LOCAL_PUSH_STOP"
ACTION_COORDINATED_ROLLBACK = "COORDINATED_ROLLBACK"


class GuardrailAction(str, Enum):
    """Canonical guardrail disposition action codes (string enum, compares equal to codes)."""

    NO_ACTION = ACTION_NO_ACTION
    LOCAL_PUSH_STOP = ACTION_LOCAL_PUSH_STOP
    COORDINATED_ROLLBACK = ACTION_COORDINATED_ROLLBACK

#: 路由 reason_code / assignment.guardrail_action 使用的动作码与契约一致。
ROUTING_REASON_MEAL_ROLLBACK = "GUARDRAIL_MEAL_COORDINATED_ROLLBACK"
ROUTING_REASON_LOCAL_STOP = "GUARDRAIL_LOCAL_PUSH_STOP_ENFORCED"

ACTION_CODE_ALIASES: dict[str, str] = {
    "NO_ACTION": ACTION_NO_ACTION,
    "KEEP_RUNNING": ACTION_NO_ACTION,
    "HEALTHY": ACTION_NO_ACTION,
    "NONE": ACTION_NO_ACTION,
    "LOCAL_PUSH_STOP": ACTION_LOCAL_PUSH_STOP,
    "LOCAL_STALL_PUSH_STOP": ACTION_LOCAL_PUSH_STOP,
    "LOCAL_STALL_STOP": ACTION_LOCAL_PUSH_STOP,
    "STALL_PUSH_STOP": ACTION_LOCAL_PUSH_STOP,
    "PARTIAL_PUSH_STOP": ACTION_LOCAL_PUSH_STOP,
    "LOCAL_STOP": ACTION_LOCAL_PUSH_STOP,
    "LOCAL": ACTION_LOCAL_PUSH_STOP,
    "局部停推": ACTION_LOCAL_PUSH_STOP,
    "COORDINATED_ROLLBACK": ACTION_COORDINATED_ROLLBACK,
    "LINKED_ROLLBACK": ACTION_COORDINATED_ROLLBACK,
    "JOINT_ROLLBACK": ACTION_COORDINATED_ROLLBACK,
    "MEAL_ROLLBACK": ACTION_COORDINATED_ROLLBACK,
    "SCOPED_ROLLBACK": ACTION_COORDINATED_ROLLBACK,
    "CONTROL_FALLBACK": ACTION_COORDINATED_ROLLBACK,
    "联动回切": ACTION_COORDINATED_ROLLBACK,
}

BATCH_STATUS_APPLIED = "APPLIED"
BATCH_STATUS_REPLAYED = "REPLAYED"
BATCH_STATUS_REJECTED_STALE = "REJECTED_STALE"
BATCH_STATUS_NO_ACTION = "NO_ACTION"

ACTION_RECORD_APPLIED = "APPLIED"
ACTION_RECORD_REJECTED = "REJECTED_STALE"
ACTION_RECORD_RELEASED = "RELEASED"


def normalize_action_code(raw: str | GuardrailAction) -> str:
    if isinstance(raw, GuardrailAction):
        return raw.value
    raw_value = getattr(raw, "value", raw)
    key = str(raw_value).strip()
    if not key:
        raise GuardrailDispositionError("guardrail action must be non-empty")
    upper = key.upper().replace("-", "_").replace(" ", "_")
    canonical = ACTION_CODE_ALIASES.get(upper) or ACTION_CODE_ALIASES.get(key)
    if canonical is None:
        raise GuardrailDispositionError(
            f"Unsupported guardrail action code: {raw!r}; "
            f"expected one of {sorted({ACTION_LOCAL_PUSH_STOP, ACTION_COORDINATED_ROLLBACK, ACTION_NO_ACTION})}"
        )
    return canonical


def canonical_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def derive_idempotency_key(payload: Mapping[str, Any]) -> str:
    digest = hashlib.sha256(canonical_json(dict(payload)).encode("utf-8")).hexdigest()
    return f"gr_{digest[:24]}"


@dataclass(frozen=True)
class VersionConflict:
    experiment_id: str
    expected_version: int
    current_version: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "expected_version": self.expected_version,
            "current_version": self.current_version,
        }


class BatchVersionConflictError(GuardrailDispositionError):
    """Raised when a disposition batch is rejected because an affected experiment
    version changed (e.g. a concurrent weight update) after the decision was made.

    The whole batch is rejected: no item is applied.
    """

    def __init__(self, conflicts: Sequence[VersionConflict]) -> None:
        self.conflicts = tuple(conflicts)
        details = "; ".join(
            f"{item.experiment_id}: expected={item.expected_version} "
            f"current={item.current_version}"
            for item in self.conflicts
        )
        super().__init__(
            f"Guardrail disposition batch rejected as a whole due to version drift: {details}"
        )


@dataclass(frozen=True)
class GuardrailDispositionPolicy:
    """Tunables for stall-level evidence verification and the local-vs-linked verdict."""

    min_stall_eval_events: int = 3
    min_stall_history_events: int = 3
    evidence_max_span_sec: int = 3600
    coordinated_breach_ratio: float = 0.5
    max_local_stop_stalls: int = 2
    min_remaining_ranking_stalls: int = 2
    enable_linked_rollback: bool = True

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any] | None) -> "GuardrailDispositionPolicy":
        data = dict(payload or {})
        return cls(
            min_stall_eval_events=max(1, int(data.get("min_stall_eval_events", 3))),
            min_stall_history_events=max(1, int(data.get("min_stall_history_events", 3))),
            evidence_max_span_sec=int(data.get("evidence_max_span_sec", 3600)),
            coordinated_breach_ratio=float(data.get("coordinated_breach_ratio", 0.5)),
            max_local_stop_stalls=max(0, int(data.get("max_local_stop_stalls", 2))),
            min_remaining_ranking_stalls=max(1, int(data.get("min_remaining_ranking_stalls", 2))),
            enable_linked_rollback=bool(data.get("enable_linked_rollback", True)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "min_stall_eval_events": self.min_stall_eval_events,
            "min_stall_history_events": self.min_stall_history_events,
            "evidence_max_span_sec": self.evidence_max_span_sec,
            "coordinated_breach_ratio": self.coordinated_breach_ratio,
            "max_local_stop_stalls": self.max_local_stop_stalls,
            "min_remaining_ranking_stalls": self.min_remaining_ranking_stalls,
            "enable_linked_rollback": self.enable_linked_rollback,
        }


@dataclass(frozen=True)
class StallQueueEvidence:
    """Verifiable queue evidence for one ``(meal_period, stall_id)`` cell."""

    stall_id: str
    meal_period: str
    evaluation_sample_count: int
    historical_sample_count: int
    avg_wait_sec: float
    p90_wait_sec: float
    cancel_rate: float
    baseline_mean_wait_sec: float
    baseline_p90_wait_sec: float
    baseline_cancel_rate: float
    wait_residual_sec: float
    cancel_delta_vs_baseline: float
    breached: bool
    warning: bool
    verifiable: bool
    breach_reasons: tuple[str, ...] = field(default_factory=tuple)
    verification_reasons: tuple[str, ...] = field(default_factory=tuple)
    event_ids: tuple[str, ...] = field(default_factory=tuple)
    evidence_sha256: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "stall_id": self.stall_id,
            "meal_period": self.meal_period,
            "evaluation_sample_count": self.evaluation_sample_count,
            "historical_sample_count": self.historical_sample_count,
            "avg_wait_sec": round(self.avg_wait_sec, 4),
            "p90_wait_sec": round(self.p90_wait_sec, 4),
            "cancel_rate": round(self.cancel_rate, 6),
            "baseline_mean_wait_sec": round(self.baseline_mean_wait_sec, 4),
            "baseline_p90_wait_sec": round(self.baseline_p90_wait_sec, 4),
            "baseline_cancel_rate": round(self.baseline_cancel_rate, 6),
            "wait_residual_sec": round(self.wait_residual_sec, 4),
            "cancel_delta_vs_baseline": round(self.cancel_delta_vs_baseline, 6),
            "breached": self.breached,
            "warning": self.warning,
            "verifiable": self.verifiable,
            "breach_reasons": list(self.breach_reasons),
            "verification_reasons": list(self.verification_reasons),
            "event_ids": list(self.event_ids),
            "evidence_sha256": self.evidence_sha256,
        }


@dataclass(frozen=True)
class StallGuardrailReport:
    """Stall x meal guardrail verdict: local push-stop vs coordinated rollback."""

    experiment_id: str
    experiment_version: int
    canteen_id: str
    meal_period: str
    cutoff_ts: int
    evaluated_at: str
    recommended_action: str
    overall_status: str
    stall_evidence: tuple[StallQueueEvidence, ...]
    breached_stalls: tuple[str, ...]
    warning_stalls: tuple[str, ...]
    unverifiable_stalls: tuple[str, ...]
    healthy_stalls: tuple[str, ...]
    target_stalls: tuple[str, ...]
    remaining_verifiable_stalls: tuple[str, ...]
    decision_reasons: tuple[str, ...]
    policy: dict[str, Any]
    evidence_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "experiment_version": self.experiment_version,
            "canteen_id": self.canteen_id,
            "meal_period": self.meal_period,
            "cutoff_ts": self.cutoff_ts,
            "evaluated_at": self.evaluated_at,
            "recommended_action": self.recommended_action,
            "overall_status": self.overall_status,
            "stall_evidence": [item.to_dict() for item in self.stall_evidence],
            "breached_stalls": list(self.breached_stalls),
            "warning_stalls": list(self.warning_stalls),
            "unverifiable_stalls": list(self.unverifiable_stalls),
            "healthy_stalls": list(self.healthy_stalls),
            "target_stalls": list(self.target_stalls),
            "remaining_verifiable_stalls": list(self.remaining_verifiable_stalls),
            "decision_reasons": list(self.decision_reasons),
            "policy": dict(self.policy),
            "evidence_digest": self.evidence_digest,
        }


@dataclass(frozen=True)
class DispositionItem:
    """One experiment-scoped disposition inside a batch."""

    experiment_id: str
    meal_period: str
    action: str
    stall_ids: tuple[str, ...] = field(default_factory=tuple)
    expected_version: int = 0
    linked: bool = False
    reason: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(self, "action", normalize_action_code(self.action))
        object.__setattr__(self, "stall_ids", tuple(sorted({str(s).strip() for s in self.stall_ids if str(s).strip()})))
        object.__setattr__(self, "meal_period", str(self.meal_period).strip())
        object.__setattr__(self, "experiment_id", str(self.experiment_id).strip())
        if not self.experiment_id or not self.meal_period:
            raise GuardrailDispositionError("DispositionItem requires experiment_id and meal_period")
        if self.action == ACTION_LOCAL_PUSH_STOP and not self.stall_ids:
            raise GuardrailDispositionError(
                f"LOCAL_PUSH_STOP item for {self.experiment_id}/{self.meal_period} requires at least one stall_id"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "meal_period": self.meal_period,
            "action": self.action,
            "stall_ids": list(self.stall_ids),
            "expected_version": self.expected_version,
            "linked": self.linked,
            "reason": self.reason,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any], default_meal_period: str = "") -> "DispositionItem":
        meal_period = str(payload.get("meal_period") or default_meal_period).strip()
        return cls(
            experiment_id=str(payload["experiment_id"]),
            meal_period=meal_period,
            action=str(payload["action"]),
            stall_ids=tuple(str(item) for item in payload.get("stall_ids", [])),
            expected_version=int(payload.get("expected_version", 0) or 0),
            linked=bool(payload.get("linked", False)),
            reason=str(payload.get("reason", "")),
        )


@dataclass(frozen=True)
class DispositionBatchRequest:
    """A batch of guardrail dispositions sharing one idempotency key.

    ``expected_versions`` may be supplied top-level as ``{experiment_id: version}``
    and is merged into items that do not carry their own ``expected_version``.
    """

    idempotency_key: str
    meal_period: str
    items: tuple[DispositionItem, ...]
    actor: str = "guardrail_daemon"
    source: str = "stall_guardrail"
    note: str = ""

    def __post_init__(self) -> None:
        object.__setattr__(self, "idempotency_key", str(self.idempotency_key or "").strip())
        object.__setattr__(self, "meal_period", str(self.meal_period or "").strip())
        object.__setattr__(self, "actor", str(self.actor or "guardrail_daemon").strip())

    @property
    def expected_versions(self) -> dict[str, int]:
        return {item.experiment_id: item.expected_version for item in self.items if item.expected_version > 0}

    def to_dict(self) -> dict[str, Any]:
        return {
            "idempotency_key": self.idempotency_key,
            "meal_period": self.meal_period,
            "actor": self.actor,
            "source": self.source,
            "note": self.note,
            "items": [item.to_dict() for item in self.items],
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "DispositionBatchRequest":
        raw_items = payload.get("items")
        if not isinstance(raw_items, Sequence) or isinstance(raw_items, (str, bytes)):
            raise GuardrailDispositionError("DispositionBatchRequest requires an 'items' list")
        top_meal = str(payload.get("meal_period", "") or "").strip()
        top_versions = payload.get("expected_versions") or payload.get("expected_version_map") or {}
        if not isinstance(top_versions, Mapping):
            raise GuardrailDispositionError("expected_versions must be an object mapping experiment_id -> version")
        version_map = {str(k): int(v) for k, v in top_versions.items()}

        items: list[DispositionItem] = []
        for raw_item in raw_items:
            if not isinstance(raw_item, Mapping):
                raise GuardrailDispositionError("each disposition item must be an object")
            item = DispositionItem.from_dict(raw_item, default_meal_period=top_meal)
            expected = item.expected_version or version_map.get(item.experiment_id, 0)
            items.append(replace(item, expected_version=int(expected)))

        key = str(
            payload.get("idempotency_key")
            or payload.get("action_key")
            or payload.get("request_key")
            or payload.get("batch_key")
            or ""
        ).strip()
        if not key:
            key = derive_idempotency_key(
                {
                    "meal_period": top_meal,
                    "actor": str(payload.get("actor", "guardrail_daemon")),
                    "items": [item.to_dict() for item in items],
                }
            )
        return cls(
            idempotency_key=key,
            meal_period=top_meal or (items[0].meal_period if items else ""),
            items=tuple(items),
            actor=str(payload.get("actor", "guardrail_daemon") or "guardrail_daemon"),
            source=str(payload.get("source", "http_api") or "http_api"),
            note=str(payload.get("note", "") or ""),
        )


@dataclass(frozen=True)
class DispositionItemReceipt:
    experiment_id: str
    meal_period: str
    action: str
    stall_ids: tuple[str, ...]
    previous_version: int
    new_version: int
    linked: bool
    state_rows_written: int
    reasons: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "meal_period": self.meal_period,
            "action": self.action,
            "stall_ids": list(self.stall_ids),
            "previous_version": self.previous_version,
            "new_version": self.new_version,
            "linked": self.linked,
            "state_rows_written": self.state_rows_written,
            "reasons": list(self.reasons),
        }


@dataclass(frozen=True)
class DispositionBatchReceipt:
    idempotency_key: str
    status: str
    applied: bool
    replayed: bool
    actor: str
    meal_period: str
    items: tuple[DispositionItemReceipt, ...] = field(default_factory=tuple)
    conflicts: tuple[VersionConflict, ...] = field(default_factory=tuple)
    decision_reasons: tuple[str, ...] = field(default_factory=tuple)
    created_at: str = ""
    replay_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "idempotency_key": self.idempotency_key,
            "status": self.status,
            "applied": self.applied,
            "replayed": self.replayed,
            "actor": self.actor,
            "meal_period": self.meal_period,
            "items": [item.to_dict() for item in self.items],
            "conflicts": [item.to_dict() for item in self.conflicts],
            "decision_reasons": list(self.decision_reasons),
            "created_at": self.created_at,
            "replay_count": self.replay_count,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "DispositionBatchReceipt":
        return cls(
            idempotency_key=str(payload["idempotency_key"]),
            status=str(payload["status"]),
            applied=bool(payload.get("applied", False)),
            replayed=bool(payload.get("replayed", False)),
            actor=str(payload.get("actor", "")),
            meal_period=str(payload.get("meal_period", "")),
            items=tuple(DispositionItemReceipt(**item) for item in payload.get("items", [])),
            conflicts=tuple(VersionConflict(**item) for item in payload.get("conflicts", [])),
            decision_reasons=tuple(str(r) for r in payload.get("decision_reasons", [])),
            created_at=str(payload.get("created_at", "")),
            replay_count=int(payload.get("replay_count", 0)),
        )


@dataclass(frozen=True)
class GuardrailActionRecord:
    action_id: int
    action_key: str
    idempotency_key: str
    batch_status: str
    experiment_id: str
    meal_period: str
    action: str
    stall_ids: tuple[str, ...]
    expected_versions: dict[str, int]
    before_versions: dict[str, int]
    after_versions: dict[str, int]
    status: str
    linked: bool
    reasons: tuple[str, ...]
    evidence: dict[str, Any]
    actor: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "action_id": self.action_id,
            "action_key": self.action_key,
            "idempotency_key": self.idempotency_key,
            "batch_status": self.batch_status,
            "experiment_id": self.experiment_id,
            "meal_period": self.meal_period,
            "action": self.action,
            "stall_ids": list(self.stall_ids),
            "expected_versions": dict(self.expected_versions),
            "before_versions": dict(self.before_versions),
            "after_versions": dict(self.after_versions),
            "status": self.status,
            "linked": self.linked,
            "reasons": list(self.reasons),
            "evidence": dict(self.evidence),
            "actor": self.actor,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class GuardrailDispositionOutcome:
    report: StallGuardrailReport
    batch_request: DispositionBatchRequest
    receipt: DispositionBatchReceipt | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "report": self.report.to_dict(),
            "batch_request": self.batch_request.to_dict(),
            "receipt": self.receipt.to_dict() if self.receipt is not None else None,
        }
