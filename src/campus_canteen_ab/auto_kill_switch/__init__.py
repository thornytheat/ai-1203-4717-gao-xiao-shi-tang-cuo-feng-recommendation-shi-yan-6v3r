from .contracts import (
    KillSwitchDecision,
    KillSwitchError,
    KillSwitchEventRecord,
    KillSwitchPolicy,
)
from .service import AutoKillSwitchService

# Meal-scoped stall guardrail disposition (TRAP-55/56/57) is the finer-grained
# successor to the experiment-wide kill switch; re-exported here so callers can
# reach the adjudication / batch API from the kill-switch module surface.
from campus_canteen_ab.guardrail_disposition import (  # noqa: E402
    ACTION_COORDINATED_ROLLBACK,
    ACTION_LOCAL_PUSH_STOP,
    ACTION_NO_ACTION,
    BatchVersionConflictError,
    DispositionBatchReceipt,
    DispositionBatchRequest,
    DispositionItem,
    GuardrailAction,
    GuardrailDispositionService,
    GuardrailDispositionPolicy,
    StallGuardrailEvaluator,
    StallGuardrailReport,
    StallQueueEvidence,
)

__all__ = [
    "AutoKillSwitchService",
    "KillSwitchDecision",
    "KillSwitchError",
    "KillSwitchEventRecord",
    "KillSwitchPolicy",
    "GuardrailDispositionService",
    "StallGuardrailEvaluator",
    "StallGuardrailReport",
    "StallQueueEvidence",
    "GuardrailDispositionPolicy",
    "DispositionBatchRequest",
    "DispositionBatchReceipt",
    "DispositionItem",
    "GuardrailAction",
    "BatchVersionConflictError",
    "ACTION_LOCAL_PUSH_STOP",
    "ACTION_COORDINATED_ROLLBACK",
    "ACTION_NO_ACTION",
]
