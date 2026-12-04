"""Compatibility alias for :mod:`campus_canteen_ab.guardrail_disposition`.

The meal-scoped stall guardrail disposition capability lives in
``guardrail_disposition``; this module re-exports its public surface so callers
using the shorter ``guardrail_action`` naming keep working.
"""

from __future__ import annotations

from campus_canteen_ab.guardrail_disposition import *  # noqa: F401,F403
from campus_canteen_ab.guardrail_disposition import (  # noqa: F401
    ACTION_COORDINATED_ROLLBACK,
    ACTION_LOCAL_PUSH_STOP,
    ACTION_NO_ACTION,
    BatchVersionConflictError,
    DispositionBatchReceipt,
    DispositionBatchRequest,
    DispositionItem,
    GuardrailDispositionService,
    GuardrailDispositionPolicy,
    StallGuardrailEvaluator,
    StallGuardrailReport,
    StallQueueEvidence,
    filter_candidates_for_guardrail,
)
from campus_canteen_ab.guardrail_disposition import service as _service

GuardrailActionService = GuardrailDispositionService
StallLevelGuardrailEvaluator = StallGuardrailEvaluator
MealScopedGuardrailService = GuardrailDispositionService

__all__ = [
    "GuardrailActionService",
    "GuardrailDispositionService",
    "StallLevelGuardrailEvaluator",
    "MealScopedGuardrailService",
    "StallGuardrailEvaluator",
    "StallGuardrailReport",
    "StallQueueEvidence",
    "GuardrailDispositionPolicy",
    "DispositionBatchRequest",
    "DispositionBatchReceipt",
    "DispositionItem",
    "BatchVersionConflictError",
    "ACTION_LOCAL_PUSH_STOP",
    "ACTION_COORDINATED_ROLLBACK",
    "ACTION_NO_ACTION",
    "filter_candidates_for_guardrail",
]
