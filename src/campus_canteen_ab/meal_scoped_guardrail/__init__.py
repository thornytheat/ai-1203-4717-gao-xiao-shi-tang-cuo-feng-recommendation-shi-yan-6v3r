"""Compatibility package alias for meal-scoped guardrail dispositions."""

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

MealScopedGuardrailService = GuardrailDispositionService
MealGuardrailService = GuardrailDispositionService
StallLevelGuardrailEvaluator = StallGuardrailEvaluator

__all__ = [
    "MealScopedGuardrailService",
    "MealGuardrailService",
    "GuardrailDispositionService",
    "StallLevelGuardrailEvaluator",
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
