"""Compatibility package alias for the meal-scoped guardrail disposition API."""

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

GuardrailService = GuardrailDispositionService
StallGuardrailService = GuardrailDispositionService

__all__ = [
    "GuardrailService",
    "StallGuardrailService",
    "GuardrailDispositionService",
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
