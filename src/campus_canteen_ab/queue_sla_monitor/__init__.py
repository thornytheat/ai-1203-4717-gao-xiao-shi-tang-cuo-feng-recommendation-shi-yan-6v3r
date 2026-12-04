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
from .service import (
    QueueSlaMonitor,
    fit_historical_baselines,
    fuse_and_debias_candidates,
)

__all__ = [
    "ArmSlaSummary",
    "DebiasedRankItem",
    "GuardrailThresholds",
    "QueueSlaError",
    "QueueSlaMonitor",
    "QueueTelemetryEvent",
    "SlaGuardrailResult",
    "StallBaselineStats",
    "StallCandidateScore",
    "fit_historical_baselines",
    "fuse_and_debias_candidates",
    "StallGuardrailEvaluator",
    "StallGuardrailReport",
    "StallQueueEvidence",
    "GuardrailDispositionPolicy",
]

# Stall x meal-period verifiable evidence adjudication (TRAP-55) builds on the
# baseline machinery in this package. Loaded lazily (PEP 562) to avoid an import
# cycle between the queue package and the guardrail disposition package.
_LAZY_GUARDRAIL_NAMES = {
    "StallGuardrailEvaluator": "StallGuardrailEvaluator",
    "StallGuardrailReport": "StallGuardrailReport",
    "StallQueueEvidence": "StallQueueEvidence",
    "GuardrailDispositionPolicy": "GuardrailDispositionPolicy",
}


def __getattr__(name: str):
    if name in _LAZY_GUARDRAIL_NAMES:
        from campus_canteen_ab.guardrail_disposition import (
            GuardrailDispositionPolicy,
            StallGuardrailEvaluator,
            StallGuardrailReport,
            StallQueueEvidence,
        )

        return {
            "StallGuardrailEvaluator": StallGuardrailEvaluator,
            "StallGuardrailReport": StallGuardrailReport,
            "StallQueueEvidence": StallQueueEvidence,
            "GuardrailDispositionPolicy": GuardrailDispositionPolicy,
        }[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
