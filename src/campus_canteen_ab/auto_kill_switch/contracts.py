from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class KillSwitchError(Exception):
    """Raised when kill-switch policy evaluation or execution fails."""


@dataclass(frozen=True)
class KillSwitchPolicy:
    auto_rollback_on_srm_critical: bool = True
    auto_rollback_on_sla_breach: bool = True
    require_consecutive_warnings: int = 2
    fallback_arm_name: str = "control"

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> KillSwitchPolicy:
        return cls(
            auto_rollback_on_srm_critical=bool(
                payload.get("auto_rollback_on_srm_critical", True)
            ),
            auto_rollback_on_sla_breach=bool(payload.get("auto_rollback_on_sla_breach", True)),
            require_consecutive_warnings=max(
                1, int(payload.get("require_consecutive_warnings", 2))
            ),
            fallback_arm_name=str(payload.get("fallback_arm_name", "control")),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "auto_rollback_on_srm_critical": self.auto_rollback_on_srm_critical,
            "auto_rollback_on_sla_breach": self.auto_rollback_on_sla_breach,
            "require_consecutive_warnings": self.require_consecutive_warnings,
            "fallback_arm_name": self.fallback_arm_name,
        }


@dataclass(frozen=True)
class KillSwitchDecision:
    experiment_id: str
    action: str
    triggered: bool
    previous_version: int
    new_version: int
    previous_status: str
    new_status: str
    srm_status: str
    sla_status: str
    consecutive_warning_count: int
    trigger_reasons: tuple[str, ...]
    stale_write_rejected: bool
    decided_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "action": self.action,
            "triggered": self.triggered,
            "previous_version": self.previous_version,
            "new_version": self.new_version,
            "previous_status": self.previous_status,
            "new_status": self.new_status,
            "srm_status": self.srm_status,
            "sla_status": self.sla_status,
            "consecutive_warning_count": self.consecutive_warning_count,
            "trigger_reasons": list(self.trigger_reasons),
            "stale_write_rejected": self.stale_write_rejected,
            "decided_at": self.decided_at,
        }


@dataclass(frozen=True)
class KillSwitchEventRecord:
    event_id: int
    experiment_id: str
    action: str
    previous_version: int
    new_version: int
    previous_status: str
    new_status: str
    actor: str
    reasons: tuple[str, ...]
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "experiment_id": self.experiment_id,
            "action": self.action,
            "previous_version": self.previous_version,
            "new_version": self.new_version,
            "previous_status": self.previous_status,
            "new_status": self.new_status,
            "actor": self.actor,
            "reasons": list(self.reasons),
            "created_at": self.created_at,
        }
