from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class RuntimeConfig:
    db_path: Path
    config_dir: Path
    export_dir: Path
    experiments_config_path: Path
    guardrails_config_path: Path
    allowed_lateness_sec: int
    code_version: str
    srm_settings: dict[str, Any]
    queue_sla_settings: dict[str, Any]
    fusion_settings: dict[str, Any]
    kill_switch_settings: dict[str, Any]
    guardrail_disposition_settings: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "db_path": str(self.db_path),
            "config_dir": str(self.config_dir),
            "export_dir": str(self.export_dir),
            "experiments_config_path": str(self.experiments_config_path),
            "guardrails_config_path": str(self.guardrails_config_path),
            "allowed_lateness_sec": self.allowed_lateness_sec,
            "code_version": self.code_version,
            "srm_settings": self.srm_settings,
            "queue_sla_settings": self.queue_sla_settings,
            "fusion_settings": self.fusion_settings,
            "kill_switch_settings": self.kill_switch_settings,
            "guardrail_disposition_settings": self.guardrail_disposition_settings,
        }


def _default_project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _load_json_dict(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    payload = json.loads(path.read_text(encoding="utf-8"))
    return payload if isinstance(payload, dict) else {}


def load_runtime_config(
    db_path: str | Path | None = None,
    config_dir: str | Path | None = None,
    export_dir: str | Path | None = None,
) -> RuntimeConfig:
    root_dir = _default_project_root()
    resolved_config_dir = Path(
        config_dir
        or os.environ.get("CANTEEN_AB_CONFIG_DIR")
        or (root_dir / "configs")
    ).resolve()
    resolved_db = Path(
        db_path
        or os.environ.get("CANTEEN_AB_DB")
        or (root_dir / "var" / "canteen_ab.sqlite3")
    ).resolve()
    resolved_export = Path(
        export_dir
        or os.environ.get("CANTEEN_AB_EXPORT_DIR")
        or (root_dir / "var" / "exports")
    ).resolve()

    experiments_path = resolved_config_dir / "canteen_experiments.json"
    guardrails_path = resolved_config_dir / "sla_guardrails.json"
    guardrails = _load_json_dict(guardrails_path)

    watermark_cfg = dict(guardrails.get("watermark", {}))
    env_lateness = os.environ.get("CANTEEN_AB_ALLOWED_LATENESS_SEC")
    allowed_lateness = (
        int(env_lateness)
        if env_lateness is not None
        else int(watermark_cfg.get("allowed_lateness_sec", 600))
    )
    code_version = str(os.environ.get("CANTEEN_AB_CODE_VERSION", "1.0.0"))

    return RuntimeConfig(
        db_path=resolved_db,
        config_dir=resolved_config_dir,
        export_dir=resolved_export,
        experiments_config_path=experiments_path,
        guardrails_config_path=guardrails_path,
        allowed_lateness_sec=allowed_lateness,
        code_version=code_version,
        srm_settings=dict(guardrails.get("srm", {})),
        queue_sla_settings=dict(guardrails.get("queue_sla", {})),
        fusion_settings=dict(guardrails.get("fusion_and_ips", {})),
        kill_switch_settings=dict(guardrails.get("kill_switch", {})),
        guardrail_disposition_settings=dict(guardrails.get("guardrail_disposition", {})),
    )
