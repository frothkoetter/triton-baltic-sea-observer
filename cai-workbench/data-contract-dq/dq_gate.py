"""UC1/UC2 consumption gate — read latest CML DQ artifact (no Airflow)."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path


class ContractGateError(RuntimeError):
    pass


def _artifacts_dir() -> Path:
    raw = os.environ.get("DQ_ARTIFACTS_DIR", "").strip()
    if raw:
        return Path(raw).resolve()
    here = Path(__file__).resolve().parent
    return (here / "artifacts").resolve()


def latest_artifact_path(profile: str) -> Path:
    return _artifacts_dir() / f"latest_{profile}.json"


def read_latest_report(profile: str) -> dict | None:
    path = latest_artifact_path(profile)
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def require_contract_ok(profile: str, *, label: str | None = None) -> None:
    """
    Honor DQ_CONTRACT_GATE=1: block UC1/UC2 when the latest DQ run failed or is stale.
    """
    enabled = os.environ.get("DQ_CONTRACT_GATE", "").strip().lower() in (
        "1",
        "true",
        "yes",
    )
    if not enabled:
        return

    report = read_latest_report(profile)
    tag = label or profile.upper()
    if report is None:
        raise ContractGateError(
            f"{tag}: no DQ artifact at {latest_artifact_path(profile)} "
            "(run cai-workbench/data-contract-dq/cml_job.py first)"
        )

    if not report.get("passed"):
        raise ContractGateError(
            f"{tag}: data contract DQ failed (contract={report.get('contract_id')}) "
            f"— see {latest_artifact_path(profile)}"
        )

    max_age = int(os.environ.get("DQ_GATE_MAX_AGE_MINUTES", "120"))
    started = report.get("finished_at") or report.get("started_at")
    if started and max_age > 0:
        ts = datetime.fromisoformat(str(started).replace("Z", "+00:00"))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        age_min = (datetime.now(timezone.utc) - ts).total_seconds() / 60.0
        if age_min > max_age:
            raise ContractGateError(
                f"{tag}: DQ artifact stale ({age_min:.0f}m > {max_age}m)"
            )