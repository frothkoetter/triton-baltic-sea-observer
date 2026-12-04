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


def _gate_allow_missing() -> bool:
    """Bootstrap: run UC pipelines before first DQ job schedule (still blocks on fail/stale)."""
    return os.environ.get("DQ_CONTRACT_GATE_ALLOW_MISSING", "").strip().lower() in (
        "1",
        "true",
        "yes",
    )


def _remediation_hint(profile: str) -> str:
    p = profile.lower()
    return (
        f"Fix: (a) CML Session — cd cai-workbench/data-contract-dq && "
        f"DQ_PROFILE={p} python3 cml_job.py; "
        f"(b) schedule DQ job cron :58 uc1 / :04 uc2 before UC jobs; "
        f"(c) unset DQ_CONTRACT_GATE on UC jobs until DQ runs; "
        f"(d) bootstrap: DQ_CONTRACT_GATE_ALLOW_MISSING=1"
    )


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
    path = latest_artifact_path(profile)
    if report is None:
        if _gate_allow_missing():
            print(
                f"{tag} data-contract gate: no DQ artifact at {path} "
                f"(DQ_CONTRACT_GATE_ALLOW_MISSING=1 — continuing)",
                flush=True,
            )
            return
        raise ContractGateError(
            f"{tag}: no DQ artifact at {path} — run data-contract-dq/cml_job.py first. "
            + _remediation_hint(profile)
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