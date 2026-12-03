#!/usr/bin/env python3
"""CML data-contract quality runner — Python (Trino) + optional Spark. No CDE Airflow."""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from contract_model import contract_path_for_profile, load_contract
from trino_checks import CheckResult
from trino_checks import run_trino_checks, summary_dict

ROOT = Path(__file__).resolve().parent
CONTRACTS = ROOT / "contracts"


def _artifacts_dir() -> Path:
    raw = os.environ.get("DQ_ARTIFACTS_DIR", "").strip()
    if raw:
        p = Path(raw)
    else:
        p = ROOT / "artifacts"
    p.mkdir(parents=True, exist_ok=True)
    return p.resolve()


def _execution_modes() -> list[str]:
    raw = os.environ.get("DQ_EXECUTION_MODE", "trino").strip().lower()
    if raw in ("both", "trino+spark", "all"):
        return ["trino", "spark"]
    if raw == "spark":
        return ["spark"]
    return ["trino"]


def _run_profile(profile: str) -> dict:
    contract = load_contract(contract_path_for_profile(CONTRACTS, profile))
    started = datetime.now(timezone.utc).isoformat()
    all_results: list = []
    engines_used: list[str] = []

    for mode in _execution_modes():
        if mode == "spark":
            from spark_checks import run_spark_checks

            engines_used.append("spark")
            all_results.extend(run_spark_checks(contract))
        else:
            engines_used.append("trino")
            all_results.extend(run_trino_checks(contract))

    # De-duplicate by rule name (prefer first failure)
    by_name: dict[str, Any] = {}

    for r in all_results:
        if not isinstance(r, CheckResult):
            continue
        prev = by_name.get(r.rule_name)
        if prev is None or (prev.passed and not r.passed):
            by_name[r.rule_name] = r

    merged = list(by_name.values())
    engine_label = "+".join(engines_used)
    report = summary_dict(contract, merged, engine_label)
    report["started_at"] = started
    report["finished_at"] = datetime.now(timezone.utc).isoformat()
    return report


def main() -> int:
    profile_raw = os.environ.get("DQ_PROFILE", "all").strip().lower()
    if profile_raw in ("all", "*"):
        profiles = ["uc1", "uc2"]
    else:
        profiles = [p.strip() for p in profile_raw.replace(",", " ").split() if p.strip()]

    artifacts = _artifacts_dir()
    failed = False
    for profile in profiles:
        print(f"DQ profile={profile}", flush=True)
        try:
            report = _run_profile(profile)
        except Exception as exc:
            print(f"DQ {profile} failed: {exc}", file=sys.stderr)
            report = {
                "profile": profile,
                "passed": False,
                "critical_failure": True,
                "error": str(exc),
                "finished_at": datetime.now(timezone.utc).isoformat(),
            }
            failed = True

        latest = artifacts / f"latest_{profile}.json"
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        run_path = artifacts / f"run_{profile}_{stamp}.json"
        body = json.dumps(report, indent=2)
        latest.write_text(body, encoding="utf-8")
        run_path.write_text(body, encoding="utf-8")
        print(f"artifact={latest} passed={report.get('passed')}", flush=True)
        if not report.get("passed"):
            failed = True

    if failed and os.environ.get("DQ_FAIL_ON_VIOLATION", "1").strip().lower() not in (
        "0",
        "false",
        "no",
    ):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())