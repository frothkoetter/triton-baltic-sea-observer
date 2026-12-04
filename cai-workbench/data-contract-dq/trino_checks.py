"""Run contract quality checks via Trino (no Airflow)."""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from contract_model import DataContract, QualityRule


@dataclass
class CheckResult:
    rule_name: str
    passed: bool
    detail: str
    severity: str


def _repo_cdw() -> Path:
    here = Path(__file__).resolve()
    for base in (here.parents[2], Path.cwd(), Path("/home/cdsw")):
        if (base / "cdw-analyse" / "run_trino_ddl.py").is_file():
            return (base / "cdw-analyse").resolve()
    raise RuntimeError("cdw-analyse/run_trino_ddl.py not found")


def _connect():
    cdw = _repo_cdw()
    if str(cdw) not in sys.path:
        sys.path.insert(0, str(cdw))
    from run_trino_ddl import connect

    return connect(for_ddl=False)


def _fqn_table(table: str) -> str:
    catalog = os.environ.get("TRINO_CATALOG", "iceberg")
    schema = os.environ.get("TRINO_SCHEMA", "defense")
    t = table.strip().replace("`", "")
    if "." in t:
        return t
    return f"{catalog}.{schema}.{t}"


def _sql_for_rule(contract: DataContract, rule: QualityRule) -> str | None:
    table = rule.table or contract.primary_table
    if not table and not rule.query:
        return None
    fqn = _fqn_table(table) if table else ""

    rt = rule.rule_type.lower()
    col = rule.element

    if rule.query:
        return rule.query.strip()

    if rt in ("completeness", "not_null"):
        if not col:
            return None
        return (
            f"SELECT CASE WHEN COALESCE(SUM(CASE WHEN CAST({col} AS VARCHAR) IS NULL THEN 1 ELSE 0 END), 0) = 0 "
            f"THEN 1 ELSE 0 END AS ok FROM {fqn}"
        )

    if rt in ("uniqueness", "unique"):
        if not col:
            return None
        return (
            f"SELECT CASE WHEN COUNT(*) = COUNT(DISTINCT {col}) THEN 1 ELSE 0 END AS ok FROM {fqn}"
        )

    if rt in ("timeliness", "freshness"):
        ts_col = col or "event_time"
        hours = rule.threshold or "24"
        unit = (rule.unit or "h").lower()
        if unit.startswith("h"):
            interval = f"INTERVAL '{hours}' HOUR"
        else:
            interval = f"INTERVAL '{hours}' DAY"
        return (
            f"SELECT CASE WHEN MAX(TRY_CAST({ts_col} AS TIMESTAMP)) "
            f">= CURRENT_TIMESTAMP - {interval} THEN 1 ELSE 0 END AS ok FROM {fqn}"
        )

    if rt in ("row_count", "volume"):
        min_rows = int(rule.threshold or 1)
        return f"SELECT CASE WHEN COUNT(*) >= {min_rows} THEN 1 ELSE 0 END AS ok FROM {fqn}"

    if rt in ("range", "max_value"):
        if not col:
            return None
        max_v = rule.threshold or 0
        return f"SELECT CASE WHEN MAX({col}) <= {float(max_v)} THEN 1 ELSE 0 END AS ok FROM {fqn}"

    return None


def run_trino_checks(contract: DataContract) -> list[CheckResult]:
    conn = _connect()
    cur = conn.cursor()
    results: list[CheckResult] = []
    try:
        for rule in contract.quality:
            sql = _sql_for_rule(contract, rule)
            if not sql:
                results.append(
                    CheckResult(
                        rule.name,
                        False,
                        "No SQL mapping for rule",
                        rule.severity,
                    )
                )
                continue
            try:
                cur.execute(sql)
                row = cur.fetchone()
                ok = bool(row and row[0])
                results.append(
                    CheckResult(
                        rule.name,
                        ok,
                        sql if not ok else "passed",
                        rule.severity,
                    )
                )
            except Exception as exc:
                results.append(
                    CheckResult(rule.name, False, str(exc), rule.severity)
                )
    finally:
        try:
            cur.close()
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass
    return results


def summary_dict(
    contract: DataContract,
    results: list[CheckResult],
    engine: str,
) -> dict[str, Any]:
    critical_fail = any(
        not r.passed and r.severity.lower() == "critical" for r in results
    )
    return {
        "contract_id": contract.contract_id,
        "version": contract.version,
        "profile": contract.profile,
        "engine": engine,
        "passed": all(r.passed for r in results),
        "critical_failure": critical_fail,
        "checks": [
            {
                "name": r.rule_name,
                "passed": r.passed,
                "severity": r.severity,
                "detail": r.detail[:500],
            }
            for r in results
        ],
    }