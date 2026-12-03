"""Load ODCS-style contract JSON (subset used for CML DQ runs)."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass
class QualityRule:
    name: str
    rule_type: str
    element: str | None = None
    threshold: str | float | int | None = None
    unit: str | None = None
    severity: str = "major"
    query: str | None = None
    table: str | None = None

    @staticmethod
    def from_dict(d: dict[str, Any]) -> "QualityRule":
        element = d.get("element")
        table = d.get("table")
        if element and "." in str(element) and not table:
            parts = str(element).split(".", 1)
            table, element = parts[0], parts[1]
        return QualityRule(
            name=str(d.get("name") or d.get("metric") or "unnamed_rule"),
            rule_type=str(d.get("rule_type") or d.get("dq_type") or "completeness"),
            element=str(element) if element else None,
            threshold=d.get("threshold"),
            unit=d.get("unit"),
            severity=str(d.get("severity") or "major"),
            query=d.get("query"),
            table=table or d.get("physical_table"),
        )


@dataclass
class DataContract:
    contract_id: str
    version: str
    profile: str
    schema_objects: list[dict[str, Any]] = field(default_factory=list)
    quality: list[QualityRule] = field(default_factory=list)

    @property
    def primary_table(self) -> str | None:
        for obj in self.schema_objects:
            physical = obj.get("physical_name") or obj.get("name")
            if physical:
                return _table_short_name(str(physical))
        return None


def _table_short_name(physical: str) -> str:
    """iceberg.defense.ships -> ships"""
    p = physical.strip().replace("`", "")
    if "." in p:
        return p.split(".")[-1]
    return p


def load_contract(path: Path) -> DataContract:
    raw = json.loads(path.read_text(encoding="utf-8"))
    profile = str(raw.get("profile") or raw.get("data_product") or path.stem)
    rules = [QualityRule.from_dict(q) for q in raw.get("quality") or []]
    return DataContract(
        contract_id=str(raw["contract_id"]),
        version=str(raw.get("version", "1.0")),
        profile=profile,
        schema_objects=list(raw.get("schema_objects") or []),
        quality=rules,
    )


def contract_path_for_profile(contracts_dir: Path, profile: str) -> Path:
    name = f"{profile}.contract.json"
    path = contracts_dir / name
    if not path.is_file():
        raise FileNotFoundError(f"No contract file: {path}")
    return path