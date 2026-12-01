"""Bundeswehr indicative Betriebskostensätze for COA cost scoring."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_RATES_PATH = Path(__file__).resolve().parent.parent / "data" / "bundeswehr_cost_rates.json"


@dataclass(frozen=True)
class CoaCostEstimate:
    coa_id: str
    total_eur: float
    cost_index: float
    line_items: tuple[tuple[str, float], ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "coa_id": self.coa_id,
            "total_eur": round(self.total_eur, 2),
            "cost_index": round(self.cost_index, 4),
            "line_items": [
                {"asset_key": k, "eur_per_hour": v} for k, v in self.line_items
            ],
        }


def _load_rates() -> dict[str, Any]:
    if not _RATES_PATH.is_file():
        return {
            "units_per_hour": {},
            "coa_asset_bundles": {},
            "normalization_ceiling_eur": 90000,
        }
    return json.loads(_RATES_PATH.read_text(encoding="utf-8"))


def estimate_coa_cost(coa_id: str) -> CoaCostEstimate:
    rates = _load_rates()
    units: dict[str, float] = rates.get("units_per_hour", {})
    bundles: dict[str, list[str]] = rates.get("coa_asset_bundles", {})
    ceiling = float(rates.get("normalization_ceiling_eur", 90000))
    keys = bundles.get(coa_id, [])
    items: list[tuple[str, float]] = []
    total = 0.0
    for key in keys:
        val = float(units.get(key, 0.0))
        items.append((key, val))
        total += val
    cost_index = min(1.0, total / ceiling) if ceiling > 0 else 0.0
    return CoaCostEstimate(
        coa_id=coa_id,
        total_eur=total,
        cost_index=cost_index,
        line_items=tuple(items),
    )


def all_coa_cost_indices() -> dict[str, float]:
    from .coa_catalog import COA_CATALOG

    return {c.coa_id: estimate_coa_cost(c.coa_id).cost_index for c in COA_CATALOG}