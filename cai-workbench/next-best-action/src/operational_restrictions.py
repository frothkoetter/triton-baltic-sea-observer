"""UNCLOS / MC 362 operational collection restrictions (deterministic)."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .alert_types import NbaAlert
from .scoring import CoaScore

_PLAYBOOK_PATH = Path(__file__).resolve().parent.parent / "data" / "rules_playbook.json"


@dataclass
class OperationalRestrictionAssessment:
    territorial_notes: list[str] = field(default_factory=list)
    coa_collection_blocked: dict[str, list[str]] = field(default_factory=dict)
    unclos_refs: list[str] = field(default_factory=list)
    mc362_refs: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "territorial_notes": self.territorial_notes,
            "coa_collection_blocked": self.coa_collection_blocked,
            "unclos_refs": self.unclos_refs,
            "mc362_refs": self.mc362_refs,
        }


def _in_baltic_eez_sensitive(lat: float, lon: float) -> tuple[bool, str]:
    """Indicative EEZ / territorial sensitivity boxes (training geometry)."""
    # Russian EEZ approach (Gulf of Finland / eastern Baltic)
    if 59.5 <= lat <= 60.8 and 22.0 <= lon <= 28.5:
        return True, "Eastern Baltic EEZ proximity — sat/active EMI disclosure MC 362/2"
    # Swedish territorial seas (Gotland corridor)
    if 56.5 <= lat <= 58.2 and 17.5 <= lon <= 19.5:
        return True, "Swedish territorial sea band — innocent passage UNCLOS Art. 19"
    # Danish straits interior waters
    if 54.5 <= lat <= 56.0 and 10.0 <= lon <= 12.8:
        return True, "Danish straits regime — coordinated tasking only"
    return False, ""


def evaluate_operational_restrictions(
    alert: NbaAlert,
    ranked: list[CoaScore],
    *,
    optical_sat_tasked: bool = False,
) -> OperationalRestrictionAssessment:
    pb = json.loads(_PLAYBOOK_PATH.read_text(encoding="utf-8")) if _PLAYBOOK_PATH.is_file() else {}
    out = OperationalRestrictionAssessment()
    for ref in pb.get("references", []):
        if "UNCLOS" in ref.upper():
            out.unclos_refs.append(ref)
        if "MC 362" in ref.upper() or "MC362" in ref.upper():
            out.mc362_refs.append(ref)

    sensitive, note = _in_baltic_eez_sensitive(alert.latitude, alert.longitude)
    if sensitive:
        out.territorial_notes.append(note)
        out.mc362_refs.append("MC 362/2 collective OPSEC (indicative)")

    for rule in pb.get("collection_restrictions", []):
        types = rule.get("alert_types", [])
        if alert.alert_type not in types and "*" not in types:
            continue
        flag = rule.get("disallow_coa_flags", [])
        msg = rule.get("message", rule.get("id", "restriction"))
        for score in ranked:
            if not score.gates_passed:
                continue
            blocked = False
            for f in flag:
                if bool(getattr(score.coa, f, False)):
                    blocked = True
            if blocked or (
                optical_sat_tasked
                and rule.get("block_optical_sat_in_sensitive_eez")
                and sensitive
            ):
                out.coa_collection_blocked.setdefault(score.coa.coa_id, []).append(msg)

    # Adlergrund / Greifswald: German EEZ — no extra block; document UNCLOS compliance
    if alert.alert_type == "demo_greifswald":
        out.territorial_notes.append(
            "German EEZ / contiguous zone — COA A SAR+acoustic consistent with UNCLOS Art. 56 research"
        )
        out.unclos_refs.append("UNCLOS Art. 56 (indicative EEZ rights)")

    return out


def merge_operational_blocks_into_scores(
    ranked: list[CoaScore],
    assessment: OperationalRestrictionAssessment,
) -> list[CoaScore]:
    if not assessment.coa_collection_blocked:
        return ranked
    updated: list[CoaScore] = []
    for score in ranked:
        cid = score.coa.coa_id
        if cid in assessment.coa_collection_blocked:
            reasons = list(score.gate_fail_reasons) + assessment.coa_collection_blocked[cid]
            updated.append(
                CoaScore(
                    coa=score.coa,
                    gates_passed=False,
                    gate_fail_reasons=reasons,
                    score_latenz=score.score_latenz,
                    score_entdeckung=score.score_entdeckung,
                    score_eskalation=score.score_eskalation,
                    score_kosten=score.score_kosten,
                    score_total=0.0,
                )
            )
        else:
            updated.append(score)
    eligible = [s for s in updated if s.gates_passed]
    eligible.sort(key=lambda s: s.score_total, reverse=True)
    failed = [s for s in updated if not s.gates_passed]
    failed.sort(key=lambda s: s.coa.coa_id)
    return eligible + failed