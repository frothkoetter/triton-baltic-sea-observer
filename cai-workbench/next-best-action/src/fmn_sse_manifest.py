"""FMN Spiral 6 — Single Synthetic Environment manifest from Iceberg snapshot bundle + sim outcomes."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

from .snapshot_bundle import SnapshotBundle

SCHEMA = "fmn-sse-manifest/1"
FMN_SPIRAL = 6
SIM_ENGINE = "triton-sim-adapter/red-vs-blue"

CWIX_OBJECTIVES = ("OBJ-142", "OBJ-143", "OBJ-144")


def exercise_state_id(flow_uuid: str, bundle: SnapshotBundle) -> str:
    parts = [flow_uuid]
    for ref in sorted(bundle.snapshots, key=lambda s: s.table_name):
        parts.append(f"{ref.table_name}:{ref.snapshot_id}")
    digest = hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()
    return f"exercise-state-{digest[:32]}"


def build_fmn_sse_manifest(
    *,
    flow_uuid: str,
    bundle: SnapshotBundle,
    coa_outcomes: Sequence[Mapping[str, Any]] | None = None,
    interop_targets: Sequence[str] | None = None,
    fmn_mode: str = "sse-only",
    spif_rule_id: str = "rule-stanag-ops",
) -> dict[str, Any]:
    """Assemble FMN SSE manifest (demo profile, not an official FMN certification artifact)."""
    targets = list(interop_targets or ["c2sim", "msaas-stub", "hla-stub"])
    outcomes = list(coa_outcomes or [])
    manifest: dict[str, Any] = {
        "schema": SCHEMA,
        "fmnSpiral": FMN_SPIRAL,
        "fmnMode": fmn_mode,
        "generatedAt": datetime.now(timezone.utc).isoformat(),
        "flowUuid": flow_uuid,
        "exerciseStateId": exercise_state_id(flow_uuid, bundle),
        "snapshotBundle": bundle.to_dict(),
        "simulationEngine": SIM_ENGINE,
        "coaRunCount": len(outcomes),
        "coaOutcomes": outcomes,
        "interopTargets": targets,
        "policy": {
            "spifRuleId": spif_rule_id,
            "note": "Apply STANAG 4774 labels on all export legs — see IMPLEMENTIERUNGSPLAN_DATA_LABELLING_STANAG.md",
        },
        "cwixObjectives": {
            oid: _cwix_readiness(oid, bundle, outcomes, targets)
            for oid in CWIX_OBJECTIVES
        },
    }
    return manifest


def _cwix_readiness(
    objective_id: str,
    bundle: SnapshotBundle,
    outcomes: Sequence[Mapping[str, Any]],
    targets: Sequence[str],
) -> dict[str, Any]:
    """Demo readiness flags for CWIX-style acceptance scripting."""
    has_snapshots = len(bundle.snapshots) > 0
    has_sim = len(outcomes) > 0
    if objective_id == "OBJ-142":
        ready = has_snapshots and bool(bundle.flow_uuid)
        detail = "SSE manifest includes pinned Iceberg snapshot bundle"
    elif objective_id == "OBJ-143":
        ready = has_snapshots and "c2sim" in targets
        detail = "C2SIM interop target declared; bridge wired in DL-FMN-1"
    elif objective_id == "OBJ-144":
        ready = has_sim and len(outcomes) >= 2
        detail = "At least two COA replay outcomes for doctrine comparison"
    else:
        ready = False
        detail = "unknown objective"
    return {"ready": ready, "detail": detail}


def write_fmn_sse_manifest(
    path: Path,
    manifest: Mapping[str, Any],
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return path


def export_fmn_sse_manifest(
    artifact_dir: Path,
    *,
    flow_uuid: str,
    bundle: SnapshotBundle,
    coa_outcomes: Sequence[Mapping[str, Any]] | None = None,
    fmn_mode: str = "sse-only",
) -> Path:
    manifest = build_fmn_sse_manifest(
        flow_uuid=flow_uuid,
        bundle=bundle,
        coa_outcomes=coa_outcomes,
        fmn_mode=fmn_mode,
    )
    return write_fmn_sse_manifest(artifact_dir / "fmn_sse_manifest.json", manifest)