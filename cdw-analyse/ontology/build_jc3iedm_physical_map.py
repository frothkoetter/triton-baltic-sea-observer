#!/usr/bin/env python3
"""Compose JC3IEDM classes → Triton KDM → defense.* table/column physical map."""

from __future__ import annotations

import json
import re
from pathlib import Path

import yaml

ONTOLOGY_DIR = Path(__file__).resolve().parent
REPO_ROOT = ONTOLOGY_DIR.parent.parent
BRIDGE = ONTOLOGY_DIR / "jc3iedm_triton_bridge.yaml"
LEXICON = ONTOLOGY_DIR / "jc3iedm_column_lexicon.yaml"
R2RML = ONTOLOGY_DIR / "defense_r2rml_db_mapping.yaml"
KDM = REPO_ROOT / "cai-workbench" / "next-best-action" / "data" / "kdm_defense_classes.json"
BALTIC = REPO_ROOT / "cai-workbench" / "next-best-action" / "data" / "baltic_trino_mapping.json"
INDEX = ONTOLOGY_DIR / "data" / "jc3iedm_class_index.json"
OWL = ONTOLOGY_DIR / "diso" / "information-exchange" / "JC3IEDM.owl"
OUT = ONTOLOGY_DIR / "data" / "jc3iedm_triton_physical_map.json"

EXTRA_COLUMNS = {
    "lagebild": [
        "Data_Source",
        "harbour_name",
        "event_time",
        "latitude",
        "longitude",
        "description",
    ],
    "sanctioned_vessels": ["name", "mmsi", "sanction_reason", "imo", "flag", "type"],
    "gps_jammer_events": [
        "geohash",
        "ts",
        "latitude",
        "longitude",
        "adsb_nic",
        "jamming_indicator",
    ],
    "area_violation": ["mmsi", "area_id", "transition", "event_timestamp"],
    "marine_messages": [
        "message_dtg",
        "message_subject",
        "message_timestamp",
        "message_latitude",
        "message_longitude",
    ],
    "marine_vessel_status": [
        "mmsi",
        "event_timestamp",
        "latitude",
        "longitude",
        "speed",
        "course",
        "status",
        "operational_status",
    ],
    "german_navy_fleet": ["name", "class", "mmsi", "besatzung", "jahr_in_dienst"],
    "observation_areas": ["area_id", "polygon", "country", "area_type"],
}


def load_jc3_index() -> dict[str, dict]:
    data = json.loads(INDEX.read_text(encoding="utf-8"))
    return {c["id"]: c for c in data.get("classes", [])}


def build_column_registry(baltic: dict) -> dict[str, list[str]]:
    registry: dict[str, set[str]] = {}
    for ent in baltic.get("semantic_entities", []):
        for t in ent.get("tables", []):
            table = t["table"]
            registry.setdefault(table, set()).update(t.get("key_columns") or [])
            registry[table].update(EXTRA_COLUMNS.get(table, []))
    for table, cols in EXTRA_COLUMNS.items():
        registry.setdefault(table, set()).update(cols)
    return {k: sorted(v) for k, v in registry.items()}


def reverse_r2rml(r2rml: dict) -> dict[str, list[str]]:
    out: dict[str, set[str]] = {}
    for table, cls in (r2rml.get("tables") or {}).items():
        out.setdefault(cls, set()).add(table)
    for view, cls in (r2rml.get("views") or {}).items():
        out.setdefault(cls, set()).add(view)
    preferred = r2rml.get("preferred_tables") or {}
    return {cls: sorted(out.get(cls, set()), key=lambda t: (0 if preferred.get(cls) == t else 1, t)) for cls in out}


def semantic_for_column(r2rml: dict, table: str, column: str) -> str | None:
    cols = r2rml.get("columns") or {}
    if column in (cols.get("_global") or {}):
        return cols["_global"][column]
    tmap = cols.get(table) or {}
    return tmap.get(column)


def kdm_tables(kdm_by_id: dict, class_id: str) -> list[str]:
    c = kdm_by_id.get(class_id) or {}
    tables = [
        c.get("primary_table"),
        c.get("primary_view"),
        *(c.get("primary_tables") or []),
        (c.get("position_via") or {}).get("table"),
        c.get("preferred_view"),
    ]
    return [t for t in dict.fromkeys(x for x in tables if x)]


def lexicon_hints(lexicon: dict, column: str, triton_semantic: str | None) -> dict:
    by_col = (lexicon.get("by_column") or {}).get(column) or {}
    by_sem = (lexicon.get("by_triton_semantic") or {}).get(triton_semantic or "") or {}
    datum = by_col.get("jc3iedm_datum") or by_sem.get("jc3iedm_datum")
    domains = by_col.get("jc3iedm_domain_classes") or by_sem.get("jc3iedm_domain_classes") or []
    note = by_col.get("note") or by_sem.get("note")
    out = {}
    if datum:
        out["jc3iedm_datum"] = datum
    if domains:
        out["jc3iedm_domain_classes"] = domains
    if note:
        out["note"] = note
    return out


def parse_owl_datum_domains() -> dict[str, list[str]]:
    """Datum property id → JC3IEDM domain class ids (from OWL)."""
    if not OWL.exists():
        return {}
    raw = OWL.read_text(encoding="utf-8", errors="replace")
    raw = re.sub(
        r"(</owl:Ontology>)\s*<!-- DH:.*?-->\s*",
        r"\1\n",
        raw,
        count=1,
        flags=re.DOTALL,
    )
    domains: dict[str, list[str]] = {}
    for block in re.finditer(
        r'<owl:DatatypeProperty rdf:ID="([^"]+)">(.*?)</owl:DatatypeProperty>',
        raw,
        flags=re.DOTALL,
    ):
        pid, inner = block.group(1), block.group(2)
        for dom in re.finditer(r'<owl:DatatypeProperty rdf:ID="([^"]+)">', inner):
            pass
        dom_ids = []
        for dom in re.finditer(r'<rdfs:domain rdf:resource="#([^"]+)"', inner):
            dom_ids.append(dom.group(1))
        if dom_ids:
            domains[pid] = dom_ids
    return domains


def build_geo_infrastructure(registry: dict[str, list[str]], lexicon: dict, jc3_by_id: dict) -> list[dict]:
    infra_ids = lexicon.get("infrastructure_jc3_classes") or []
    latlon_tables = [
        t
        for t, cols in registry.items()
        if "latitude" in cols and "longitude" in cols
    ]
    rows = []
    for cid in infra_ids:
        meta = jc3_by_id.get(cid)
        if not meta:
            continue
        bindings = []
        for table in sorted(latlon_tables):
            cols = registry[table]
            geo_cols = [
                c
                for c in ("latitude", "longitude", "message_latitude", "message_longitude")
                if c in cols
            ]
            if not geo_cols:
                continue
            bindings.append(
                {
                    "table": table,
                    "qualified": f"iceberg.defense.{table}",
                    "columns": [
                        {
                            "column": c,
                            **lexicon_hints(lexicon, c, None),
                        }
                        for c in geo_cols
                    ],
                }
            )
        if bindings:
            rows.append(
                {
                    "jc3iedm_class": cid,
                    "jc3iedm_label": meta.get("label"),
                    "jc3iedm_iri": meta.get("iri"),
                    "triton_class": None,
                    "mapping_kind": "infrastructure",
                    "tables": bindings,
                }
            )
    return rows


def main() -> int:
    bridge_doc = yaml.safe_load(BRIDGE.read_text(encoding="utf-8"))
    r2rml = yaml.safe_load(R2RML.read_text(encoding="utf-8"))
    lexicon = yaml.safe_load(LEXICON.read_text(encoding="utf-8"))
    kdm = json.loads(KDM.read_text(encoding="utf-8"))
    baltic = json.loads(BALTIC.read_text(encoding="utf-8"))
    jc3_by_id = load_jc3_index()
    kdm_by_id = {c["class_id"]: c for c in kdm.get("classes", [])}
    registry = build_column_registry(baltic)
    class_tables_r2rml = reverse_r2rml(r2rml)
    owl_datum_domains = parse_owl_datum_domains()
    catalog = r2rml.get("catalog", "iceberg")
    database = r2rml.get("database", "defense")
    warehouse = f"{catalog}.{database}"

    class_mappings: list[dict] = []

    for row in bridge_doc.get("mappings") or []:
        triton = row["triton_class"]
        jc3_primary = row["jc3iedm_class"]
        jc3_secondary = row.get("jc3iedm_class_secondary")
        tables = kdm_tables(kdm_by_id, triton)
        if not tables:
            tables = class_tables_r2rml.get(triton, [])

        table_bindings = []
        for table in tables:
            cols = registry.get(table)
            if not cols:
                cols = (kdm_by_id.get(triton) or {}).get("key_columns") or []
            col_rows = []
            for col in cols:
                semantic = semantic_for_column(r2rml, table, col)
                hints = lexicon_hints(lexicon, col, semantic)
                datum = hints.get("jc3iedm_datum")
                if datum and datum in owl_datum_domains and "jc3iedm_domain_classes" not in hints:
                    hints["jc3iedm_domain_classes"] = owl_datum_domains[datum]
                entry = {"column": col}
                if semantic:
                    entry["triton_semantic"] = semantic
                entry.update(hints)
                col_rows.append(entry)
            if col_rows:
                table_bindings.append(
                    {
                        "table": table,
                        "qualified": f"{warehouse}.{table}",
                        "columns": col_rows,
                    }
                )

        def emit(jc3_class: str, kind: str) -> None:
            meta = jc3_by_id.get(jc3_class) or {}
            class_mappings.append(
                {
                    "jc3iedm_class": jc3_class,
                    "jc3iedm_label": meta.get("label"),
                    "jc3iedm_iri": meta.get("iri"),
                    "triton_class": triton,
                    "mapping_kind": kind,
                    "tables": table_bindings,
                }
            )

        emit(jc3_primary, "bridge")
        if jc3_secondary:
            emit(jc3_secondary, "bridge_secondary")

    class_mappings.extend(build_geo_infrastructure(registry, lexicon, jc3_by_id))

    by_jc3: dict[str, dict] = {}
    for m in class_mappings:
        cid = m["jc3iedm_class"]
        existing = by_jc3.get(cid)
        if not existing or (existing.get("mapping_kind") == "infrastructure" and m.get("triton_class")):
            by_jc3[cid] = m

    out = {
        "schema": "triton-jc3iedm-physical-map/1",
        "warehouse": warehouse,
        "bridge_source": str(BRIDGE.relative_to(REPO_ROOT)),
        "generated_by": "build_jc3iedm_physical_map.py",
        "class_mapping_count": len(class_mappings),
        "class_mappings": class_mappings,
        "by_jc3iedm_class": by_jc3,
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    bridged = sum(1 for m in class_mappings if m.get("triton_class"))
    print(f"Wrote {OUT} — {len(class_mappings)} rows ({bridged} bridged, {len(by_jc3)} JC3 classes indexed)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())