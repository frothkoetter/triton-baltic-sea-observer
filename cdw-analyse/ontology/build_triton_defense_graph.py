#!/usr/bin/env python3
"""Build Semantica ContextGraph JSON for Triton defense (KDM + R2RML + NATO rules)."""

from __future__ import annotations

import json
import re
import sys
import uuid
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
KDM = REPO / "cai-workbench/next-best-action/data/kdm_defense_classes.json"
MAPPING = REPO / "cai-workbench/next-best-action/data/baltic_trino_mapping.json"
BALTIC_ONTOLOGY = REPO / "cai-workbench/next-best-action/data/baltic_ontology.json"
BALTIC_RULES = REPO / "cai-workbench/next-best-action/data/baltic_business_rules.json"
R2RML = Path(__file__).resolve().parent / "defense_r2rml_db_mapping.yaml"
RULES_YAML = Path(__file__).resolve().parent / "defense_business_rules.yaml"
OUT = Path(__file__).resolve().parent / "data" / "triton_defense_graph.json"
GLOSSARY = Path(__file__).resolve().parent / "nato_aap06_glossary.json"
CATALOG = Path(__file__).resolve().parent / "nato_terminology_catalog.json"
JC3_BRIDGE = Path(__file__).resolve().parent / "jc3iedm_triton_bridge.yaml"
JC3_INDEX = Path(__file__).resolve().parent / "data" / "jc3iedm_class_index.json"
NS = "https://w3id.org/triton/baltic-sea-observer/defense#"
JC3_NS = "http://vistology.com/ont/2006/JC3IEDM3.0/JC3IEDM.owl#"
GLOSS_NS = "https://w3id.org/triton/baltic-sea-observer/nato-aap06#"
TERM_NS = "https://w3id.org/triton/baltic-sea-observer/nato-terminology#"


def _parse_yaml_tables(text: str) -> dict[str, str]:
    tables: dict[str, str] = {}
    section = None
    for line in text.split("\n"):
        if line.startswith("tables:"):
            section = "tables"
            continue
        if line.startswith("views:"):
            section = "views"
            continue
        if section in ("tables", "views") and line.startswith("  ") and not line.startswith("   "):
            m = re.match(r"\s{2}([a-z_][a-z0-9_]*):\s*(\S+)", line)
            if m:
                tables[m[1]] = m[2]
        if section and line and not line.startswith(" "):
            section = None
    return tables


def _parse_yaml_fk(text: str) -> list[dict]:
    fks: list[dict] = []
    section = None
    block: dict | None = None
    for line in text.split("\n"):
        if line.startswith("foreign_keys:"):
            section = "fk"
            continue
        if section != "fk":
            continue
        if line.startswith("  - "):
            if block:
                fks.append(block)
            block = {}
            continue
        m = re.match(r"\s{4}(\w+):\s*(.+)$", line)
        if m and block is not None:
            block[m[1]] = m[2].strip()
        if line and not line.startswith(" ") and not line.startswith("foreign_keys"):
            if block:
                fks.append(block)
            block = None
            section = None
    if block:
        fks.append(block)
    return fks


def _emit_jc3_bridge_edge(
    row: dict,
    nodes: list[dict],
    edges: list[dict],
    by_id: dict[str, dict],
    jc3_onto: str,
) -> None:
    triton_uri = f"{NS}{row.get('triton_class', '')}"
    for key in ("jc3iedm_class", "jc3iedm_secondary"):
        cid = row.get(key)
        if not cid or cid not in by_id:
            continue
        meta = by_id[cid]
        jc3_uri = f"{JC3_NS}{cid}"
        if not any(n["id"] == jc3_uri for n in nodes):
            nodes.append(
                {
                    "id": jc3_uri,
                    "type": "JC3IEDMClass",
                    "properties": {
                        "uri": jc3_uri,
                        "label": meta.get("label") or cid,
                        "content": (meta.get("comment") or "")[:300],
                        "ontology_uri": jc3_onto,
                        "source": "jc3iedm_triton_bridge.yaml",
                    },
                }
            )
            edges.append(
                {
                    "id": f"jc3definedIn:{cid}",
                    "source_id": jc3_uri,
                    "target_id": jc3_onto,
                    "type": "definedIn",
                    "properties": {},
                }
            )
        edges.append(
            {
                "id": f"alignedJC3:{row.get('triton_class')}:{cid}",
                "source_id": triton_uri,
                "target_id": jc3_uri,
                "type": "alignedWithJC3IEDM",
                "properties": {},
            }
        )


def _parse_join_blocks(text: str) -> dict[str, dict]:
    joins: dict[str, dict] = {}
    section = None
    key: str | None = None
    block: dict | None = None
    for line in text.split("\n"):
        if line.startswith("object_property_joins:"):
            section = "joins"
            continue
        if section != "joins":
            continue
        top = re.match(r"\s{2}([A-Za-z0-9_]+):\s*$", line)
        if top:
            if key and block:
                joins[key] = block
            key = top.group(1)
            block = {}
            continue
        m = re.match(r"\s{4}(\w+):\s*(.+)$", line)
        if m and block is not None:
            block[m[1]] = m[2].strip().strip('"')
        if line and not line.startswith(" ") and not line.startswith("object_property_joins"):
            if key and block:
                joins[key] = block
            section = None
    if key and block:
        joins[key] = block
    return joins


def main() -> int:
    kdm = json.loads(KDM.read_text(encoding="utf-8"))
    mapping = json.loads(MAPPING.read_text(encoding="utf-8"))
    baltic_onto = json.loads(BALTIC_ONTOLOGY.read_text(encoding="utf-8")) if BALTIC_ONTOLOGY.exists() else {}
    baltic_rules = json.loads(BALTIC_RULES.read_text(encoding="utf-8")) if BALTIC_RULES.exists() else {}
    r2rml_text = R2RML.read_text(encoding="utf-8") if R2RML.exists() else ""
    rules_text = RULES_YAML.read_text(encoding="utf-8") if RULES_YAML.exists() else ""

    nodes: list[dict] = []
    edges: list[dict] = []

    onto_id = NS
    nodes.append(
        {
            "id": onto_id,
            "type": "Ontology",
            "properties": {
                "uri": onto_id,
                "content": "Triton Baltic defense NATO-aligned KDM ontology",
                "source": "triton_build",
            },
        }
    )

    tables_seen: set[str] = set()

    def ensure_table(t: str, source: str) -> str:
        tables_seen.add(t)
        table_uri = f"urn:triton:defense:table:{t}"
        if not any(n["id"] == table_uri for n in nodes):
            nodes.append(
                {
                    "id": table_uri,
                    "type": "DatabaseTable",
                    "properties": {
                        "table_name": t,
                        "schema": "defense",
                        "content": t,
                        "source": source,
                    },
                }
            )
        return table_uri

    for cls in kdm.get("classes", []):
        cid = cls["class_id"]
        uri = f"{NS}{cid}"
        nodes.append(
            {
                "id": uri,
                "type": "OntologyClass",
                "properties": {
                    "uri": uri,
                    "label": cls.get("label") or cid,
                    "content": cls.get("label") or cid,
                    "ontology_uri": onto_id,
                    "source": "kdm_defense_classes",
                },
            }
        )
        edges.append(
            {
                "id": f"definedIn:{cid}",
                "source_id": uri,
                "target_id": onto_id,
                "type": "definedIn",
                "properties": {},
            }
        )
        for key in ("primary_table", "primary_view"):
            t = cls.get(key)
            if t:
                table_uri = ensure_table(t, "kdm_defense_classes")
                edges.append(
                    {
                        "id": f"mapsTo:{cid}:{t}",
                        "source_id": uri,
                        "target_id": table_uri,
                        "type": "mapsToPhysicalTable",
                        "properties": {"role": key},
                    }
                )
        for t in cls.get("primary_tables") or []:
            table_uri = ensure_table(t, "kdm_defense_classes")
            edges.append(
                {
                    "id": f"mapsTo:{cid}:{t}:multi",
                    "source_id": uri,
                    "target_id": table_uri,
                    "type": "mapsToPhysicalTable",
                    "properties": {"role": "primary_tables"},
                }
            )

    r2rml_map = _parse_yaml_tables(r2rml_text)
    for table, class_id in r2rml_map.items():
        class_uri = f"{NS}{class_id}"
        if not any(n["id"] == class_uri for n in nodes):
            nodes.append(
                {
                    "id": class_uri,
                    "type": "OntologyClass",
                    "properties": {
                        "uri": class_uri,
                        "label": class_id,
                        "content": class_id,
                        "ontology_uri": onto_id,
                        "source": "defense_r2rml_db_mapping",
                    },
                }
            )
        table_uri = ensure_table(table, "defense_r2rml_db_mapping")
        edges.append(
            {
                "id": f"r2rml:{class_id}:{table}",
                "source_id": class_uri,
                "target_id": table_uri,
                "type": "mapsToPhysicalTable",
                "properties": {"role": "r2rml"},
            }
        )

    for ent in mapping.get("semantic_entities", []):
        euri = ent.get("iri") or f"triton:{ent['entity_id']}"
        nodes.append(
            {
                "id": euri,
                "type": "SemanticEntity",
                "properties": {
                    "uri": euri,
                    "label": ent["entity_id"],
                    "content": ent["entity_id"],
                    "source": "baltic_trino_mapping",
                },
            }
        )
        for t in ent.get("tables", []):
            table = t["table"]
            table_uri = ensure_table(table, "baltic_trino_mapping")
            edges.append(
                {
                    "id": f"semantic:{ent['entity_id']}:{table}",
                    "source_id": euri,
                    "target_id": table_uri,
                    "type": "evidenceIn",
                    "properties": {"role": t.get("role")},
                }
            )

    for alert_key, alert in (baltic_onto.get("alert_types") or {}).items():
        iri = alert.get("iri") or f"triton:alert:{alert_key}"
        nodes.append(
            {
                "id": iri,
                "type": "AlertConcept",
                "properties": {
                    "uri": iri,
                    "label": alert.get("label") or alert_key,
                    "content": alert_key,
                    "source": "baltic_ontology",
                },
            }
        )
        edges.append(
            {
                "id": f"alertDefinedIn:{alert_key}",
                "source_id": iri,
                "target_id": onto_id,
                "type": "definedIn",
                "properties": {},
            }
        )

    for rule in baltic_rules.get("business_rules") or []:
        rid = rule.get("rule_id") or "BR-UNKNOWN"
        rule_uri = f"urn:triton:defense:rule:{rid}"
        nodes.append(
            {
                "id": rule_uri,
                "type": "BusinessRule",
                "properties": {
                    "uri": rule_uri,
                    "label": rule.get("title") or rid,
                    "content": rule.get("paraphrase", "")[:240],
                    "source": "baltic_business_rules.json",
                },
            }
        )
        for tid in rule.get("ontology_alert_types") or []:
            alert = (baltic_onto.get("alert_types") or {}).get(tid)
            if alert:
                edges.append(
                    {
                        "id": f"ruleApplies:{rid}:{tid}",
                        "source_id": rule_uri,
                        "target_id": alert.get("iri") or f"triton:alert:{tid}",
                        "type": "appliesToAlert",
                        "properties": {},
                    }
                )
        for table in (rule.get("trino_bindings") or {}).get("tables") or []:
            table_uri = ensure_table(table, "baltic_business_rules")
            edges.append(
                {
                    "id": f"ruleBinds:{rid}:{table}",
                    "source_id": rule_uri,
                    "target_id": table_uri,
                    "type": "bindsTable",
                    "properties": {},
                }
            )

    for fk in _parse_yaml_fk(r2rml_text):
        st, tt = fk.get("source_table"), fk.get("target_table")
        if st and tt:
            edges.append(
                {
                    "id": f"fk:{st}:{tt}",
                    "source_id": ensure_table(st, "foreign_key"),
                    "target_id": ensure_table(tt, "foreign_key"),
                    "type": fk.get("edge_type") or "foreignKey",
                    "properties": {
                        "source_column": fk.get("source_column"),
                        "target_column": fk.get("target_column"),
                    },
                }
            )

    for join_id, jb in _parse_join_blocks(rules_text).items():
        fc, tc = jb.get("from_class"), jb.get("to_class")
        if fc and tc:
            edges.append(
                {
                    "id": f"objProp:{join_id}",
                    "source_id": f"{NS}{fc}",
                    "target_id": f"{NS}{tc}",
                    "type": "objectPropertyJoin",
                    "properties": {
                        "join_id": join_id,
                        "from_table": jb.get("from_table"),
                        "to_table": jb.get("to_table"),
                    },
                }
            )

    if GLOSSARY.exists():
        glossary = json.loads(GLOSSARY.read_text(encoding="utf-8"))
        gloss_onto = f"{GLOSS_NS}Ontology"
        nodes.append(
            {
                "id": gloss_onto,
                "type": "Ontology",
                "properties": {
                    "uri": gloss_onto,
                    "label": glossary.get("source", {}).get("publication", "NATO AAP-06 Glossary"),
                    "content": "NATO standardized terminology (training showcase)",
                    "source": "nato_aap06_glossary.json",
                },
            }
        )
        for cat in glossary.get("categories") or []:
            cat_uri = f"{GLOSS_NS}Category/{cat['id']}"
            nodes.append(
                {
                    "id": cat_uri,
                    "type": "GlossaryCategory",
                    "properties": {
                        "uri": cat_uri,
                        "label": cat.get("label") or cat["id"],
                        "content": cat.get("label") or cat["id"],
                        "source": "nato_aap06_glossary.json",
                    },
                }
            )
            edges.append(
                {
                    "id": f"glossCat:{cat['id']}",
                    "source_id": cat_uri,
                    "target_id": gloss_onto,
                    "type": "definedIn",
                    "properties": {},
                }
            )
            for term in cat.get("terms") or []:
                tid = term["id"]
                term_uri = f"{GLOSS_NS}{tid}"
                nodes.append(
                    {
                        "id": term_uri,
                        "type": "NATOGlossaryTerm",
                        "properties": {
                            "uri": term_uri,
                            "label": term.get("label") or tid,
                            "content": (term.get("definition") or "")[:500],
                            "source": "nato_aap06_glossary.json",
                            "aliases": ", ".join((term.get("aliases") or [])[:12]),
                        },
                    }
                )
                edges.append(
                    {
                        "id": f"glossTermInCat:{tid}",
                        "source_id": term_uri,
                        "target_id": cat_uri,
                        "type": "inCategory",
                        "properties": {},
                    }
                )
                for cid in term.get("kdm_classes") or []:
                    class_uri = f"{NS}{cid}"
                    edges.append(
                        {
                            "id": f"glossMapsKdm:{tid}:{cid}",
                            "source_id": term_uri,
                            "target_id": class_uri,
                            "type": "mapsToKdmClass",
                            "properties": {"evidence": "curated_mapping"},
                        }
                    )
                for rid in term.get("business_rule_ids") or []:
                    rule_uri = f"urn:triton:defense:rule:{rid}"
                    edges.append(
                        {
                            "id": f"glossMapsRule:{tid}:{rid}",
                            "source_id": term_uri,
                            "target_id": rule_uri,
                            "type": "alignedWithBusinessRule",
                            "properties": {},
                        }
                    )

    if CATALOG.exists():
        catalog = json.loads(CATALOG.read_text(encoding="utf-8"))
        term_root = f"{TERM_NS}Root"
        nodes.append(
            {
                "id": term_root,
                "type": "TerminologyCatalogRoot",
                "properties": {
                    "uri": term_root,
                    "label": "NATO Terminology (NATOTerm ecosystem)",
                    "content": catalog.get("usage", ""),
                    "source": "nato_terminology_catalog.json",
                },
            }
        )
        pub_uris: dict[str, str] = {}
        for pub in catalog.get("publications") or []:
            pid = pub["id"]
            pub_uri = f"{TERM_NS}Publication/{pid}"
            pub_uris[pid] = pub_uri
            nodes.append(
                {
                    "id": pub_uri,
                    "type": "StandardPublication",
                    "properties": {
                        "uri": pub_uri,
                        "label": f"{pid}: {pub.get('title', '')}",
                        "content": pub.get("focus", ""),
                        "publication_type": pub.get("type"),
                        "source": "nato_terminology_catalog.json",
                    },
                }
            )
            edges.append(
                {
                    "id": f"pubInTermRoot:{pid}",
                    "source_id": pub_uri,
                    "target_id": term_root,
                    "type": "cataloguedUnder",
                    "properties": {},
                }
            )
        for pub in catalog.get("publications") or []:
            pid = pub["id"]
            if pub.get("implements_stanag") and pid in pub_uris:
                st = pub["implements_stanag"]
                if st in pub_uris:
                    edges.append(
                        {
                            "id": f"pubImplements:{pid}:{st}",
                            "source_id": pub_uris[pid],
                            "target_id": pub_uris[st],
                            "type": "implementsStanag",
                            "properties": {},
                        }
                    )
        for cat in catalog.get("catalogs") or []:
            cid = cat["id"]
            cat_uri = f"{TERM_NS}Catalog/{cid}"
            nodes.append(
                {
                    "id": cat_uri,
                    "type": "TerminologyDatabase",
                    "properties": {
                        "uri": cat_uri,
                        "label": cat.get("label") or cid,
                        "content": (cat.get("definition") or "")[:500],
                        "access_url": (cat.get("access") or [{}])[0].get("url", ""),
                        "source": "nato_terminology_catalog.json",
                    },
                }
            )
            edges.append(
                {
                    "id": f"termDbInRoot:{cid}",
                    "source_id": cat_uri,
                    "target_id": term_root,
                    "type": "definedIn",
                    "properties": {},
                }
            )
            for pid in cat.get("related_publications") or []:
                if pid in pub_uris:
                    edges.append(
                        {
                            "id": f"dbIndexesPub:{cid}:{pid}",
                            "source_id": cat_uri,
                            "target_id": pub_uris[pid],
                            "type": "indexesPublication",
                            "properties": {},
                        }
                    )
                elif pid.endswith("*"):
                    continue
        aap06_uri = pub_uris.get("AAP-06")
        if aap06_uri and GLOSSARY.exists():
            edges.append(
                {
                    "id": "repoBundleAap06",
                    "source_id": f"{GLOSS_NS}Ontology",
                    "target_id": aap06_uri,
                    "type": "materializedAs",
                    "properties": {"file": "nato_aap06_glossary.json"},
                }
            )
        for term in catalog.get("domain_terms") or []:
            tid = term["id"]
            term_uri = f"{TERM_NS}DomainTerm/{tid}"
            nodes.append(
                {
                    "id": term_uri,
                    "type": "NATOGlossaryTerm",
                    "properties": {
                        "uri": term_uri,
                        "label": term.get("label") or tid,
                        "content": (term.get("definition") or "")[:500],
                        "publication_id": term.get("publication_id"),
                        "source": "nato_terminology_catalog.json",
                    },
                }
            )
            pub_id = term.get("publication_id")
            if pub_id and pub_id in pub_uris:
                edges.append(
                    {
                        "id": f"domainTermPub:{tid}",
                        "source_id": term_uri,
                        "target_id": pub_uris[pub_id],
                        "type": "definedInPublication",
                        "properties": {},
                    }
                )
            for cid in term.get("kdm_classes") or []:
                edges.append(
                    {
                        "id": f"domainMapsKdm:{tid}:{cid}",
                        "source_id": term_uri,
                        "target_id": f"{NS}{cid}",
                        "type": "mapsToKdmClass",
                        "properties": {},
                    }
                )

    # JC3IEDM (DISO) bridge — full class index is in data/jc3iedm_class_index.json.
    if JC3_INDEX.exists() and JC3_BRIDGE.exists():
        idx = json.loads(JC3_INDEX.read_text(encoding="utf-8"))
        by_id = {c["id"]: c for c in idx.get("classes") or []}
        jc3_onto = "urn:triton:ontology:jc3iedm"
        if not any(n["id"] == jc3_onto for n in nodes):
            nodes.append(
                {
                    "id": jc3_onto,
                    "type": "ExternalOntology",
                    "properties": {
                        "uri": JC3_NS,
                        "label": "JC3IEDM 3.0 (DISO information_exchange)",
                        "class_count": (idx.get("stats") or {}).get("class_count"),
                        "source": "diso/PROVENANCE.md",
                    },
                }
            )
        bridge_text = JC3_BRIDGE.read_text(encoding="utf-8")
        current: dict | None = None
        for line in bridge_text.split("\n"):
            m = re.match(r"\s*-\s*triton_class:\s*(.+)$", line)
            if m:
                if current:
                    _emit_jc3_bridge_edge(current, nodes, edges, by_id, jc3_onto)
                current = {"triton_class": m.group(1).strip()}
                continue
            j = re.match(r"\s*jc3iedm_class:\s*(.+)$", line)
            if j and current:
                key = "jc3iedm_class" if "jc3iedm_class" not in current else "jc3iedm_secondary"
                current[key] = j.group(1).strip()
        if current:
            _emit_jc3_bridge_edge(current, nodes, edges, by_id, jc3_onto)

    payload = {
        "graph_id": str(uuid.uuid4()),
        "nodes": nodes,
        "edges": edges,
        "links": [],
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Wrote {len(nodes)} nodes, {len(edges)} edges → {OUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())