#!/usr/bin/env python3
"""Parse DISO JC3IEDM.owl → compact JSON index for Triton UI / agents."""

from __future__ import annotations

import json
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

ONTOLOGY_DIR = Path(__file__).resolve().parent
OWL = ONTOLOGY_DIR / "diso" / "information-exchange" / "JC3IEDM.owl"
OUT_INDEX = ONTOLOGY_DIR / "data" / "jc3iedm_class_index.json"
OUT_STATS = ONTOLOGY_DIR / "data" / "jc3iedm_stats.json"

NS = {
    "rdf": "http://www.w3.org/1999/02/22-rdf-syntax-ns#",
    "rdfs": "http://www.w3.org/2000/01/rdf-schema#",
    "owl": "http://www.w3.org/2002/07/owl#",
}


def _local_id(ref: str | None, default_base: str) -> str | None:
    if not ref:
        return None
    if ref.startswith("#"):
        return ref[1:]
    if "#" in ref:
        return ref.split("#", 1)[1]
    if ref.endswith("/"):
        return None
    return ref


def parse_jc3iedm_classes(owl_path: Path) -> list[dict]:
    raw = owl_path.read_text(encoding="utf-8", errors="replace")
    # Protege/DISO fix (Dec 2025): remove broken XML comment block after first </owl:Ontology>.
    raw = re.sub(
        r"(</owl:Ontology>)\s*<!-- DH:.*?-->\s*",
        r"\1\n",
        raw,
        count=1,
        flags=re.DOTALL,
    )
    root = ET.fromstring(raw)
    base = root.attrib.get("{http://www.w3.org/XML/1998/namespace}base") or root.attrib.get("base") or ""

    classes: list[dict] = []
    for elem in root.findall(".//owl:Class", NS):
        class_id = elem.attrib.get(f"{{{NS['rdf']}}}ID")
        if not class_id:
            about = elem.attrib.get(f"{{{NS['rdf']}}}about")
            class_id = _local_id(about, base)
        if not class_id:
            continue

        label_el = elem.find("rdfs:label", NS)
        label = (label_el.text or class_id).strip() if label_el is not None and label_el.text else class_id

        comment_el = elem.find("rdfs:comment", NS)
        comment = ""
        if comment_el is not None and comment_el.text:
            comment = comment_el.text.strip().replace("\n", " ")[:500]

        parent_el = elem.find("rdfs:subClassOf", NS)
        parent = None
        if parent_el is not None:
            parent = parent_el.attrib.get(f"{{{NS['rdf']}}}resource") or parent_el.attrib.get("resource")
            parent = _local_id(parent, base)

        iri = f"{base.rstrip('#')}#{class_id}" if base else f"jc3:{class_id}"
        classes.append(
            {
                "id": class_id,
                "label": label,
                "parent_id": parent,
                "comment": comment,
                "iri": iri,
            }
        )

    classes.sort(key=lambda c: c["id"])
    return classes


def main() -> int:
    if not OWL.is_file():
        print(f"Missing {OWL} — extract from Zenodo DISO (see diso/PROVENANCE.md)", file=sys.stderr)
        return 1

    classes = parse_jc3iedm_classes(OWL)
    parents = sum(1 for c in classes if c.get("parent_id"))
    stats = {
        "class_count": len(classes),
        "with_parent": parents,
        "root_count": len(classes) - parents,
        "owl_path": str(OWL.relative_to(ONTOLOGY_DIR.parents[1])),
        "source": "DISO Zenodo 10.5281/zenodo.20059506",
        "ontology_iri": "http://vistology.com/ont/2006/JC3IEDM3.0/JC3IEDM.owl",
    }

    OUT_INDEX.parent.mkdir(parents=True, exist_ok=True)
    OUT_INDEX.write_text(
        json.dumps(
            {
                "schema": "triton-jc3iedm-index/1",
                "stats": stats,
                "classes": classes,
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    OUT_STATS.write_text(json.dumps(stats, indent=2), encoding="utf-8")
    print(f"Wrote {len(classes)} classes → {OUT_INDEX}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())