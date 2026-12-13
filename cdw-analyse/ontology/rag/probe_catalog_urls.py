#!/usr/bin/env python3
"""Probe candidate RAG catalog URLs (GET sample) and write JSON results."""
from __future__ import annotations

import json
import ssl
import sys
import time
import urllib.request
from pathlib import Path

UA = "TritonRagCatalogProbe/1.0"
OUT = Path(__file__).resolve().parent / "catalog_probe_results.json"

# (id, url, category)
CANDIDATES: list[tuple[str, str, str]] = [
    # Tier A (cross-check)
    ("TIER-A-HELCOM-BSEP152", "https://helcom.fi/wp-content/uploads/2019/08/BSEP152.pdf", "helcom"),
    # Think tanks / strategy
    ("SWP-2023C09-Baltic", "https://www.swp-berlin.org/publications/products/comments/2023C09_GeopoliticsBalticSeaRegion_Web.pdf", "think_tank"),
    ("SWP-2024S08-CUI", "https://www.swp-berlin.org/publications/products/studien/2024S08_spionage_sabotage_europas_kuesten.pdf", "think_tank"),
    ("SWP-2025C37-Ladoga", "https://www.swp-berlin.org/publications/products/comments/2025C37_russia_lake_ladoga.pdf", "think_tank"),
    ("DIIS-2025-05-Baltic", "https://pure.diis.dk/ws/files/27199451/Strengthening_security_the_Baltic_Sea_region_DIIS_Report_2025_05.pdf", "think_tank"),
    ("CHATHAM-what-deters-russia", "https://www.chathamhouse.org/sites/default/files/2021-10/21-09-23-what-deters-russia-giles.pdf", "think_tank"),
    ("RUSI-maritime-MDA", "https://static.rusi.org/maritime-domain-awareness-policy-brief-web.pdf", "think_tank"),
  # EU / NATO strategy (public)
    ("NATO-Strategic-Concept-2022", "https://www.nato.int/content/dam/nato/webready/documents/publications-and-reports/strategic-concepts/2022/290622-strategic-concept.pdf", "nato_strategy"),
    ("EU-Strategic-Compass-2022", "https://www.eeas.europa.eu/sites/default/files/documents/strategic_compass_en3_web.pdf", "eu_strategy"),
    ("EU-JOIN-2023-8-EUMSS", "https://oceans-and-fisheries.ec.europa.eu/system/files/2023-03/join-2023-8_en.pdf", "eu_strategy"),
    ("EU-Council-EUMSS-2023", "https://www.consilium.europa.eu/media/67499/st14280-en23.pdf", "eu_strategy"),
    ("EEAS-EUMSS-2014-pdf", "https://www.eeas.europa.eu/sites/default/files/eu_maritime_security_strategy.pdf", "eu_strategy"),
    # Maritime safety / environment (civilian)
    ("EMSA-EMSAFE-2025", "https://www.emsa.europa.eu/publications/download/8398/5596/23.html", "maritime_civilian"),
    ("EMSA-EMSAFE-2022", "https://emsa.europa.eu/publications/download/7207/4735/23.html", "maritime_civilian"),
    # Civil protection / cyber Lage (DE)
    ("BBK-lagebild-kritis", "https://www.bbk.bund.de/SharedDocs/Downloads/DE/Mediathek/Publikationen/Kritische-Infrastrukturen/lagebericht-kritis-2023.pdf", "zivilschutz"),
    ("BBK-PiB-risiko", "https://www.bbk.bund.de/SharedDocs/Downloads/DE/Mediathek/Publikationen/PiB/PiB-22-10-jahre-risikoanalyse.pdf", "zivilschutz"),
    ("BSI-Lagebericht-2024", "https://www.bsi.bund.de/SharedDocs/Downloads/DE/BSI/Publikationen/Lageberichte/BSI-Lagebericht-2024.pdf", "zivilschutz"),
    # Hugging Face / Zenodo (metadata or sample — not full TB AIS ingest)
    ("HF-envship-readme", "https://huggingface.co/datasets/mark000071/envship_v2_datasets/resolve/main/README.md", "hf_reference"),
    ("HF-ais-metadata", "https://huggingface.co/api/datasets/mark000071/envship_v2_datasets", "hf_reference"),
    ("Zenodo-CMRE-AIS-sample", "https://zenodo.org/records/5034707/files/AIS.csv?download=1", "zenodo_structured"),
]


def probe(url: str, ctx: ssl.SSLContext) -> dict:
    t0 = time.time()
    head = b""
    try:
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        with urllib.request.urlopen(req, context=ctx, timeout=45) as r:
            head = r.read(65536)
            cl = r.headers.get("Content-Length")
            return {
                "ok": 200 <= r.status < 400,
                "status": r.status,
                "content_type": r.headers.get("Content-Type", ""),
                "bytes_read": len(head),
                "content_length": int(cl) if cl and str(cl).isdigit() else None,
                "pdf_magic": head[:4] == b"%PDF",
                "ms": round((time.time() - t0) * 1000),
            }
    except Exception as e:
        return {
            "ok": False,
            "error": str(e)[:200],
            "pdf_magic": head[:4] == b"%PDF",
            "ms": round((time.time() - t0) * 1000),
        }


def main() -> int:
    ctx = ssl.create_default_context()
    probed_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    out: list[dict] = []
    for label, url, category in CANDIDATES:
        r = probe(url, ctx)
        r["id"] = label
        r["url"] = url
        r["category"] = category
        out.append(r)
        flag = "OK" if r.get("ok") else "FAIL"
        print(
            f"{flag}\t{label}\t{r.get('status', r.get('error', ''))}\t"
            f"{r.get('bytes_read', '')}/{r.get('content_length', '?')}\t{r.get('content_type', '')[:50]}"
        )
    payload = {"probed_at_utc": probed_at, "agent": UA, "results": out}
    OUT.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(f"Wrote {OUT}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())