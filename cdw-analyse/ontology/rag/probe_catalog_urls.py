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
    ("BSI-Lagebericht-2024", "https://www.bsi.bund.de/SharedDocs/Downloads/DE/BSI/Publikationen/Lageberichte/Lagebericht2024.pdf?__blob=publicationFile&v=5", "zivilschutz"),
    # Hugging Face / Zenodo (metadata or sample — not full TB AIS ingest)
    ("HF-envship-readme", "https://huggingface.co/datasets/mark000071/envship_v2_datasets/resolve/main/README.md", "hf_reference"),
    ("HF-ais-metadata", "https://huggingface.co/api/datasets/mark000071/envship_v2_datasets", "hf_reference"),
    ("Zenodo-CMRE-AIS-sample", "https://zenodo.org/records/5034707/files/AIS.csv?download=1", "zenodo_structured"),
    # Expansion 2026-12 — additional TRITON-relevant public sources
    ("NATO-MARCOM-at-a-glance-2025", "https://mc.nato.int/resources/site1/General/at-a-glance/20250724_NU_MC_N10_Welcome_To_Marcom_digital.pdf", "nato_maritime"),
    ("NATO-ACT-TFX-Baltic", "https://www.act.nato.int/wp-content/uploads/2026/10/beacon-projects_tfx-b_v3.pdf", "nato_maritime"),
    ("NATO-PA-CMI-undersea-2023", "https://www.nato-pa.int/download-file?filename=%2Fsites%2Fdefault%2Ffiles%2F2023-04%2F032+STC+23+E+-+CRITICAL+MARITIME+INFRASTRUCTURE+-+FRIDBERTSSON+REPORT.pdf", "nato_maritime"),
    ("FIN-Gov-Defence-Report-2024-EN", "https://julkaisut.valtioneuvosto.fi/server/api/core/bitstreams/277ab3c9-ebfe-40a7-89af-4a2faa60c042/content", "gov_strategy"),
    ("EEAS-Strategic-Compass-progress-2024", "https://www.eeas.europa.eu/sites/default/files/documents/2024/StrategicCompass_2ndYear_Report_0.pdf", "eu_strategy"),
    ("EEAS-Strategic-Compass-progress-2026", "https://www.eeas.europa.eu/sites/default/files/2026/documents/2026-05-StrategicCompass_4th-Year_Report_V2.pdf", "eu_strategy"),
    ("DE-NSS-2023", "https://www.nationalesicherheitsstrategie.de/Sicherheitsstrategie-DE.pdf", "de_strategy"),
    ("DE-VPR-BMVg-2023", "https://www.publikationen-bundesregierung.de/resource/blob/2277952/2285444/1718a350b46d537d63896241123ea26f/verteidigungspolitische-richtlinien-2023-download-bmvg-data.pdf?download=1", "de_strategy"),
    ("FRONTEX-ARA-2024-2025", "https://www.eumylaw.eu/wp-content/uploads/go-x/u/373907ab-16f8-4170-8f9f-50b47a53d6b4/Annual_Risk_Analysis_2024-2025.pdf", "eu_border"),
    ("DIIS-NB8-undersea-CUI", "https://www.diis.dk/files/media/document/the-nordicbaltic-eight-institute-series-of-topical-briefs-4.2026.pdf", "think_tank"),
    ("FR-RM-not-NATO-lake-2025", "https://www.defense.gouv.fr/sites/default/files/cesm/20250526_RM_03_MerBaltique.pdf", "think_tank"),
    ("IMO-ISPS-Code-2021", "https://www.imo.org/en/OurWork/Security/Guide_to_Maritime_Security/Documents/ISPS%20Code%202021%20English%20Edition%20-%20new%20ISBN%20(Website).pdf", "imo_civilian"),
    ("HF-baltic-ais-grep", "https://huggingface.co/api/datasets?search=baltic+AIS", "hf_reference"),
    # NATO STO / IFRI / RAND / university (2026-12 batch)
    ("NATO-STO-book-abstracts-2025", "https://www.sto.nato.int/wp-content/uploads/nato-book-of-abstracts-v3-0-2026-03-04.pdf", "nato_sto"),
    ("NATO-STO-NURC-SR-404", "https://www.sto.nato.int/publications/CMRE%20Technical%20Reports/NURC-SR-404/SR-404.pdf", "nato_sto"),
    ("NATO-STO-fleet-UAV-IR", "https://www.sto.nato.int/publications/STO%20Meeting%20Proceedings/RTO-MP-SET-092/MP-SET-092-30.pdf", "nato_sto"),
    ("IFRI-baltic-challenges-2023", "https://www.ifri.org/sites/default/files/migrated_files/documents/atoms/files/ifri_baev_russia_challenges_baltic_2023.pdf", "think_tank"),
    ("IFRI-deterrence-high-north-2024", "https://www.ifri.org/sites/default/files/migrated_files/documents/atoms/files/ifri_sorenson_deterrence_high_north_2024.pdf", "think_tank"),
    ("IFRI-northern-europe-2018", "https://www.ifri.org/sites/default/files/migrated_files/documents/atoms/files/rnv_111_kunz_northern_europe_strategic_challenge_from_russia_2018.pdf", "think_tank"),
    ("IFRI-return-to-east-2024", "https://www.ifri.org/sites/default/files/2024-10/ifri_tenenbaum_zima_return_to_the_east_2024_0.pdf", "think_tank"),
    ("RAND-baltic-naval-PEA2111", "https://www.rand.org/content/dam/rand/pubs/perspectives/PEA2100/PEA2111-1/RAND_PEA2111-1.pdf", "university_think"),
    ("RAND-RR2779-baltic-resilience", "https://www.rand.org/content/dam/rand/pubs/research_reports/RR2700/RR2779/RAND_RR2779.pdf", "university_think"),
    ("RAND-RR2402-force-imbalance", "https://www.rand.org/content/dam/rand/pubs/research_reports/RR2400/RR2402/RAND_RR2402.pdf", "university_think"),
    ("ISPK-pb20-maritime-CUI", "https://www.ispk.uni-kiel.de/en/publications/ispk-policy-briefs/ispk_pb20_piekarski.pdf", "university"),
    ("ISPK-pb19-baltic-war", "https://www.ispk.uni-kiel.de/en/publications/ispk-policy-briefs/ispk_pb19_pawlak.pdf", "university"),
    ("ISPK-kiel-conf-2015-baltic", "https://www.ispk.uni-kiel.de/en/publications_old/proceedings/Proceedings%20Kiel%20Conference%202015%20online.pdf", "university"),
    ("ISPK-KISS22-naval-2040", "https://kielseapowerseries.com/files/ispk/content/KISS22/Report22_online.pdf", "university"),
    ("CEPA-close-to-wind-ES-2021", "https://cepa.org/wp-content/uploads/2021/09/CEPA-Close-to-the-Wind-ES-v7_web-1.pdf", "think_tank"),
    ("CEPA-coming-storm-2015", "https://cepa.org/cepa_files/2015-CEPA-report-The_Coming_Storm.pdf", "think_tank"),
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