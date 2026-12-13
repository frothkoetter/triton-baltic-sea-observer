# Öffentliche Quellen für TRITON / TTYD-RAG (Erweiterungskatalog)

Stand der **Erreichbarkeitsprüfung:** 13.12.2026 (Europe/Berlin), ausgeführt vom Cloud-Agent (`TritonRagCatalogProbe/1.0`). Rohdaten: [`catalog_probe_results.json`](../cdw-analyse/ontology/rag/catalog_probe_results.json).

## Zweck und Abgrenzung

Dieses Dokument ergänzt **Tier A** im NiFi-Manifest [`sources.manifest.json`](../cdw-analyse/ontology/rag/sources.manifest.json) (NATO/STANAG/UNCLOS, Repo-JSON) um **weitere öffentliche Texte** für den Baltic-Sea-/Maritime-Use-Case TRITON:

| Spur | Inhalt | RAG-Ingest |
|------|--------|------------|
| **Doctrine / Lage** | NATO, EU, Think Tanks, Zivilschutz/Cyber-Lage | Ja (PDF/HTML → Chunk → Embedding) |
| **Maritime zivil** | HELCOM, EMSA | Ja (SAR, Sicherheit, Umwelt; kein Kriegsrecht) |
| **HF / Zenodo / AIS** | Schiffsdaten, Dataset Cards | **Nein** als Volltext-RAG; nur Metadaten/README oder strukturierte Pipelines |

Lizenzen und Klassifizierung vor Produktions-Ingest prüfen. Für blockierte URLs gilt [`STAGING.md`](../cdw-analyse/ontology/rag/STAGING.md) (S3 + `sha256`).

## Schätzung Embeddings / Chunks

Heuristik (wie in `VORSCHLAG_TTYD_NATO_RAG.md`):

- Chunk-Ziel **~600 Tokens**, Fließtext **~1,5 Chunks pro PDF-Seite**
- Wo Seitenzahl per Download ermittelt wurde, ist `chunks_est ≈ pages × 1.5` (gerundet)
- Grobe Bytes-Schätzung ohne Seiten: `chunks_est ≈ bytes / 35 000` (nur Orientierung)

| Paket | Dokumente (Auswahl) | Seiten (≈) | Chunks (≈) | Bytes (≈) |
|-------|---------------------|------------|------------|-----------|
| **Tier A** (Manifest) | AJP-3.10.2, ATP-02.1, MC362, UNCLOS, AAP-06, Rules, … | — | **8 000–15 000** | variabel |
| **Tier B „Baltic pack“** | HELCOM, SWP×3, DIIS, EU JOIN+EUMSS-Kontext, NATO SC, EMSAFE 2025 | ~350 | **~550** | ~20 MB |
| **Tier B optional groß** | EMSAFE 2022 Vollbericht | **286** | **~430** | **~12 MB** |
| **Tier B Think Tank Extra** | Chatham „What deters Russia“, EU Strategic Compass | **137** | **~205** | ~4,7 MB |
| **HF/Zenodo** | README + API-Metadaten | — | **< 50** | < 1 MB |

**Summe erweitert (Tier A + Baltic pack + optional EMSAFE 2022 + Think-Tank-Extra):** grob **9 000–16 000** Chunks — vor allem durch Tier-A-STANAG-PDFs dominiert, nicht durch Think Tanks.

## Ergebnis Online-Probe (Kurz)

| ID | Kategorie | HTTP | PDF? | Größe (Content-Length oder Voll-Download) |
|----|-----------|------|------|---------------------------------------------|
| HELCOM BSEP152 | Umwelt/Ostsee | 200 | ja | 13,0 MB |
| SWP 2023C09, 2024S08, 2025C37 | Think Tank DE | 200 | ja | 0,2–0,7 MB |
| DIIS Report 2025/05 | Think Tank DK | 200 | ja | ~1,2 MB (Publisher-PDF; **AES-verschlüsselt**, für NiFi ggf. Entschlüsselung/Staging) |
| Chatham „What deters Russia“ | Think Tank UK | 200 | ja | ~1,4 MB |
| RUSI Maritime MDA Brief | Think Tank UK | **403** | — | Staging / manueller Download |
| NATO Strategic Concept 2022 | NATO Strategie | 200 | ja | 212 KiB, **13** Seiten |
| EU Strategic Compass 2022 | EU Strategie | 200 | ja | 3,2 MiB, **64** Seiten |
| JOIN(2023)8 EUMSS-Update | EU Maritim | 200 | ja | 443 KiB, **16** Seiten |
| Council `st14280-en23` | EU Rat | **403** | — | Von CDP-Egress oft blockiert → S3 |
| EEAS EUMSS 2014 PDF (Legacy-URL) | EU | **404** | — | Aktuelle Fassung über EC/Oceans-Portal |
| EMSAFE 2025 (Download-Handler) | EMSA | 200 | ja | ~2,1 MiB, **24** Seiten (Fakten-/Kurzfassung; siehe EMSA-Seite zu „FULL REPORT“) |
| EMSAFE 2022 | EMSA | 200 | ja | ~12 MiB, **286** Seiten |
| BBK KRITIS-Lagebericht (getestete URL) | Zivilschutz | **404** | — | URL auf bbk.bund.de aktualisieren |
| BBK PiB Risikoanalyse (getestete URL) | Zivilschutz | 200 | **HTML** | Kein direktes PDF — Landing Page scrapen oder neue PDF-URL |
| BSI Lagebericht 2024 (direkter PDF-Link) | Cyber-Lage | **404** | — | BSI liefert oft Redirect/`__blob`-Links → Manifest mit finalem PDF pinnen |
| HF `envship_v2_datasets` README | HF Referenz | 200 | nein | 12 KiB Markdown |
| HF Dataset API | HF Referenz | 200 | JSON | Metadaten ~635 KiB |
| Zenodo CMRE AIS (Legacy record) | Daten | **404** | — | Datensatz-ID/URL prüfen; **nicht** als Doctrine-RAG |

## Empfohlene Tier-B-Einträge (RAG-tauglich)

Details und `source_id` für optionales Manifest [`sources.catalog.tier-b.json`](../cdw-analyse/ontology/rag/sources.catalog.tier-b.json).

### Ostsee / Maritime Domain Awareness (zivil + policy)

1. **HELCOM BSEP152** — transnationale maritime Bewertung Ostsee (256 Seiten, ~384 Chunks).  
2. **EMSA EMSAFE 2022** — EU-Maritimsicherheit, Unfälle, Verkehr 2019–2023 (~429 Chunks); für TRITON-Lage/SAR-Brücke zu AIS-Regeln.  
3. **EMSA EMSAFE 2025** — aktueller Kurzbericht (~36 Chunks); ergänzend, nicht Ersatz für 2022.  
4. **EU JOIN(2023)8** — EUMSS-Update, Hybrid/Unterseekabel/Baltic Sea basin (~24 Chunks).

### Strategie: NATO, EU, Regierungen (öffentlich)

5. **NATO Strategic Concept 2022** — 360°-Abschreckung, Resilienz (~20 Chunks).  
6. **EU Strategic Compass 2022** — gemeinsame europäische Sicherheits- und Verteidigungspolitik (~96 Chunks).  
7. **Französisches Marine-/CESM-Paper „Not a NATO lake“** (SIPRI-Autorin) — unter `defense.gouv.fr` verlinkt; **von diesem Agent-VM liefert die URL HTML**, PDF manuell oder via Staging prüfen (~10–20 Seiten erwartet).

### Think Tanks (nicht-militärische Analyse, Baltic-relevant)

| Quelle | Dokument | Seiten | Chunks | TRITON-Bezug |
|--------|----------|--------|--------|--------------|
| **SWP Berlin** | Geopolitik Ostseeraum (2023C09) | 8 | 12 | Regionalstrategie |
| **SWP Berlin** | Spionage/Sabotage Küsten / CUI (2024S08) | 29 | 44 | Pipeline/Unterseekabel, Hybrid |
| **SWP Berlin** | Ladoga / Regionalrisiko (2025C37) | klein | ~8 | Ostseenumfeld |
| **DIIS** | Northern Horizon: Baltic security (2025/05) | **70** (Publisher) | **~105** | FIN/SWE/DK/DE, NATO-Ostsee |
| **Chatham House** | What deters Russia | 73 | 110 | eFP, Baltic, Abschreckung |
| **RUSI** | Maritime domain awareness brief | — | — | **403** — S3-Staging |

Weitere **HTML-only** Expertenkommentare (Chatham Baltic/NATO-lake, SWP Online) sind für RAG über **InvokeHTTP + ExtractHTML** möglich, aber separat zu chunken (geringe Seiten-Tiefe, hoher Pflegeaufwand).

### Zivilschutz / nationale Lage (DE)

- **BBK:** Risikoanalyse, Lagebild KRITIS, Bevölkerungsschutz — öffentlich auf bbk.bund.de; **stabile PDF-URLs** vor Ingest aus Mediathek ziehen (mehrere getestete Deep-Links 404/HTML).  
- **BSI:** Lagebericht Cyber — jährlich; Download über Publikationsseite mit `__blob=publicationFile` (nicht Hotlink-fest).  
- **Bundeswehr / Weißbuch:** strategische Grundsätze auf bundeswehr.de; für RAG wie Think-Tank-PDFs behandeln.

Für TRITON eignen sich v. a. Passagen zu **kritischen Infrastrukturen, Unterseekabeln, Krisenmanagement und Zivil-Militär-Schnittstelle** — Verknüpfung mit Business Rules (`BR-CUI-PIPE-*`, OPSEC-AIS) im Manifest.

## Hugging Face und nicht-militärische Datenquellen

| Dataset / API | Größe (HF) | Embeddings? | Nutzung TRITON |
|---------------|------------|-------------|----------------|
| [`mark000071/envship_v2_datasets`](https://huggingface.co/datasets/mark000071/envship_v2_datasets) | README ~12 KiB; Gesamt **GB-TB** AIS-Slices | **Nur README/API ~10–30 Chunks** | Kontext für ML/AIS-Pipelines, **nicht** TTYD-Doctrine |
| HF API Metadaten | ~650 KiB JSON | optional klein | Lizenz, Splits, Spaltenbeschreibung |
| **UCI / NOAA / EMSA** Roh-AIS | sehr groß | nein (strukturiert) | Trino/Iceberg/MAP, nicht Vector-RAG |
| **Zenodo / CMRE** AIS | Record 5034707 **nicht erreichbar** (404) | — | Bei Bedarf neue Record-ID; CSV ≠ RAG-Doctrine |

Empfehlung: In TTYD **zwei Indizes** oder Metafeld `content_class`: `doctrine` vs `dataset_card` vs `structured_ais`.

## Blockierte oder fragile URLs (wie Tier A)

| Quelle | Problem | Mitigation |
|--------|---------|------------|
| `shipping.nato.int` (ATP-02.1) | 403 | S3 bereits im Manifest |
| NATO Archives MC362 | HTML statt PDF | S3 |
| `consilium.europa.eu` Rat-PDF | 403 | S3 / EU Open Data Portal |
| RUSI `static.rusi.org` | 403 | manuell / institutioneller Egress |
| BBK/BSI Deep-Links | 404 / Redirect | URL aus Mediathek-UI, dann sha256 pinnen |

## Nächste Schritte (Ingest)

1. Gewünschte Tier-B-IDs in NiFi-Manifest oder separates `sources.catalog.tier-b.json` einlesen.  
2. `python3 cdw-analyse/ontology/rag/probe_catalog_urls.py` nach URL-Updates erneut ausführen.  
3. Große PDFs (EMSAFE 2022, HELCOM) in OpenSearch Semantic Search mit gleichem Mapping wie [`triton_ttyd_nato_rag_index.json`](../nifi-flow/opensearch/triton_ttyd_nato_rag_index.json).  
4. Evals in [`ttyd-rag-citations.json`](../cdw-analyse/ontology/rag/evals/ttyd-rag-citations.json) um 3–5 Baltic/EMSAFE-Fragen erweitern.

Siehe auch: [`VORSCHLAG_TTYD_NATO_RAG.md`](./VORSCHLAG_TTYD_NATO_RAG.md), PR **#331** (Manifest/NiFi), PR **#332** (TTYD-Suche).