# Vorschlag: TTYD RAG-Schicht für NATO-/STANAG-Dokumente (neben OWL/KG)

Stand: Dezember 2026 · TRITON Baltic Sea Observer · Training / NATO UNCLASSIFIED

Verwandt: [`IMPLEMENTIERUNGSPLAN_ONTOLOGY_AGENTIC_TTYD.md`](./IMPLEMENTIERUNGSPLAN_ONTOLOGY_AGENTIC_TTYD.md) · [`ONTOLOGY_BUSINESS_RULES.md`](./ONTOLOGY_BUSINESS_RULES.md) · [`AGENT_SEMANTICA_KG.md`](./AGENT_SEMANTICA_KG.md) · [`cdw-analyse/ontology/README.md`](../cdw-analyse/ontology/README.md) · [`cai-rag/`](../cai-rag/)

---

## 1. Ausgangslage

**Talk to Your Data (TTYD)** heute:

| Schicht | Inhalt | Stärke | Lücke |
|--------|--------|--------|--------|
| **KDM + Golden Examples** | `kdm_defense_classes.json` | deterministisches SQL-Mapping | kein Fließtext aus Doctrine |
| **Semantica KG** | Ontologie-Knoten, Trino-Tabellen, Kanten | Struktur, Evidence-SQL | schlecht für „Was sagt NATO zu …?“ |
| **JC3IEDM / DISO** | `JC3IEDM.owl` + Index (~2930 Klassen) | C2-Datenmodell, Physical Map | OWL ≠ lesbare Policy; 2,2 MB RDF schlecht als Voll-RAG |
| **Business Rules** | `baltic_business_rules.json` (Paraphrase + URLs) | COA/OPSEC-Verknüpfung | nur ~6 Regeln, kein Volltext |
| **AAP-06 / NATOTerm-Metadaten** | `nato_aap06_glossary.json`, `nato_terminology_catalog.json` | Begriffe → KDM | kein Absatz-Kontext aus APs/AJPs |
| **Trino live** | `agent-ttyd-pipeline.js` | Fakten aus `iceberg.defense` | keine Dokument-Zitate |

**Ziel:** **Retrieval-Augmented Generation (RAG)** ergänzt OWL/KG — nicht ersetzt. Nutzerfragen wie „NCAGS und AIS in der Ostsee“, „OPSEC bei Dark Vessel“, „ROE-Warnung Showcase“ erhalten **zitierte Absätze** aus freigegebenen NATO-/UN-Quellen; SQL und KG bleiben für **Evidence**.

---

## 2. Zielbild Pipeline (NiFi Ingest)

**Ingest, Chunking, Embeddings und Schreiben in die Vektordatenbank laufen in Cloudera Data Flow / NiFi** (Process Group `NatoDoctrineRAG`). Git/CI hält nur das **Quellenmanifest** und Schema-Validierung; kein paralleles Offline-Python als Produktionspfad im Showcase.

Detail-Flow: [`nifi-processors/docs/NATO_RAG_NIFI.md`](../nifi-processors/docs/NATO_RAG_NIFI.md)

```mermaid
flowchart LR
  subgraph ingest [NiFi DF NatoDoctrineRAG]
    MAN[Manifest / ListS3]
    HTTP[InvokeHTTP Fetch PDF]
    S3[PutCDPObjectStore raw]
    PART[PartitionPdf ChunkData]
    NRE[NatoRagChunkExtract JSON]
    EMB[EmbedData]
    PUT[PutOpenSearchVector]
    CSS[(Cloudera Semantic Search)]
    MAN --> HTTP --> S3
    HTTP --> PART --> EMB
    NRE --> EMB
    EMB --> PUT --> CSS
  end

  subgraph ttyd [TTYD Laufzeit]
    Q[NL-Frage]
    MAP[Mapper KDM/Intent]
    RET[RAG Retrieve top-k]
    SQL[SQL Executor]
    SYN[Synthesizer + Zitate]
    Q --> MAP
    Q --> RET
    MAP --> SQL
    RET --> SYN
    SQL --> SYN
  end

  CSS --> RET
```

**Prinzipien (Showcase):**

1. **Ontology-first bleibt** — RAG liefert **Kontext und Zitate**, nicht Tabellen/Joins.
2. **Jeder Chunk** trägt `source_id`, `publication`, `page_or_section`, `classification_max`, optional `kdm_classes[]`, `business_rule_ids[]`, `region_tags[]` (z. B. `baltic`, `maritime`).
3. **Kein RAG-only-SQL** — retrieved Text darf keine freien `SELECT` vorschlagen, die nicht im Allowlist-Pfad sind.
4. **Hybride Antwort** in UI (bestehende Schritte 1–3): Mapper → SQL → Synthesizer **+** Panel „NATO/STANAG-Quellen (RAG)“ mit Chunk-Snippets und Deep-Link zur PDF-Seite.

**Technische Anker im Repo:**

- **NiFi:** `NatoRagChunkExtract.py` + `nato_rag_engine.py`, Schema `nato_rag_chunk.avsc` → [`NATO_RAG_NIFI.md`](../nifi-processors/docs/NATO_RAG_NIFI.md).
- Manifest (Git): `cdw-analyse/ontology/rag/sources.manifest.json` — von NiFi `GenerateFlowFile` / `ListS3` gelesen.
- API (Laufzeit): `GET /api/agents/ttyd/rag/search` gegen **Semantic Search** (OpenSearch k-NN); NiFi nur Ingest ([`NATO_RAG_CDF_FLOW.md`](../nifi-flow/NATO_RAG_CDF_FLOW.md)).
- Wiederverwendung: `scoreKdmFromNatoGlossary()`, `baltic_business_rules.nato_public_sources`, JC3IEDM-Bridge für **Metadaten-Anreicherung**, nicht für Owl-RDF-Embedding en masse.

---

## 3. Chunking & Embedding (Empfehlung)

| Dokumenttyp | Chunk-Strategie | Zielgröße |
|-------------|-----------------|----------|
| **PDF Doctrine (AJP/ATP)** | Absatz-/Überschriften-aware; Seitennummer im Metadatum | 400–800 Token, 10–15 % Overlap |
| **STANAG/AP Tabellen** (z. B. Geo-Codes) | Eine Zeile / Code = 1 Chunk | klein, strukturiert |
| **Business Rules (JSON)** | 1 Regel = 1–3 Chunks (`paraphrase` + `evidence_template` Beschreibung) | &lt;500 Token |
| **AAP-06 Glossar** | 1 Begriff = 1 Chunk + `mapsToKdmClass` | &lt;200 Token |
| **JC3IEDM** | **Nicht** ganzes OWL embedden; nur `jc3iedm_class_index.json` Einträge (Label, Kommentar, Parent) | &lt;300 Token/Klasse |
| **SITREP/Marine Messages** (optional) | Nach Abschnitt STANAG 2019-inspiriert | domänenspezifisch |
| **Repo-Docs** (`ONTOLOGY_BUSINESS_RULES.md`, …) | Markdown-Überschriften | Support für Operateure |

**Embedding-Modell:** multilingual (DE/EN NATO-Texte), z. B. kleines Open-Modell auf CML CPU oder API — **ein** Modell für Index und Query. Dimensionen und Indexgröße siehe §5.

**Vektor-Speicher (Showcase):**

| Option | Eignung |
|--------|---------|
| **Cloudera Semantic Search** (OpenSearch, k-NN) | **Empfohlen** — NiFi `PutOpenSearchVector`, Hybrid/Neural, CDP Data Gravity |
| **pgvector** | Nur Dev-Fallback / TTYD lexical ohne CSS |
| **Iceberg** | optionale Audit-Kopie von Chunk-Metadaten ohne Vektor |

Empfehlung **Phase 1:** CSS-Index `triton_ttyd_nato_rag` + CDF-Prozessoren **PartitionPdf → ChunkData → EmbedData → PutOpenSearchVector**; ReadyFlow-Vorlage S3→OpenSearch für PDF-Staging.

---

## 4. Relevante NATO-/STANAG-Quellen für TRITON (Ostsee / MDA / Maritime)

Priorität nach **Use-Case-Fit** (Lagebild, AIS, OPSEC, Pipelines, ROE-Showcase, C2-Begriffe).

### Tier A — bereits im Projekt verankert (sofort ingestierbar)

| source_id / ID | Dokument | Repo / URL | Ostsee-Relevanz | Größe (Schätzung) |
|----------------|----------|------------|-----------------|-------------------|
| `NATO:AJP-3.10.2` | Allied Joint Doctrine OPSEC & Deception Ed A | [`baltic_business_rules.json`](../cai-workbench/next-best-action/data/baltic_business_rules.json) `public_url` (UK National Archive PDF) | AIS/OPSEC, EEFI, Dark Vessel-Narrativ | PDF **~80–150 Seiten**, **~3–8 MB** |
| `NATO:ATP-02.1` | NCAGS Ed B V1 | [shipping.nato.int PDF](https://shipping.nato.int/) (Link in JSON) | Merchant shipping, EMCON, AIS, AOO Baltic | PDF **~200–400 Seiten**, **~5–15 MB** |
| `NATO:MC362-1-EXTRACT` | ROE public extract | [nato-archives.org](https://archives.nato.int/) | Warnungen / Deeskalation (Training) | PDF **~20–40 Seiten**, **~0,5–2 MB** |
| `UNCLOS` | Law of the Sea | [un.org PDF](https://www.un.org/depts/los/convention_agreements/texts/unclos/unclos_e.pdf) | Innocent passage, Küstenstaaten | PDF **~350 Seiten**, **~2–3 MB** |
| `AAP-06` (Auszug) | Glossary terms | `nato_aap06_glossary.json` **~12 KB** | Terminologie → KDM | **&lt;500 Chunks** |
| `BR-*` | Business rules paraphrase | `baltic_business_rules.json` **~12 KB** | Trino/COA-Brücke | **&lt;20 Chunks** |
| `AJP-3` (Textkorpora) | Allied Joint Doctrine Operations | [`cai-rag/doc/NATO_operations.txt`](../cai-rag/doc/NATO_operations.txt) **~335 KB**, ~1,4k Zeilen | Ops-Rahmen (nicht maritime-only) | **~200–400 Chunks** |
| `JC3IEDM` (Index) | Class labels + DISO | `jc3iedm_class_index.json` **~964 KB** | STANAG 5525, C2 ↔ Trino | **~3k Chunks** (kurz) |
| `STANAG-1059` | Geo entities | Auszug in `nato_terminology_catalog.json` + Tabellen in Trino `baltic_sea_harbours` | Flaggen/Häfen Ostsee | klein als Text; Voll-STANAG PDF **~1–3 MB** |

**Tier A Summe (Volltext-PDFs + Indexe):** grob **15–30 MB Roh-PDF**, **~5k–15k Chunks** nach Chunking (ohne gesamtes JC3IEDM-OWL).

Öffentliche **Tier-B-Erweiterung** (HELCOM, EMSA, SWP, EU/NATO-Strategie, HF-Metadaten): siehe [`PUBLIC_SOURCES_TRITON_RAG_CATALOG.md`](./PUBLIC_SOURCES_TRITON_RAG_CATALOG.md) und [`sources.catalog.tier-b.json`](../cdw-analyse/ontology/rag/sources.catalog.tier-b.json).

### Tier B — hoch relevant, Beschaffung über NSO / NATOTerm (nicht voll im Repo)

| ID | Dokument | Relevanz TRITON | Größe (typ.) | Bezug |
|----|----------|-----------------|--------------|--------|
| **STANAG 2019 / ADatP-3** | Tactical messaging (APP-11 family) | `marine_messages`, SITREP-Format | STANAG + Annexes **10–50 MB+** (mehrbändig) | [nso.nato.int](https://nso.nato.int/) |
| **APP-6 / STANAG 2019** (Symbology) | Lagekarten, SIDC | UI `milsymbol`, `app6-fleet-sidc.json` | APP-6 PDF **~5–20 MB** | NSO; im Repo nur SIDC-Stammdaten |
| **AJP-2** | Intelligence | SOCINT/MDA-Narrativ, NIC/Trust | **~5–10 MB** | NSO |
| **AJP-3.4** / Maritime ops AJPs | Maritime / littoral ops | Ostsee Lagebild, Überwachung | je **~3–8 MB** | NSO (Edition prüfen) |
| **ATP-3.50.1** (oder Nachfolger) | Maritime policing / presence | Küsten/MDA-Training | **~2–6 MB** | NSO |
| **STANAG 6523** (oder aktuelle AIS-NATO-Refs) | AIS in operations | AIS Layer, Outliers | variabel | NSO / NCAGS Querverweis |
| **AAP-15** | Abbreviations | TTYD Abkürzungen | **~2–5 MB** | NSO / NATOTerm |
| **AJP-01** | Allied Joint Doctrine (capstone) | Begriffe in `nato_terminology_catalog` | **~5–12 MB** | NSO |

**Tier B Summe (kuratiert 5–8 Publikationen):** **~30–80 MB PDF**, **~20k–60k Chunks** — nur Unclassified, nationsfreigabe beachten.

### Tier C — bewusst **nicht** für RAG-Vollindex (Showcase)

| Quelle | Grund |
|--------|--------|
| Vollständiges **NATOTerm**-Live-API-Corpus | Lizenz/API; stattdessen AAP-06-Auszug + Lookup-Link |
| **MC 362/2** Volltext | oft restricted; nur Summary in JSON |
| **JC3IEDM.owl** RDF-Zeile-für-Zeile | strukturiert über KG/SPARQL/index, nicht Vektor-Flut |
| Klassifizierte nationale ROE/EEFI-Listen | außerhalb UNCLASS Showcase |

### Regional (Baltic / HELCOM / EU — optional RAG-Satellit)

| Quelle | Relevanz | Größe |
|--------|----------|-------|
| HELCOM / EMSA öffentliche Reports | Meeresumwelt, Verkehr | variabel, **1–10 MB** |
| EU sanctions guidance (maritime) | `sanctioned_vessels` | **&lt;5 MB** |
| EMODnet / MSFD (bereits für Infrastruktur-Seeds) | Pipelines, Schutzgebiete | GIS + Reports |

Empfehlung: als `region_tags: baltic` in Metadata, **Tier A NATO zuerst**.

---

## 5. Größenordnung Vektorindex (Schätzung)

Annahmen: **768-dim** oder **1024-dim** Embeddings, **~600 Token** Mittel-chunk.

| Corpus-Szenario | Chunks | Index-Größe (OpenSearch, grob) | NiFi-Ingest |
|-----------------|--------|------------------------|------------------|
| **MVP (Tier A nur)** | 8k–15k | **~50–120 MB** | Minuten |
| **MVP + 3 Tier-B PDFs** | 25k–40k | **~150–300 MB** | 10–30 min |
| **Breit (Tier B voll)** | 80k–150k | **~0,5–1,5 GB** | Stunden |

Zum Vergleich **bereits im Repo:**

| Asset | Bytes |
|-------|------:|
| `JC3IEDM.owl` | 2,2 MB |
| `jc3iedm_class_index.json` | 0,96 MB |
| `nato_aap06_glossary.json` | ~12 KB |
| `cai-rag/doc/NATO_operations.txt` | 335 KB |

---

## 6. Quellensuche & Ingest-Workflow (NiFi)

**Manifest** (`cdw-analyse/ontology/rag/sources.manifest.json`) — Array `sources[]`, ein Eintrag pro Dokument (von NiFi gesplittet):

```json
{
  "sources": [
    {
      "source_id": "NATO:ATP-02.1",
      "title": "Naval Cooperation and Guidance for Shipping",
      "tier": "A",
      "fetch": { "url": "https://shipping.nato.int/.../ATP-02.1...pdf", "sha256": null },
      "region_tags": ["maritime", "baltic"],
      "kdm_classes": ["AISTrackReport", "MaritimePlatform"],
      "business_rule_ids": ["BR-OPSEC-AIS-001", "BR-CUI-PIPE-002"]
    }
  ]
}
```

**NiFi-Schritte** (siehe [`NATO_RAG_NIFI.md`](../nifi-processors/docs/NATO_RAG_NIFI.md)):

1. **GenerateFlowFile** (Schedule) oder manueller Start → Manifest-FlowFile.
2. **SplitJson** `$.*` auf `sources[]` → pro Eintrag Attribute `rag.source_id`, `rag.fetch.url`, Tags.
3. **InvokeHTTP** lädt PDF; **UpdateAttribute** setzt `rag.sha256`; optional **PutCDPObjectStore** Archiv.
4. **PDF:** **PartitionPdf** → **ChunkData**; **Repo/JSON:** **NatoRagChunkExtract** (`opensearch_jsonl`).
5. **EmbedData** (ein Modell für Index + Query, CSS-RAG-Workflow).
6. **PutOpenSearchVector** → Index `triton_ttyd_nato_rag` in **Cloudera Semantic Search**.
7. CI: Manifest-Lint + `nato_rag_engine` Tests; Eval gegen OpenSearch nach NiFi-Lauf.

**Öffentliche Suchpfade (manuell / halbautomatisch):**

| Portal | Inhalt |
|--------|--------|
| [nso.nato.int](https://nso.nato.int/) | Unclassified STANAG/AP PDFs |
| [nato.archives.int](https://archives.nato.int/) | Historische freigegebene Extracts (z. B. MC 362/1) |
| [shipping.nato.int](https://shipping.nato.int/) | NCAGS / ATP-02.x |
| [nato.int](https://www.nato.int/) → NATOTerm | Terminologie (kein Bulk-Download) |
| [Zenodo DISO](https://doi.org/10.5281/zenodo.20059506) | JC3IEDM OWL (bereits Provenance in `diso/PROVENANCE.md`) |
| UK / nationale Archive | z. B. AJP-3.10.2 Mirror (bereits in JSON) |

---

## 7. Integration TTYD (4. Agent-Schritt oder Synthesizer-Erweiterung)

**Option A (empfohlen):** `rag_grounding` zwischen Mapper und Synthesizer:

1. **Mapper** — unverändert (KDM, `sql_mode`, JC3IEDM-Zeile in Markdown).
2. **RAG Retrieve** — Query = User-Text + optional `kdm_classes` + `business_rule_ids` aus Mapper; Metadata-Filter `classification <= UNCLASS`.
3. **SQL Executor** — unverändert.
4. **Synthesizer** — Prompt mit: SQL-Ergebnis + **top-5 Chunks** (mit `source_id`, Seite) + Pflicht **„Quellen“**-Absatz.

**Option B:** Separater UI-Tab „NATO-Dokumente“ im TTYD-Context-Rail (nur Retrieval, kein LLM).

**Anti-Halluzination:**

- Synthesizer darf nur Sätze mit Chunk-Referenz `[NATO:ATP-02.1 p.42]` ausgeben.
- Wenn Retrieval-Score &lt; Schwelle → explizit „kein passender NATO-Auszug“ + nur KG/Trino.

---

## 8. Phasenplan

| Phase | Lieferung | Aufwand (technisch) |
|-------|-----------|---------------------|
| **P0** | NiFi 2 PG: Manifest Tier A, **PartitionPdf/ChunkData/EmbedData/PutOpenSearchVector**, CSS-Index | mittel — CDF + Parameter |
| **P1** | `GET /api/agents/ttyd/rag/search` (OpenSearch k-NN), UI-Panel Zitate (#332) | mittel — triton-ui |
| **P2** | Tier B NSO-PDFs über S3-Staging + NiFi-Reindex; optional PutIceberg Metadaten | mittel — Lizenz/Review |
| **P3** | Hybrid-Retriever (BM25 + Vektor), Chunk-Link zu `rulebook_refs` im KG | mittel |
| **Backlog** | NATOTerm-Live-Lookup (kein Embed), JC3IEDM SPARQL-Subgraph parallel zu Vektor | optional |

**Nicht-Ziele:** Vollautomatisches Crawling von nso.nato.int; Ersatz von Ranger/MLS; klassifizierte Dokumente.

---

## 9. Governance & Klassifizierung

- Alle Chunks: `classification_max: NATO_UNCLASSIFIED_TRAINING`.
- Fußzeile TTYD: bestehendes Banner; RAG-Antworten mit **„Training — keine operative ROE/Policy“**.
- **CC BY-NC 3.0** JC3IEDM: Index-Chunks erlaubt; kommerzielle Nutzung OWL-Volltext separat prüfen (`diso/PROVENANCE.md`).
- Nationale **Reserved**-Hinweise in AJP-3 (siehe `NATO_operations.txt`) im Chunk-Metadatum `nato_reservations: true` — Synthesizer soll Reservierungen nicht als Allianz-Consensus darstellen.

---

## 10. Kurzfazit

| Frage | Antwort |
|-------|---------|
| Ersetzt RAG OWL/JC3IEDM? | **Nein** — KG/SQL für Daten; RAG für **Prosa-Doktrin und Zitate**. |
| Welche Dokumente zuerst? | **AJP-3.10.2, ATP-02.1, MC362-1, UNCLOS** + Repo-Glossar/BR + JC3IEDM-**Index**. |
| Grobe Größe MVP? | **~15–30 MB** Quellen, **~10k Chunks**, **&lt;200 MB** Vektorindex. |
| Wo im Code ansetzen? | **NiFi** `NatoRagChunkExtract` + Embedding-HTTP + VDB; TTYD: `agent-ttyd-pipeline.js`, `agent-ttyd-rag.js`; Manifest unter `cdw-analyse/ontology/rag/`. |

---

## Anhang A — Eval-Fragen (Beispiele Ostsee)

Maschinenlesbar: [`cdw-analyse/ontology/rag/evals/ttyd-rag-citations.json`](../cdw-analyse/ontology/rag/evals/ttyd-rag-citations.json) — ausführen mit `node cdw-analyse/ontology/rag/run_rag_eval.mjs --base=http://localhost:3001` (nach Ingest oder im `local_lexical`-Modus).

1. „Was sagt NCAGS zu AIS-Einschränkung bei EMCON?“ → `NATO:ATP-02.1`
2. „OPSEC und vorübergehendes AIS-Aus — allied doctrine?“ → `NATO:AJP-3.10.2` + `BR-OPSEC-AIS-001`
3. „Innocent passage — UN vs NATO shipping guidance?“ → `UNCLOS` + `NATO:ATP-02.1`
4. „Was bedeutet UNIT in JC3IEDM für unsere Flotten-Tabellen?“ → JC3IEDM-Index-Chunk + KG (hybrid)
5. „ROE Warnungen im Training-Extract?“ → `NATO:MC362-1-EXTRACT`

---

*Erstellt als Implementierungsvorschlag; Umsetzung folgt separaten PRs (P0 Ingest, P1 API/UI).*