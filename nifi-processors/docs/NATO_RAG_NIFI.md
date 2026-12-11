# NATO / STANAG RAG — NiFi Ingest (Chunking, Embeddings, Vektor-DB)

Showcase **Cloudera Data Flow / NiFi** als **einzige operative Ingest-Pipeline** für TTYD-Doktrin-Corpus (ergänzt [`docs/VORSCHLAG_TTYD_NATO_RAG.md`](../../docs/VORSCHLAG_TTYD_NATO_RAG.md)).

**Ziele:** URLs und Repo-Stammdaten laden → PDF/Text normalisieren → chunken → embedden → **upsert** in Vektordatenbank (+ optional Roh-PDF + Chunk-Metadaten in S3/Iceberg für Audit).

---

## 1. Process Group `NatoDoctrineRAG`

Empfohlener Ort: eigene PG im Flow **`proj_triton_showcase`** (neben Simulatoren), oder separater DF-Flow `proj_triton_rag_ingest`.

```mermaid
flowchart TB
  subgraph catalog [Quellen-Katalog]
    GF[GenerateFlowFile / ListS3 Manifest]
    ROUTE[RouteOnAttribute source_id]
  end

  subgraph fetch [Fetch]
    HTTP[InvokeHTTP GET PDF]
    GET[GetCDPObjectStore optional]
    PUTRAW[PutCDPObjectStore raw PDF]
  end

  subgraph transform [Chunk]
    ATTR[UpdateAttribute tier tags kdm]
    CHUNK[NatoRagChunkExtract Python]
    SPLIT[SplitJson path chunks]
  end

  subgraph embed [Embed]
    MERGE[MergeContent batch 32]
    EMB[InvokeHTTP Embedding API]
    PARSE[EvaluateJsonPath vector]
  end

  subgraph store [Store]
    VDB[PutDatabaseRecord pgvector]
    ALT[InvokeHTTP Qdrant upsert]
    ICE[PutIceberg rag_chunk_metadata optional]
  end

  GF --> ROUTE
  ROUTE --> HTTP
  HTTP --> PUTRAW
  HTTP --> ATTR
  GET --> ATTR
  ATTR --> CHUNK --> SPLIT
  SPLIT --> MERGE --> EMB --> PARSE
  PARSE --> VDB
  PARSE --> ALT
  PARSE --> ICE
```

---

## 2. Quellen laden

| Pfad | NiFi-Bausteine | Hinweis |
|------|----------------|---------|
| **Manifest-gesteuert** | `GenerateFlowFile` (CRON `0 0 3 * * ?`) liest `rag/sources.manifest.json` aus Parameter **`{#nato.rag.manifest.uri}`** oder S3 | Ein FlowFile pro `source_id` (SplitJson auf `sources[]`) |
| **HTTP PDFs** | `InvokeHTTP` mit URL aus Attribut `rag.fetch.url` | URLs aus `baltic_business_rules.json` (`NATO:AJP-3.10.2`, `ATP-02.1`, …) |
| **Repo-Text** | `ListS3` / `GetCDPObjectStore` auf Prefix `triton/rag/repo/` | `NATO_operations.txt`, `nato_aap06_glossary.json`, `baltic_business_rules.json`, `jc3iedm_class_index.json` |
| **NSO Tier B** | manuell in S3 abgelegt + Manifest-Eintrag | kein unkontrolliertes Crawling |

**Attribute (pro Dokument-FlowFile):**

| Attribut | Beispiel |
|----------|----------|
| `rag.source_id` | `NATO:ATP-02.1` |
| `rag.mime` | `application/pdf` |
| `rag.sha256` | pin nach erstem Fetch |
| `rag.classification_max` | `NATO_UNCLASSIFIED_TRAINING` |
| `rag.region_tags` | `maritime,baltic` |
| `rag.kdm_classes` | `AISTrackReport,MaritimePlatform` |

**Provenance:** Nach erfolgreichem Fetch → `PutCDPObjectStore` unter `s3a://…/triton/rag/raw/{source_id}/{sha256}.pdf` (wie LiDAR-Rohdaten, nicht im NiFi Content Repo langfristig).

---

## 3. Chunking (`NatoRagChunkExtract`)

Python-Prozessor im Upload-Bundle (siehe `upload/NatoRagChunkExtract.py`, Logik `nato_rag_engine.py`):

| Property | Default | Beschreibung |
|----------|---------|--------------|
| Chunk Max Tokens | `600` | Zielgröße (Wort-Schätzung) |
| Chunk Overlap Ratio | `0.12` | Überlappung |
| PDF Max Pages | `0` | `0` = alle Seiten (MVP Tier A &lt;500 Seiten) |

**Output:** ein FlowFile **NDJSON**, je Zeile:

```json
{
  "chunk_id": "NATO:ATP-02.1:page:42:seq:3",
  "source_id": "NATO:ATP-02.1",
  "text": "…",
  "page_start": 42,
  "page_end": 42,
  "classification_max": "NATO_UNCLASSIFIED_TRAINING",
  "region_tags": ["maritime", "baltic"],
  "kdm_classes": ["AISTrackReport"],
  "business_rule_ids": ["BR-OPSEC-AIS-001"]
}
```

**Record-Schema:** `schemas/nato_rag_chunk.avsc` (für `SplitRecord` / `PutDatabaseRecord`).

**JSON/Glossar:** gleicher Prozessor — 1 Begriff/Regel/JC3IEDM-Klasse = 1 Zeile NDJSON (kein PDF-Pfad).

---

## 4. Embeddings in NiFi

Showcase-empfehlung: **kein** schweres Modell im Python-Prozessor, sondern:

1. `SplitJson` → ein FlowFile pro Chunk (oder `SplitRecord`).
2. `MergeContent` (z. B. 16–32 Texte) → Body = JSON-Array `texts[]`.
3. **`InvokeHTTP`** → `POST {#nato.rag.embedding.url}` (OpenAI-kompatibel, TEI, oder interner `triton-embedding` Service auf CML).
4. `EvaluateJsonPath` → Attribut `rag.embedding` (JSON-Array floats) + Dimension `rag.embedding_dim`.

Einzelchunk-Alternative für kleine MVP-Corpus: Python `dependencies = ['httpx']` im Prozessor — weniger flexibel für Skalierung.

**Parameter Context** (`triton-parameter-groups.json` erweitern):

| Parameter | Beispiel |
|-----------|----------|
| `nato.rag.embedding.url` | `http://embedding-svc:8080/v1/embeddings` |
| `nato.rag.embedding.model` | `multilingual-e5-base` |
| `nato.rag.vector.jdbc.url` | JDBC für Postgres+pgvector |
| `nato.rag.vector.table` | `ttyd_rag_chunks` |

---

## 5. Vektordatenbank schreiben

### Option A — **pgvector** (empfohlen MVP)

| Schritt | Processor |
|---------|-----------|
| Convert | `AttributesToJSON` + Record Reader `JsonTreeReader` + Schema `nato_rag_chunk.avsc` |
| Upsert | `PutDatabaseRecord` mit **Merge**-Statement oder vorher `ExecuteSQL` `DELETE … WHERE source_id AND sha256` (Full-Reindex pro Dokument) |

Tabelle (Vorschlag):

```sql
CREATE TABLE ttyd_rag_chunks (
  chunk_id TEXT PRIMARY KEY,
  source_id TEXT NOT NULL,
  text TEXT NOT NULL,
  embedding vector(768),
  page_start INT,
  metadata JSONB,
  indexed_at TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX ON ttyd_rag_chunks USING hnsw (embedding vector_cosine_ops);
CREATE INDEX ON ttyd_rag_chunks (source_id);
```

TTYD **Query-Pfad:** `triton-ui` `agent-ttyd-rag.js` liest per JDBC/pg **oder** dedizierte kleine Retrieval-API — **kein** NiFi zur Laufzeit.

### Option B — **Qdrant / Weaviate**

`InvokeHTTP` Upsert mit Payload = Chunk-Metadaten; API-Key über **Parameter** / **Controller Service**, nicht im Flow committen.

### Option C — **Iceberg + externer Vektorindex**

`PutIceberg` Tabelle `iceberg.defense.nato_rag_chunks` (Text + Metadaten); Embeddings in pgvector — für Ranger-Audit und Trino-Joins auf `source_id`.

---

## 6. Betrieb & Backpressure

| Risiko | Maßnahme |
|--------|----------|
| Große PDFs füllen Content Repo | Roh-PDF schnell nach S3; Chunk-NDJSON klein halten; siehe [`LIDAR_NIFI_DISK.md`](./LIDAR_NIFI_DISK.md) |
| Embedding-HTTP langsam | `MergeContent` + begrenzte Concurrent Tasks auf `InvokeHTTP` (2–4) |
| Re-Index bei neuer Edition | Manifest `sha256` ändert sich → Route „reindex“ → `ExecuteSQL` delete by `source_id` |
| Egress | `shipping.nato.int`, UK Archive, `un.org` in CDP-Allowlist (wie andere externe Feeds) |

---

## 7. Abgrenzung zu CI-Skripten

| Aufgabe | Wo |
|---------|-----|
| Manifest validieren, SHA pinnen | Git / optional CI lint |
| **Laden, Chunk, Embed, VDB** | **NiFi** (produktionsnah im Showcase) |
| TTYD Retrieval + Synthesizer | `triton-ui` |

---

## 8. Implementierungs-Checkliste (Folge-PRs)

- [x] Parameter-Gruppe `nato_rag` — [`nifi-flow/nato-rag-parameter-groups.json`](../../nifi-flow/nato-rag-parameter-groups.json)
- [x] Deploy-Anleitung UI-Wiring — [`nifi-flow/NATO_RAG_DEPLOY.md`](../../nifi-flow/NATO_RAG_DEPLOY.md)
- [ ] PG-Export `nifi-flow/proj_triton_showcase-rag-v1.json` (nach erstem DF-Smoke)
- [ ] Prozessor deployen + `requirements`: `pypdf` für PDF
- [ ] pgvector Tabelle + JDBC CS in DF
- [ ] Smoke: ein `source_id` (z. B. `AAP-06` JSON) → ≥10 Zeilen in VDB
- [ ] End-to-end: TTYD Eval-Frage mit Zitat aus VDB