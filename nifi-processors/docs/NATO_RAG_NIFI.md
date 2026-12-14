# NATO / STANAG RAG — NiFi Ingest (Cloudera DF → Semantic Search)

Showcase **Cloudera Data Flow (NiFi 2)** für TTYD-Doktrin: laden → chunken → embedden → **PutOpenSearchVector** in **Cloudera Semantic Search** (OpenSearch-basierter Vektorindex / „Context Search“).

- Architektur-Kurzfassung: [`nifi-flow/NATO_RAG_CDF_FLOW.md`](../../nifi-flow/NATO_RAG_CDF_FLOW.md)
- Vorschlag: [`docs/VORSCHLAG_TTYD_NATO_RAG.md`](../../docs/VORSCHLAG_TTYD_NATO_RAG.md)

---

## 1. Ziel-Architektur (CDF-konform)

```mermaid
flowchart TB
  subgraph sources [Quellen TRITON]
    MAN[Manifest S3]
    HTTP[InvokeHTTP PDF]
    REPO[Repo JSON/txt]
  end

  subgraph cdf_pdf [CDF Pfad PDF]
    PART[PartitionPdf]
    CHUNK[ChunkData]
  end

  subgraph cdf_repo [TRITON Pfad JSON]
    NRE[NatoRagChunkExtract opensearch_jsonl]
  end

  subgraph embed_store [Embedding + Vector DB]
    EMB[EmbedData]
    PUT[PutOpenSearchVector]
    CSS[(Cloudera Semantic Search / OpenSearch)]
  end

  MAN --> HTTP
  HTTP --> PART --> CHUNK --> EMB
  REPO --> NRE --> EMB
  EMB --> PUT --> CSS
```

**Warum OpenSearch / CSS statt pgvector im Showcase:** CDP-native k-NN, Hybrid/Neural Search, Data Gravity (Dokumente bleiben im Estate). NiFi liefert dafür **PutOpenSearchVector** / **QueryOpenSearchVector** (CDF 2.9+). Referenz-ReadyFlow: [S3 to OpenSearch](https://docs.cloudera.com/dataflow/cloud/readyflow-overview-s3-opensearch/topics/cdf-readyflow-s3-opensearch.html).

**Fallback Dev:** TTYD `local_lexical` ohne Index; pgvector nur als optionale Abkürzung außerhalb CSS (nicht CDP-Standard).

---

## 2. Process Group `NatoDoctrineRAG`

Ort: **eigener Flow** [`proj_triton_nato_rag-v1.json`](../../nifi-flow/proj_triton_nato_rag-v1.json) (`NatoDoctrineRAG` PG) — alternativ PG in `proj_triton_showcase`. NiFi **2.x** mit Python-AI-Prozessoren aktivieren.

### 2.1 Quellen laden

| Pfad | Bausteine |
|------|-----------|
| Manifest | `GetCDPObjectStore` → `SplitJson` auf `sources[]` aus [`sources.manifest.json`](../../cdw-analyse/ontology/rag/sources.manifest.json) |
| HTTP PDF | `InvokeHTTP` → optional `PutCDPObjectStore` unter `{#nato.rag.raw.s3.prefix}` |
| Repo-Dateien | `GetCDPObjectStore` mit `repo_path` aus Manifest |

FlowFile-Attribute: `rag.source_id`, `rag.sha256`, `rag.classification_max`, `rag.region_tags`, `rag.kdm_classes`.

### 2.2 Chunking

| Inhalt | Processor |
|--------|-----------|
| **PDF** | **PartitionPdf** → **ChunkData** (Cloudera-Doku) |
| **JSON / TXT / Glossar / BR / JC3IEDM-Index** | **NatoRagChunkExtract** (`Output Format` = **`opensearch_jsonl`**) |

`opensearch_jsonl` — eine Zeile pro Chunk:

```json
{
  "text": "…",
  "metadata": {
    "chunk_id": "NATO:ATP-02.1:page:42:seq:3",
    "source_id": "NATO:ATP-02.1",
    "page_start": "42",
    "classification_max": "NATO_UNCLASSIFIED_TRAINING",
    "region_tags": "maritime,baltic",
    "kdm_classes": "AISTrackReport",
    "business_rule_ids": "BR-OPSEC-AIS-001"
  }
}
```

Vollständiges TRITON-NDJSON (ohne OpenSearch-Hülle): Property `triton_ndjson` + Schema [`nato_rag_chunk.avsc`](../schemas/nato_rag_chunk.avsc) nur für Audit/Iceberg.

### 2.3 Embeddings

**Empfohlen (CDF):** **EmbedData** — ein Modell für Index und Query (CSS-RAG-Workflow).

Alternative (wie ReadyFlow): OpenAI-kompatibles Embedding über Parameter + InvokeHTTP; dann Vektorfeld vor `PutOpenSearchVector` per `UpdateRecord` setzen — nur wenn EmbedData nicht verfügbar.

### 2.4 Schreiben: PutOpenSearchVector

| Einstellung | TRITON-Default |
|-------------|----------------|
| Host | `{#nato.rag.opensearch.host}` |
| Index | `{#nato.rag.opensearch.index}` → `triton_ttyd_nato_rag` |
| Text field | `text` |
| Vector field | `vector_embedding` (`knn_vector`) |

Index-Mapping: [`nifi-flow/opensearch/triton_ttyd_nato_rag_index.json`](../../nifi-flow/opensearch/triton_ttyd_nato_rag_index.json) — **engine: lucene** (CSS: kein Faiss).

TTYD-Laufzeit: k-NN `_search` gegen denselben Index (Env `TTYD_RAG_OPENSEARCH_URL`), kein NiFi im Request-Pfad.

---

## 3. Parameter Group `nato_rag`

Datei: [`nifi-flow/nato-rag-parameter-groups.json`](../../nifi-flow/nato-rag-parameter-groups.json). Erbt `proj_triton` (`CDP Workload User`, `CDPEnvironment`).

| Parameter | Beschreibung |
|-----------|--------------|
| `nato.rag.opensearch.host` | Semantic Search / OpenSearch HTTPS URL |
| `nato.rag.opensearch.index` | Zielindex |
| `nato.rag.opensearch.username` / `password` | Auth (Secret / Parameter Provider) |
| `nato.rag.opensearch.text.field` | Default `text` |
| `nato.rag.opensearch.vector.field` | Default `vector_embedding` |
| `nato.rag.manifest.s3.prefix` | Manifest + Repo-Staging |
| `nato.rag.raw.s3.prefix` | Archiv-PDFs |
| `nato.rag.ingest.cron` | Schedule GenerateFlowFile |

---

## 4. Betrieb

| Thema | Maßnahme |
|-------|----------|
| Content Repo voll | PDFs nach S3; siehe [`LIDAR_NIFI_DISK.md`](./LIDAR_NIFI_DISK.md) |
| Fehlgeschlagene Writes | KPI auf `PutOpenSearchVector` failure (ReadyFlow-Muster) |
| Re-Index | Neues `sha256` im Manifest → Delete-by-query `source_id` im Index, dann erneut ingest |
| Egress | `shipping.nato.int`, Archive, `un.org` freischalten |

---

## 5. Checkliste

- [x] CDF-Flow-Beschreibung [`NATO_RAG_CDF_FLOW.md`](../../nifi-flow/NATO_RAG_CDF_FLOW.md)
- [x] OpenSearch-Index-Vorlage
- [x] `NatoRagChunkExtract` → `opensearch_jsonl`
- [x] Designer-Stub [`proj_triton_nato_rag-flow-spec.json`](../../nifi-flow/proj_triton_nato_rag-flow-spec.json)
- [x] Flow-Export [`proj_triton_nato_rag-v1.json`](../../nifi-flow/proj_triton_nato_rag-v1.json) (generator: `build_proj_triton_nato_rag_flow.py`)
- [ ] DF-Smoke nach Import validieren
- [ ] Index in Semantic Search anlegen (Dimension = EmbedData-Modell)
- [ ] TTYD: `TTYD_RAG_OPENSEARCH_*` gesetzt (#332)