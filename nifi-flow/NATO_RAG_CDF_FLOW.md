# NATO RAG — Cloudera Data Flow (NiFi 2) gemäß CDF-Dokumentation

TRITON ingest für TTYD-Doktrin: **Partition → Chunk → PutOpenSearchVector** (Embeddings **in** PutOpenSearchVector, ReadyFlow *OpenAI Model*) in **Cloudera Semantic Search** (OpenSearch-basiert, „Context Search“ im CDP-Portfolio).

## Offizielle Referenzen

| Thema | Cloudera-Dokumentation |
|--------|------------------------|
| NiFi-2 AI-Prozessoren (RAG) | [CDF 2.9 What's new — NiFi 2 RAG processors](https://docs.cloudera.com/dataflow/cloud/release-notes/topics/cdf-whats-new-290.html) |
| Unterstützte Python-Komponenten | [Supported NiFi Python components](https://docs.cloudera.com/cdf-datahub/7.3.1/release-notes/topics/cdf-datahub-supported-nifi-python-components.html) (`PartitionPdf`, `ChunkData`, `EmbedData`, `PutOpenSearchVector`, `QueryOpenSearchVector`) |
| ReadyFlow-Vorlage | [ReadyFlow: S3 to OpenSearch (Technical Preview)](https://docs.cloudera.com/dataflow/cloud/readyflow-overview-s3-opensearch/topics/cdf-readyflow-s3-opensearch.html) |
| ReadyFlow-Parameter | [Required parameters S3 → OpenSearch](https://docs.cloudera.com/dataflow/cloud/readyflow-overview-s3-opensearch/topics/cdf-readyflow-required-parameters-s3-opensearch.html) |
| Vektor-Plattform (Ziel-DB) | [Cloudera Semantic Search overview](https://docs.cloudera.com/cdp-private-cloud-base/latest/css-overview/topics/css-overview.html) |

**Showcase-Hinweis:** ReadyFlow und CSS sind in vielen CDP-Versionen **Technical Preview** — gleiche Architektur wie hier, aber nicht als Produktions-SLA deklariert.

---

## Flow-Varianten

### Variante 1 — PDF aus S3 (CDF-Standard, analog ReadyFlow)

Für Tier-A-PDFs nach `PutCDPObjectStore` / Manifest-Fetch:

```text
ListS3 / FetchS3Object
  → PartitionPdf
  → ChunkData → [SplitJson + Jolt] (text + metadata)
  → PutOpenSearchVector  (Embedding Model: OpenAI Model — wie ReadyFlow)
```

| Processor | Rolle |
|-----------|--------|
| **PartitionPdf** | PDF in partitionierte Text-Blöcke (Bilder ignoriert, wie ReadyFlow) |
| **ChunkData** (nach **PartitionPdf**) | Chunk-Größe; Partition-JSON → json-lines für PutOpenSearchVector (ReadyFlow; ggf. SplitJson+Jolt) |
| **ParseDocument** → **ChunkDocument** | Alternative PDF-Pfad: ParseDocument (PDF) erzeugt JSONL; **nicht** PartitionPdf → ChunkDocument |
| **PutOpenSearchVector** | OpenAI- oder HuggingFace-Embedding + Schreiben nach OpenSearch (`HTTP Host`, `Text Field Name`, `Vector Field Name`) |

Parameter aus ReadyFlow übernehmen: `OpenSearch Host URL`, `OpenSearch Index`, `OpenSearch Document Text Field` (= `text`), `OpenSearch Document Vector Field` (= `vector_embedding`), Workload-User / CDPEnvironment.

### Variante 2 — Manifest + HTTP + Repo-JSON (TRITON-spezifisch)

Für `sources.manifest.json` (URLs + `repo_path`):

```text
GetCDPObjectStore (manifest)
  → SplitJson (sources[])
  → RouteOnAttribute (pdf | repo)
  → [PDF] InvokeHTTP → PutCDPObjectStore (raw) → PartitionPdf → ChunkData
  → [JSON/txt] NatoRagChunkExtract (Output Format: opensearch_jsonl)
  → PutOpenSearchVector
```

`NatoRagChunkExtract` liefert bereits **PutOpenSearchVector**-kompatibles JSONL; für PDFs aus dem Showcase trotzdem **PartitionPdf → ChunkData** bevorzugen (CDF-empfohlen).

### Variante 3 — Nur RAG-Retrieval in NiFi (Test / Agent-Pfad)

```text
GenerateFlowFile (Query-Text)
  → EmbedData
  → QueryOpenSearchVector
```

TTYD nutzt zur Laufzeit normalerweise **HTTP k-NN** gegen Semantic Search (siehe PR #332 `TTYD_RAG_OPENSEARCH_URL`), nicht einen dauerhaften Query-Processor.

---

## Cloudera Semantic Search (OpenSearch)

- **OpenSearch-kompatible APIs** (Index, `_search`, k-NN); CDP-Service = strategische Vektor-/Hybrid-Suche („Context Search“).
- **ANN-Index:** nur **Lucene / HNSW** — **kein Faiss** (CSS User Guide).
- Index-Vorlagen: OpenAI **3072** [`opensearch/triton_ttyd_nato_rag_index_openai_3072.json`](./opensearch/triton_ttyd_nato_rag_index_openai_3072.json); HF/lokal **768** [`opensearch/triton_ttyd_nato_rag_index.json`](./opensearch/triton_ttyd_nato_rag_index.json).

### Abgleich ReadyFlow ↔ TRITON

| ReadyFlow-Parameter | TRITON `nato_rag` Parameter |
|---------------------|----------------------------|
| Source S3 Bucket / Path | `nato.rag.raw.s3.prefix` + Manifest `repo_path` |
| OpenSearch Host URL | `nato.rag.opensearch.host` |
| OpenSearch Index | `nato.rag.opensearch.index` |
| OpenAI API Key / Model | `nato.rag.openai.api.key` / `nato.rag.openai.model` → **PutOpenSearchVector** |
| OpenSearch Document Text/Vector Field | `nato.rag.opensearch.text.field` / `vector.field` (= ReadyFlow Text/Vector Field Name) |

---

## Flow-Designer-Stub (kein Registry-Export)

Flow-Export: [`proj_triton_nato_rag-v1.json`](./proj_triton_nato_rag-v1.json) (generator `build_proj_triton_nato_rag_flow.py`). Checkliste / Diff: [`proj_triton_nato_rag-flow-spec.json`](./proj_triton_nato_rag-flow-spec.json).

## NiFi-Version & Deployment

1. **Flow Draft mit NiFi 2.0** (CDF Flow Designer).
2. **Parameter Group** `nato_rag` + `proj_triton` (`CDP Workload User`, `CDPEnvironment`).
3. Python-Extensions: CDF-eigene AI-Prozessoren + optional `NatoRagChunkExtract` aus [`nifi-processors/upload/`](../nifi-processors/upload/README.md).
4. KPI auf **failure**-Relationship von `PutOpenSearchVector` (wie ReadyFlow `failure_WriteToOpenSearch`).

Siehe [`NATO_RAG_DEPLOY.md`](./NATO_RAG_DEPLOY.md) für Smoke-Tests.