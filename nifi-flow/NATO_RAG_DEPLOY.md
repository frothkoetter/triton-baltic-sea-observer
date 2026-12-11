# Deploy — NiFi `NatoDoctrineRAG` → Cloudera Semantic Search

CDF **NiFi 2** RAG-Pipeline für TTYD (NATO/STANAG). Primär: **PartitionPdf / ChunkData / EmbedData / PutOpenSearchVector** — siehe [`NATO_RAG_CDF_FLOW.md`](./NATO_RAG_CDF_FLOW.md).

## Voraussetzungen

- Cloudera Data Flow Deployment mit **NiFi 2.x** und AI-Prozessoren ([CDF 2.9 Release Notes](https://docs.cloudera.com/dataflow/cloud/release-notes/topics/cdf-whats-new-290.html))
- **Cloudera Semantic Search** (OpenSearch) Index angelegt — Mapping [`opensearch/triton_ttyd_nato_rag_index.json`](./opensearch/triton_ttyd_nato_rag_index.json) (Lucene HNSW)
- Parameter: [`nato-rag-parameter-groups.json`](./nato-rag-parameter-groups.json) + `proj_triton`
- Optional: `NatoRagChunkExtract.py` für Repo-JSON/TXT ([`nifi-processors/upload/`](../nifi-processors/upload/README.md))

## 1. Index in Semantic Search

Dimension `vector_embedding` muss zu **EmbedData**-Modell passen (Default-Vorlage: 768). Index nur mit **Lucene**-Engine (CSS-Vorgabe).

## 2. Manifest & PDFs in S3

```bash
aws s3 cp cdw-analyse/ontology/rag/sources.manifest.json \
  s3://YOUR-BUCKET/triton/rag/manifest/sources.manifest.json
```

Tier-A-PDFs: nach Fetch per NiFi unter `{#nato.rag.raw.s3.prefix}` — ReadyFlow-Muster [S3 → OpenSearch](https://docs.cloudera.com/dataflow/cloud/readyflow-overview-s3-opensearch/topics/cdf-readyflow-s3-opensearch.html).

## 3. Process Group (UI)

### PDF-Zweig (CDF-Standard)

| # | Processor | Hinweis |
|---|-----------|---------|
| 1 | ListS3 / FetchS3Object | Quelle PDF |
| 2 | PartitionPdf | Cloudera AI |
| 3 | ChunkData | Chunk size / overlap |
| 4 | EmbedData | Gleiches Modell wie TTYD-Query |
| 5 | PutOpenSearchVector | Host/Index aus Parameter `nato.rag.opensearch.*` |

### Manifest-Zweig (TRITON)

| # | Processor | Hinweis |
|---|-----------|---------|
| 1 | GetCDPObjectStore | `sources.manifest.json` |
| 2 | SplitJson | `sources[]` |
| 3 | RouteOnAttribute | PDF vs `repo_path` |
| 4 | InvokeHTTP / GetCDPObjectStore | Fetch |
| 5 | PartitionPdf **oder** NatoRagChunkExtract | JSON → `Output Format: opensearch_jsonl` |
| 6 | EmbedData → PutOpenSearchVector | wie oben |

KPI: Relationship **failure** von PutOpenSearchVector überwachen.

## 4. Smoke

1. Ingest `AAP-06` (Glossar JSON) → OpenSearch `_count` auf Index `triton_ttyd_nato_rag` **> 0**.
2. In NiFi: **QueryOpenSearchVector** mit Testfrage „OPSEC AIS“ **oder** TTYD `GET /api/agents/ttyd/rag/search?q=OPSEC` mit `TTYD_RAG_OPENSEARCH_URL` (#332).

## 5. flow_create.sh

```bash
--parameter-groups "file://.../triton-parameter-groups.json" \
--parameter-groups "file://.../nato-rag-parameter-groups.json"
```