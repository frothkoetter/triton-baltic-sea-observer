# TTYD RAG API (runtime)

NiFi ingests NATO/STANAG chunks into **Cloudera Semantic Search** (OpenSearch k-NN) via **PutOpenSearchVector**; the UI server queries the same index at ask-time.

## Endpoints

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/api/agents/ttyd/rag/search?q=&limit=&source_id=` | Chunk retrieval |
| `GET` | `/api/agents/ttyd/rag/status` | Corpus + env flags |
| `POST` | `/api/agents/ttyd/ask` | `rag_search` / `rag_citations` (schema `triton-ttyd-ask/3`) |

## Environment (production — Semantic Search)

| Variable | Purpose |
|----------|---------|
| `TTYD_RAG_OPENSEARCH_URL` | Base URL, e.g. `https://css-opensearch.cdp.local:9200` |
| `TTYD_RAG_OPENSEARCH_INDEX` | Default `triton_ttyd_nato_rag` |
| `TTYD_RAG_OPENSEARCH_USER` / `TTYD_RAG_OPENSEARCH_PASSWORD` | Basic auth |
| `TTYD_RAG_OPENSEARCH_VECTOR_FIELD` | Default `vector_embedding` |
| `TTYD_RAG_EMBEDDING_URL` | Same model/service as NiFi **EmbedData** / ingest |

Ingest: [`nifi-flow/NATO_RAG_CDF_FLOW.md`](../../nifi-flow/NATO_RAG_CDF_FLOW.md)

## Fallback

| Variable | Purpose |
|----------|---------|
| `TTYD_RAG_DATABASE_URL` | Optional pgvector dev path |

Without vector backends: **`local_lexical`** over AAP-06, business rules, AJP-3 excerpt in-repo.