# TTYD RAG API (runtime)

NiFi ingests NATO/STANAG chunks into **pgvector**; the UI server queries them at ask-time.

## Endpoints

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/api/agents/ttyd/rag/search?q=&limit=&source_id=` | Chunk retrieval |
| `GET` | `/api/agents/ttyd/rag/status` | Local corpus size + env flags |
| `POST` | `/api/agents/ttyd/ask` | Includes `rag_search` / `rag_citations` (schema `triton-ttyd-ask/3`) |

## Environment

| Variable | Purpose |
|----------|---------|
| `TTYD_RAG_DATABASE_URL` | Postgres + pgvector (from NiFi `PutDatabaseRecord`) |
| `TTYD_RAG_EMBEDDING_URL` | Same embedding HTTP as NiFi `InvokeHTTP` |
| `TTYD_RAG_EMBEDDING_MODEL` | Optional model name |
| `TTYD_RAG_TABLE` | Default `ttyd_rag_chunks` |

Without DB URL, **`local_lexical`** searches repo paraphrases (AAP-06, business rules, AJP-3 excerpt) for dev/demo.