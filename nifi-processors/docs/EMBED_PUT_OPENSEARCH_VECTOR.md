# TRITON RAG: EmbedPutOpenSearchVector (Azure / OpenAI)

Stock **PutOpenSearchVector** only supports **api.openai.com** for embeddings. Use **EmbedPutOpenSearchVector** for **Azure OpenAI** or public **OpenAI**, then bulk-index into Cloudera Semantic Search.

| Processor | Embeddings | Index dim |
|-----------|------------|-----------|
| **EmbedPutOpenSearchVector** | Azure OpenAI or public OpenAI | **3072** (`text-embedding-3-large`) |

## Flow placement

```text
ChunkDocument / NatoRagChunkExtract (opensearch_jsonl)
    → EmbedPutOpenSearchVector
```

Upload `EmbedPutOpenSearchVector.py` plus `triton_embed_opensearch.py` to the NiFi Python extensions directory.

## Properties

| Property | Parameter / notes |
|----------|-------------------|
| Embedding API Type | `azure` (default) or `openai` |
| **Azure OpenAI API Key** | `#{nato.rag.azure.openai.api.key}` |
| Azure OpenAI Endpoint | `#{nato.rag.azure.openai.endpoint}` |
| Azure Deployment Name | `#{nato.rag.azure.openai.deployment}` |
| Azure API Version | `#{nato.rag.azure.openai.api.version}` |
| **OpenAI API Key** | `#{nato.rag.openai.api.key}` — **public OpenAI only** |
| OpenAI Model | `#{nato.rag.openai.model}` when type = `openai` |
| Vector Dimension | `3072` |
| HTTP Host / Index / fields | `#{nato.rag.opensearch.*}` |

Venv dependency: `openai` (~50 MB on the NiFi python work volume).

Index: `nifi-flow/opensearch/triton_ttyd_nato_rag_index_openai_3072.json`

## Input format

NDJSON per line:

```json
{"text": "…", "metadata": {"chunk_id": "…", "source_id": "…"}}
```

## Relationships

- **success** — `rag.chunk.count` set  
- **failure** — `rag.error`

## Tests

```bash
cd nifi-processors && python3 -m unittest tests.test_triton_embed_opensearch -q
```