# TRITON RAG: custom OpenSearch ingest processors

Stock **PutOpenSearchVector** only supports **api.openai.com** for embeddings. TRITON provides two replacements:

| Processor | Embeddings | Index dim |
|-----------|------------|-----------|
| **EmbedPutOpenSearchVector** | Azure OpenAI or public OpenAI | **3072** (`text-embedding-3-large`) |
| **LocalEmbedPutOpenSearchVector** | HuggingFace **sentence-transformers** (no external API) | **768** (e.g. `all-MiniLM-L6-v2`) |

## Flow placement

```text
ChunkDocument / NatoRagChunkExtract (opensearch_jsonl)
    → EmbedPutOpenSearchVector          (cloud)
    → LocalEmbedPutOpenSearchVector     (air-gapped / dev)
```

Upload both `.py` files plus `triton_embed_opensearch.py` to the NiFi Python extensions directory.

---

## EmbedPutOpenSearchVector (cloud)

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

Venv dependency: `openai`

Index: `nifi-flow/opensearch/triton_ttyd_nato_rag_index_openai_3072.json`

---

## LocalEmbedPutOpenSearchVector (open source, no external API)

| Property | Parameter / notes |
|----------|-------------------|
| HuggingFace Model Name | `#{nato.rag.embedding.model}` |
| HuggingFace API Token | optional `#{nato.rag.embedding.huggingface.api.key}` |
| Vector Dimension | `768` |
| HTTP Host / Index / fields | same as cloud |

Venv dependency: `sentence-transformers` (downloads model on first run; needs disk + egress to HuggingFace hub unless cached).

Index: `nifi-flow/opensearch/triton_ttyd_nato_rag_index.json` (**768** knn)

**Do not** mix 3072 Azure index with local 768-d embeddings.

---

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