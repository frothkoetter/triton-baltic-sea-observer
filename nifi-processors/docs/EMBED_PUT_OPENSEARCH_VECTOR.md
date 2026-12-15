# EmbedPutOpenSearchVector (custom NiFi Python processor)

Stock **PutOpenSearchVector** only calls **api.openai.com** for embeddings. This processor embeds via **Azure OpenAI** or **OpenAI**, then **`_bulk`** indexes into Cloudera Semantic Search.

## Flow placement

```text
PartitionPdf → ChunkDocument → EmbedPutOpenSearchVector → (success)
NatoRagChunkExtract (opensearch_jsonl) → EmbedPutOpenSearchVector
```

Replace **PutOpenSearchVector** on the same connections.

## Upload to CDF NiFi

1. Copy to NiFi Python extensions path (same as `NatoRagChunkExtract.py`):
   - `EmbedPutOpenSearchVector.py`
   - `triton_embed_opensearch.py`
2. Restart / reload Python processors (NiFi creates a venv with `openai` from `ProcessorDetails.dependencies`).

## Properties (map to `nato_rag` parameters)

| Property | Example / parameter |
|----------|---------------------|
| Embedding API Type | `azure` |
| OpenAI API Key | `#{nato.rag.openai.api.key}` |
| OpenAI Model | `text-embedding-3-large` (public OpenAI only) |
| Azure OpenAI Endpoint | `https://cemea-demo.openai.azure.com/` |
| Azure Deployment Name | `cemea-hol-text-embedding-3-large` |
| Azure API Version | `2024-02-01` |
| Vector Dimension | `3072` |
| HTTP Host | `https://triton-css-master0....:9200` or Knox `cdp-proxy-api` URL |
| Index Name | `#{nato.rag.opensearch.index}` |
| Text / Vector Field | `text` / `vector_embedding` |
| Username / Password | `#{nato.rag.opensearch.username}` / password |
| Ranger Role | leave empty unless DLS roles are assigned |
| Max Chunks Per FlowFile | `0` (NDJSON batch) or `1` if one chunk per FlowFile |

## Input format

NDJSON body (same as **NatoRagChunkExtract** `opensearch_jsonl`):

```json
{"text": "…", "metadata": {"chunk_id": "…", "source_id": "…", "page_start": "42"}}
```

## Index prerequisite

Create index with **3072**-dim Lucene knn (see `nifi-flow/opensearch/triton_ttyd_nato_rag_index_openai_3072.json`) before ingest.

## Relationships

- **success** — bulk index OK; attributes `rag.chunk.count`, `rag.opensearch.status`
- **failure** — `rag.error` (embed auth, dim mismatch, bulk errors)

## Tests (dev)

```bash
cd nifi-processors && python3 -m pytest tests/test_triton_embed_opensearch.py -q
```