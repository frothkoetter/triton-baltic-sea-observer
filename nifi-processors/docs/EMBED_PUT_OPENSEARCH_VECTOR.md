# TRITON RAG: EmbedPutOpenSearchVector (Azure / OpenAI)

Stock **PutOpenSearchVector** only supports **api.openai.com** for embeddings. Use **EmbedPutOpenSearchVector** for **Azure OpenAI** or public **OpenAI**, then bulk-index into Cloudera Semantic Search.

| Processor | Embeddings | OpenSearch auth | Index dim |
|-----------|------------|-----------------|-----------|
| **EmbedPutOpenSearchVector** | Azure OpenAI or public OpenAI | **Kerberos User Service** + CA, or Knox Basic | **3072** |

## Flow placement

```text
FetchCDPObjectStore (KerberosPasswordUserService)
    → … → ChunkDocument / NatoRagChunkExtract
    → EmbedPutOpenSearchVector
```

Upload to NiFi Python extensions (same directory):

- `EmbedPutOpenSearchVector.py`
- `triton_embed_opensearch.py`
- `triton_opensearch_kerberos.py`

## Embeddings (Azure)

| Property | Parameter / notes |
|----------|-------------------|
| Embedding API Type | `azure` (default) or `openai` |
| **Azure OpenAI API Key** | `#{nato.rag.azure.openai.api.key}` |
| Azure OpenAI Endpoint | `#{nato.rag.azure.openai.endpoint}` |
| Azure Deployment Name | `#{nato.rag.azure.openai.deployment}` |
| Azure API Version | `#{nato.rag.azure.openai.api.version}` |
| Vector Dimension | `3072` |

## OpenSearch (CSS master, like Kerberos smoke tests)

Use the **same** controller service as **FetchCDPObjectStore**:

| Property | Value |
|----------|--------|
| **HTTP Host** | `https://triton-css-master0…:9200` (`#{nato.rag.opensearch.host}`) |
| **Kerberos User Service** | `KerberosPasswordUserService` → `#{CDP Workload User}` / password on the service |
| **Certificate Path** | Cluster CA on the NiFi node (e.g. `cm-auto-global_cacerts.pem`) |
| **Username / Password** | Leave **empty** when using Kerberos |
| Index / Text / Vector fields | `#{nato.rag.opensearch.index}`, `text`, `vector_embedding` |

**Knox** (`cdp-proxy-api`): omit Kerberos User Service; set **Username** / **Password** and Knox URL in **HTTP Host**.

Venv dependency: `openai` (~50 MB).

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