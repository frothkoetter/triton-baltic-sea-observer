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

## Troubleshooting

**All properties invalid** (`… is not a supported property or has no Validator`):

1. NiFi node has **not** loaded the Python class (check `nifi-app.log` for `Failed to load code … EmbedPutOpenSearchVector`). Redeploy **1.2.1+** (`PropertyDescriptor` must include `description` on every property).
2. Upload all three files to the **same** extensions directory; restart or wait for auto-loader sync.
3. Processor version in Flow Designer should match **ProcessorDetails.version** on the node.

**Azure OpenAI Endpoint**: use the **resource base** only, e.g. `https://cemea-demo.openai.azure.com/` — not the full `/openai/deployments/…/embeddings?api-version=…` URL (deployment + API version are separate properties).

**HTTP Host**: Kerberos path → `https://<css-master>:9200` + Kerberos User Service. Knox path → gateway `…/cdp-proxy-api/opensearch/` + **Username/Password** (no Kerberos User Service).

**Kerberos User Service → “incompatible service configured”** (CDF Flow Designer / NiFi 2.11):

1. Use the **same** **KerberosPasswordUserService** as **FetchCDPObjectStore** (`org.apache.nifi.kerberos.KerberosPasswordUserService`), not Keytab/TicketCache-only services.
2. Service must be **ENABLED** and in the **same process group** as EmbedPut.
3. Processor **1.2.3+** references `KerberosPasswordUserService` directly (not `KerberosUserService`) to avoid Python-extension **bundle API mismatch**.
4. Re-upload `EmbedPutOpenSearchVector.py` after upgrade; if the property still fails, use **Knox** (HTTP Host gateway + Username/Password, Kerberos property empty).