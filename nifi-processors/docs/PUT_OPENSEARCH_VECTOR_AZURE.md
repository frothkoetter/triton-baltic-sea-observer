# PutOpenSearchVectorAzure — stock OpenSearch + Azure embeddings

Use this when your **only** gap vs ReadyFlow **PutOpenSearchVector** is **Azure OpenAI** embeddings. OpenSearch auth stays **Username / Password / Certificate Path** (Knox or basic) — **no Kerberos**, no `kinit`, no EmbedPut matrix.

Upstream stock [`PutOpenSearchVector`](https://github.com/apache/nifi-python-extensions/blob/main/src/extensions/vectorstores/PutOpenSearchVector.py) calls `create_embedding_service()` with **OpenAI API Key + Model only**, so it cannot reach `*.openai.azure.com` without code changes.

## Deploy

**CDF Python Auto-Loader** usually syncs only **`PutOpenSearchVectorAzure.py`** from the flow — **1.1.1+** is self-contained (no helper `.py` imports) and exposes all OpenSearch properties in the UI. You still need:

| File | Required |
|------|----------|
| `PutOpenSearchVectorAzure.py` | yes (use **1.1.0+**) |
| `cm-auto-global_cacerts.pem` | optional on CDP NiFi: **1.1.4+** auto-discovers CM AutoTLS; **1.1.5+** exports the **NiFi JVM trustStore** when no PEM is on disk (typical CDF flow sync of `.py` only) |

Optional: sync the whole `nifi-processors/upload/` tree (EmbedPut, chunk processors, etc.).

Processor version **1.1.2+** pulls the same pip stack as stock vectorstores: `langchain==0.1.11`, `langchain-community`, `opensearch-py==2.5.0`, `openai>=1.9.0`, **`tiktoken`** (required for `embed_documents`).

After a dependency bump, stop the processor and delete its venv  
`/var/opt/nifi/python/work/extensions/PutOpenSearchVectorAzure/<old-version>/`  
so NiFi recreates the environment on next start.

**First start:** validation may show *In the process of loading Processor code* for **30–60 seconds** while pip fills the processor venv — wait until `nifi-app.log` shows `Successfully loaded Python Processor … PutOpenSearchVectorAzure`.

After code changes, stop/start the processor or restart NiFi.

**Gate (local or CI):** `./nifi-processors/scripts/verify_cdf_upload_gate.sh` — also runs on every PR touching `nifi-processors/` (`.github/workflows/nifi-processors-gate.yml`).

## Configure (mirror stock PutOpenSearchVector)

Copy **all** OpenSearch properties from stock **PutOpenSearchVector** when swapping processors in the UI — otherwise **Index Name is required** and fields like **HTTP Host** are missing from the versioned flow (fixed in code **1.1.1+** by defining props on the processor **class** for CDF manifest).

| Property | Typical TRITON value |
|----------|---------------------|
| Azure OpenAI API Key | `#{nato.rag.azure.openai.api.key}` |
| Azure OpenAI Endpoint | `#{nato.rag.azure.openai.endpoint}` |
| Azure Deployment Name | `#{nato.rag.azure.openai.deployment}` |
| Azure API Version | `2024-02-01` |
| HTTP Host | `#{nato.rag.opensearch.host}` |
| Index Name | `#{nato.rag.opensearch.index}` |
| Username / Password | `#{nato.rag.opensearch.username}` / `#{nato.rag.opensearch.password}` |
| Text / Vector Field Name | `#{nato.rag.opensearch.text.field}` / `#{nato.rag.opensearch.vector.field}` |
| Certificate Path | Default **`cm-auto-global_cacerts.pem`** (see [`CERTIFICATE_BUNDLE.md`](../upload/CERTIFICATE_BUNDLE.md)). For Knox **`https://…`**, use the cluster CM bundle — not Python’s public CA store — or you get `CERTIFICATE_VERIFY_FAILED` / *self-signed certificate in chain*. **1.1.4+** prefers **`/opt/cloudera/AutoTLS/cm-auto-global_cacerts.pem`** on the node when present. |
| New Index Strategy | **Custom index mapping** + **Engine** Lucene + **Lucene Space Type** cosinesimil (CSS) |

Flow builder helper: `nifi-flow/build_proj_triton_nato_rag_flow.py` → `_put_opensearch_vector_azure_properties()`.

Replace the **PutOpenSearchVector** processor in the canvas with **PutOpenSearchVectorAzure**; keep upstream connections and chunk format (json-lines `text` + `metadata`).

## When you still need EmbedPutOpenSearchVector

- **CSS master `:9200` + Kerberos** (no Username/Password on HTTP Host)
- Custom `_bulk`, DLS `ranger_role`, or JVM HTTPS without LangChain

See [STOCK_VS_EMBEDPUT.md](./STOCK_VS_EMBEDPUT.md).