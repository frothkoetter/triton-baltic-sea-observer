# PutOpenSearchVectorAzure — stock OpenSearch + Azure embeddings

Use this when your **only** gap vs ReadyFlow **PutOpenSearchVector** is **Azure OpenAI** embeddings. OpenSearch auth stays **Username / Password / Certificate Path** (Knox or basic) — **no Kerberos**, no `kinit`, no EmbedPut matrix.

Upstream stock [`PutOpenSearchVector`](https://github.com/apache/nifi-python-extensions/blob/main/src/extensions/vectorstores/PutOpenSearchVector.py) calls `create_embedding_service()` with **OpenAI API Key + Model only**, so it cannot reach `*.openai.azure.com` without code changes.

## Deploy

**CDF Python Auto-Loader** usually syncs only **`PutOpenSearchVectorAzure.py`** from the flow — **1.1.0+** is self-contained (no helper `.py` imports). You still need:

| File | Required |
|------|----------|
| `PutOpenSearchVectorAzure.py` | yes (use **1.1.0+**) |
| `cm-auto-global_cacerts.pem` | yes if you use the default **Certificate Path** |

Optional: sync the whole `nifi-processors/upload/` tree (EmbedPut, chunk processors, etc.).

Processor version **1.1.0+** pulls the same pip stack as stock: `langchain==0.1.11`, `opensearch-py==2.5.0`, `openai>=1.9.0`.

**First start:** validation may show *In the process of loading Processor code* for **30–60 seconds** while pip fills the processor venv — wait until `nifi-app.log` shows `Successfully loaded Python Processor … PutOpenSearchVectorAzure`.

After code changes, stop/start the processor or restart NiFi.

**CI gate:** `cd nifi-processors && PYTHONPATH=tests:upload python3 -m unittest tests.test_nifi2_cdf_upload_gate -q`

## Configure (mirror stock PutOpenSearchVector)

| Property | Typical TRITON value |
|----------|---------------------|
| Azure OpenAI API Key | `#{nato.rag.azure.openai.api.key}` |
| Azure OpenAI Endpoint | `#{nato.rag.azure.openai.endpoint}` |
| Azure Deployment Name | `#{nato.rag.azure.openai.deployment}` |
| Azure API Version | `2024-02-01` |
| HTTP Host | Same as stock (Knox `cdp-proxy-api` or your working URL) |
| Username / Password | Same as stock |
| Certificate Path | Default **`cm-auto-global_cacerts.pem`** (bundled in `upload/`; see [`CERTIFICATE_BUNDLE.md`](../upload/CERTIFICATE_BUNDLE.md)) |
| Index / Text / Vector fields | Same as stock; use **Lucene** + **cosinesimil** custom mapping for CSS if you create indices here |

Replace the **PutOpenSearchVector** processor in the canvas with **PutOpenSearchVectorAzure**; keep upstream connections and chunk format (json-lines `text` + `metadata`).

## When you still need EmbedPutOpenSearchVector

- **CSS master `:9200` + Kerberos** (no Username/Password on HTTP Host)
- Custom `_bulk`, DLS `ranger_role`, or JVM HTTPS without LangChain

See [STOCK_VS_EMBEDPUT.md](./STOCK_VS_EMBEDPUT.md).