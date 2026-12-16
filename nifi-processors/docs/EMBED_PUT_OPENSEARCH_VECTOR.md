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
| Azure Deployment Name | `#{nato.rag.azure.openai.deployment}` — **Portal deployment id** (e.g. `cemea-hol-text-embedding-3-large`), **not** the model name `text-embedding-3-large` |
| Azure API Version | `#{nato.rag.azure.openai.api.version}` |
| Vector Dimension | `3072` |

## OpenSearch (CSS master, like Kerberos smoke tests)

Use the **same** controller service as **FetchCDPObjectStore**:

| Property | Value |
|----------|--------|
| **HTTP Host** | `https://triton-css-master0…:9200` (`#{nato.rag.opensearch.host}`) |
| **Kerberos User Service** | `KerberosPasswordUserService` → `#{CDP Workload User}` / password on the service |
| **Certificate Path** | Optional — **1.3.2+** discovers `cm-auto-global_cacerts.pem` on the NiFi pod or uses the **NiFi JVM trustStore** (Kerberos bulk) |
| **Username / Password** | Leave **empty** when using Kerberos |
| Index / Text / Vector fields | `#{nato.rag.opensearch.index}`, `text`, `vector_embedding` |

**Knox** (`cdp-proxy-api`): omit Kerberos User Service; set **Username** / **Password** and Knox URL in **HTTP Host**.

**Python venv:** `ProcessorDetails.dependencies` installs `openai` when pip succeeds on the NiFi node. **1.2.5+** uses **stdlib HTTP** to Azure/public OpenAI when `openai` is missing (common if pip failed or venv was never built).

If you still see `rag.error` = `openai package required in NiFi Python extension venv`, upgrade **EmbedPutOpenSearchVector** + **`triton_embed_opensearch.py`** to **1.2.5+** and reload the processor.

To fix the venv instead: check `nifi-app.log` for `Failed to install` / `pip` under `EmbedPutOpenSearchVector`; ensure egress to PyPI (or mirror), disk free under `/var/opt/nifi/python/work/extensions/`; stop processor, delete its venv subdir, restart to recreate. Keep shared `upload/requirements.txt` **empty**.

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

**Azure OpenAI Endpoint**: use the **resource base** only, e.g. `https://cemea-demo.openai.azure.com/` — not the full `/openai/deployments/…/embeddings?api-version=…` URL (deployment + API version are separate properties). **1.2.6+** strips a pasted full URL automatically.

**`rag.error` SSL CERTIFICATE_VERIFY_FAILED (self-signed in chain)**:

1. **OpenSearch** (`https://…:9200`): **Certificate Path** can stay empty on CDP NiFi — **1.3.1+** loads `cm-auto-global_cacerts.pem` from the node. Use **Kerberos User Service** or **Kerberos User Service ID**; override Certificate Path only if AutoTLS uses a non-standard path.
2. **Azure embeddings** (stdlib HTTP): **1.3.4+** uses the same **CA / truststore / Insecure TLS** as OpenSearch for `urllib` to `*.openai.azure.com`. `rag.error` with `urlopen` + `CERTIFICATE_VERIFY_FAILED` is almost always **embeddings egress**, not CSS — try **Insecure TLS** = `true` briefly, or set **Certificate Path** if a corporate CA pem exists on the pod.

**`rag.error` embeddings HTTP 404 Resource not found**: almost always **wrong Deployment Name** — use the name from Azure Portal → your resource → **Deployments** (example in repo smoke test: `cemea-hol-text-embedding-3-large`), not **`text-embedding-3-large`** (`nato.rag.openai.model`). Endpoint must match the **same** resource as the API key (`#{nato.rag.azure.openai.endpoint}`).

**HTTP Host**: Kerberos path → `https://<css-master>:9200` + Kerberos User Service. Knox path → gateway `…/cdp-proxy-api/opensearch/` + **Username/Password** (no Kerberos User Service).

**Kerberos User Service drop-down empty** (CDF NiFi 2.11):

1. **Upgrade EmbedPut to 1.3.0+** — `controller_service_definition` must be **`org.apache.nifi.kerberos.KerberosUserService`** (same as FetchCDP). After reload, processor JSON should show a non-null `identifiesControllerService` / bundle (not `Requires Service: from null - null`).
2. **Picker broken on CDF (null-null)?** Ignore **Kerberos User Service** drop-down (Python limitation). **1.3.3+**: leave Username/Password empty → if the PG has **exactly one ENABLED** `KerberosPasswordUserService`, EmbedPut auto-wires it (same table as FetchCDP). Or set **Kerberos User Service Name** = **Name** column (not Type). Or **Kerberos User Service ID** = UUID from FetchCDP JSON.
3. **1.2.9** used short name `KerberosUserService` (still `identifiesControllerService: null` on some CDF builds).
4. In the **same process group** as EmbedPut, open **Controller Services** (wrench). You need an **ENABLED** `KerberosPasswordUserService` with **Kerberos Principal** = `#{CDP Workload User}` and **Kerberos Password** set (ReadyFlow parameter / Vault) — **not** blank fields on a new unused service.
5. On **FetchCDPObjectStore**, note which Kerberos service is wired; select **that same** service on EmbedPut (or paste its UUID into **Kerberos User Service ID**).
6. If there is **no** Kerberos CS in the PG, add one (+) → `KerberosPasswordUserService` → principal/password → **Enable** → then select it on EmbedPut.

**Add Service dialog → “No data to display”** (CDF / NiFi 2 Flow Designer):

1. **Wrong scope** — Do **not** use **global** *Controller Settings* (hamburger menu). Those are *Management* controller services (reporting); processors cannot use them. Use **Configure** on the **process group** that contains **FetchCDPObjectStore** and **EmbedPut** → tab **Controller Services**.
2. **Use existing ReadyFlow CS** — Technical Preview flows often **already** ship a `KerberosPasswordUserService`. On the PG **Controller Services** tab you should see a **list** (not only Add). Wire the **same** service on EmbedPut; you may not need Add at all.
3. **Parent process group** — If the tab list is empty, select the **parent** PG on the canvas → **Configure** → **Controller Services**. Child PGs inherit parent services (unless policies block inheritance).
4. **Permissions** — An empty type catalog on **(+)** often means your user lacks **view/create controller services** on that PG. Ask for modify/DFM rights on the flow PG (CDF Ranger policies).
5. **Search** — Clear the filter; search `Kerberos` or `Password`. Remove tag filters.
6. **From processor property** — Prefer **Configure** on the PG over “create new service” inside the processor property (Python processors can show an empty catalog there); pick an existing service from the drop-down after **1.2.4+**.

**“incompatible service configured”** (1.2.2–1.2.3): fixed by **1.2.4** (skips bundle API check). If it persists, use **Knox** (gateway HTTP Host + Username/Password, Kerberos property empty).