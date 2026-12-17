# TRITON RAG: EmbedPutOpenSearchVector (Azure / OpenAI)

## vs Cloudera stock **PutOpenSearchVector** (`python-extensions` **2.11.0.4.13.0.2-1**)

CDF ships **org.apache.nifi** / **python-extensions** **PutOpenSearchVector** (ReadyFlow *S3 to OpenSearch*). Its documented properties are embedding-centric and **do not include any Kerberos controller service**:

| Topic | Stock **PutOpenSearchVector** | **EmbedPutOpenSearchVector** (upload) |
|--------|-------------------------------|----------------------------------------|
| Bundle | `python-extensions` `2.11.0.4.13.0.2-1` (NiFi registry) | Your extension dir + `triton_*.py` (**1.3.10+**) |
| Embeddings | **OpenAI Model** / **HuggingFace** (+ keys) in-processor | **Azure OpenAI** (deployment, API version) or public OpenAI |
| OpenSearch auth | **Username**, **Password**, **Certificate Path** only | **Kerberos** to CSS `:9200` (auto-wire PG `KerberosPasswordUserService`), or Knox **Username/Password** |
| HTTP Host default | `http://localhost:9200` | `https://…css-master…:9200` (Kerberos) |
| Vector field default | `vector_field` | `vector_embedding` (TTYD index mapping) |
| Index creation | Built-in k-NN index strategies | Index must exist (e.g. `triton_ttyd_nato_rag` JSON) |

Use **stock PutOpenSearchVector** for demos with **local OpenSearch + basic auth** or public OpenAI only. Use **EmbedPut** for **Technical Preview** ingest on CDP: same PG as **FetchCDPObjectStore**, **Azure OpenAI** embeddings, **SPNEGO** to Cloudera Semantic Search master **:9200**.

| Processor | Embeddings | OpenSearch auth | Index dim |
|-----------|------------|-----------------|-----------|
| **EmbedPutOpenSearchVector** | Azure OpenAI or public OpenAI | Kerberos (auto-wire) + CA, or Knox Basic | **3072** |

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
| **Kerberos Service Override** | Usually **empty** — auto-wire sole ENABLED `KerberosPasswordUserService` in PG (stock processor has **no** Kerberos property) |
| **Certificate Path** | Optional — **1.3.2+** auto CA + JVM trustStore |
| **Username / Password** | Leave **empty** for Kerberos `:9200`; stock **PutOpenSearchVector** uses these instead |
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

1. **OpenSearch** (`https://…:9200`): **Certificate Path** — leave empty on CDP NiFi (**1.3.1+** auto CA + JVM trustStore). Override only for non-standard AutoTLS paths. Kerberos: **1.3.5+** uses **Kerberos User Service Hint** (UUID or PG Name) when the CS drop-down is broken; or auto-wire when exactly one ENABLED Kerberos CS exists in the PG.
2. **Azure embeddings TLS**: `urlopen` + `CERTIFICATE_VERIFY_FAILED` = Azure egress (not CSS). **1.3.6+** uses JVM HTTPS for embeddings; **1.3.8+** fixes Py4J `HttpsURLConnection.isInstance` (`rag.error` mentioning `isInstance does not exist in the JVM`). Until then: **Insecure TLS** = `true`, or stay on 1.3.5 without JVM embed path.

**`rag.error` embeddings HTTP 404 Resource not found**: almost always **wrong Deployment Name** — use the name from Azure Portal → your resource → **Deployments** (example in repo smoke test: `cemea-hol-text-embedding-3-large`), not **`text-embedding-3-large`** (`nato.rag.openai.model`). Endpoint must match the **same** resource as the API key (`#{nato.rag.azure.openai.endpoint}`).

**HTTP Host**: Kerberos path → `https://<css-master>:9200` + Kerberos User Service. Knox path → gateway `…/cdp-proxy-api/opensearch/` + **Username/Password** (no Kerberos User Service).

**Kerberos User Service drop-down empty** (CDF NiFi 2.11):

1. **EmbedPut 1.3.7+** — Kerberos property uses `org.apache.nifi.controller.ControllerService` on CDF Python so you can select the PG **KerberosPasswordUserService** without **Incompatible Service Configured** (1.3.5–1.3.6 used `KerberosUserService` FQN for manifest; that breaks bundle pairing with `nifi-kerberos-user-service-nar`). After upgrade: **clear** Kerberos User Service, then re-pick the ENABLED password service (same as FetchCDP).
2. **CDF Kerberos UI (Add Service → “No data to display”)** — normal on Flow Designer Python processors; **do not** add a new service from the processor. Ensure an **ENABLED** `KerberosPasswordUserService` exists on the PG **Controller Services** tab (ReadyFlow / same as FetchCDP). On **EmbedPut 1.3.9+** the broken **Kerberos User Service** picker is hidden; leave **Kerberos Service Override** (Hint) **empty** when only one ENABLED Kerberos CS exists — runtime **auto-wire** handles login.
3. **1.2.9** used short name `KerberosUserService` (still `identifiesControllerService: null` on some CDF builds).
4. In the **same process group** as EmbedPut, open **Controller Services** (wrench). You need an **ENABLED** `KerberosPasswordUserService` with **Kerberos Principal** = `#{CDP Workload User}` and **Kerberos Password** set (ReadyFlow parameter / Vault) — **not** blank fields on a new unused service.
5. On **FetchCDPObjectStore**, note which Kerberos service is wired; select it on EmbedPut when the drop-down works, or paste its UUID into **Kerberos User Service Hint**.
6. If there is **no** Kerberos CS in the PG, add one (+) → `KerberosPasswordUserService` → principal/password → **Enable** → then select it on EmbedPut.

**Add Service dialog → “No data to display”** (CDF / NiFi 2 Flow Designer):

1. **Wrong scope** — Do **not** use **global** *Controller Settings* (hamburger menu). Those are *Management* controller services (reporting); processors cannot use them. Use **Configure** on the **process group** that contains **FetchCDPObjectStore** and **EmbedPut** → tab **Controller Services**.
2. **Use existing ReadyFlow CS** — Technical Preview flows often **already** ship a `KerberosPasswordUserService`. On the PG **Controller Services** tab you should see a **list** (not only Add). Wire the **same** service on EmbedPut; you may not need Add at all.
3. **Parent process group** — If the tab list is empty, select the **parent** PG on the canvas → **Configure** → **Controller Services**. Child PGs inherit parent services (unless policies block inheritance).
4. **Permissions** — An empty type catalog on **(+)** often means your user lacks **view/create controller services** on that PG. Ask for modify/DFM rights on the flow PG (CDF Ranger policies).
5. **Search** — Clear the filter; search `Kerberos` or `Password`. Remove tag filters.
6. **From processor property** — Prefer **Configure** on the PG over “create new service” inside the processor property (Python processors can show an empty catalog there); pick an existing service from the drop-down after **1.2.4+**.

**“Incompatible Service Configured”** — (a) stale reference after descriptor change: **clear** Kerberos User Service and re-select, or leave empty and use **Hint** / auto-wire; (b) on **1.3.5–1.3.6** with `KerberosUserService` FQN: deploy **1.3.7+**; (c) wrong type: pick **KerberosPasswordUserService** instance, not Keytab/TicketCache unless you know it works. Knox fallback: HTTP Host gateway + Username/Password, Kerberos empty.