# TRITON RAG: EmbedPutOpenSearchVector (Azure / OpenAI)

Comparison with Apache NiFi stock **PutOpenSearchVector** ([NIFI-12831](https://github.com/apache/nifi/commit/b608e5a2f0), [nifi-python-extensions](https://github.com/apache/nifi-python-extensions)): [**STOCK_VS_EMBEDPUT.md**](./STOCK_VS_EMBEDPUT.md).

Stock **PutOpenSearchVector** only supports **api.openai.com** (or Hugging Face) for embeddings and **basic auth** to OpenSearch. Use **EmbedPutOpenSearchVector** for **Azure OpenAI** or public **OpenAI**, then bulk-index into Cloudera Semantic Search with **Kerberos** or Knox.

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

1. **OpenSearch** (`https://…:9200`): **Certificate Path** — leave empty on CDP NiFi (**1.3.1+** auto CA + JVM trustStore). Override only for non-standard AutoTLS paths. Kerberos: **1.3.5+** uses **Kerberos User Service Hint** (UUID or PG Name) when the CS drop-down is broken; or auto-wire when exactly one ENABLED Kerberos CS exists in the PG.
2. **Azure embeddings TLS**: `urlopen` + `CERTIFICATE_VERIFY_FAILED` = Azure egress (not CSS). **1.3.6+** uses JVM HTTPS for embeddings; **1.3.8+** fixes Py4J `HttpsURLConnection.isInstance` (`rag.error` mentioning `isInstance does not exist in the JVM`). Until then: **Insecure TLS** = `true`, or stay on 1.3.5 without JVM embed path.

**`rag.error` `'JavaPackage' object is not callable`** (Azure JVM HTTPS / Insecure TLS on CDF):

Py4J on CDF NiFi may not treat `java.io.File`, `java.net.URL`, or Apache `SSLContexts.custom()` as constructors (NiFi Python classpath). Deploy **`triton_opensearch_kerberos.py`** from **EmbedPut 1.3.16+** (`javax.net.ssl` trust-all fallback, `Class.forName` URL/File, `rag.jvm.helper` on failures). If the processor shows **1.3.16** but `rag.jvm.helper` is missing or older, the helper `.py` on the node was not redeployed.

**`rag.error` `'bytes' object does not support item assignment`** or **`'str' object has no attribute 'getBytes'`** (Kerberos bulk or Azure JVM embed):

Py4J on CDF NiFi does not behave like desktop Py4J: Java `byte[]` can be **immutable** Python `bytes`, and `java.lang.String(...)` often becomes a Python `str`. Deploy **`triton_opensearch_kerberos.py`** from **EmbedPut 1.3.12+** (writes POST bodies via `OutputStream.write(int)` / `ByteArrayOutputStream`, no index-assign or `String.getBytes`).

**`rag.error` embeddings HTTP 404 Resource not found**: almost always **wrong Deployment Name** — use the name from Azure Portal → your resource → **Deployments** (example in repo smoke test: `cemea-hol-text-embedding-3-large`), not **`text-embedding-3-large`** (`nato.rag.openai.model`). Endpoint must match the **same** resource as the API key (`#{nato.rag.azure.openai.endpoint}`).

**HTTP Host**: Kerberos path → `https://<css-master>:9200` + Kerberos User Service. Knox path → gateway `…/cdp-proxy-api/opensearch/` + **Username/Password** (no Kerberos User Service).

**Knox `rag.error` HTML 500 / `Service connectivity error` on `_bulk` but curl works:**

EmbedPut **1.3.17+** uses `refresh=true` on `cdp-proxy-api` / `cdp-proxy-token` URLs (not `refresh=wait_for`, which can break Knox → CSS). **1.3.18+** sets `rag.opensearch.bulk.url` / `bulk.bytes` on failures; never Kerberos-bulk to Knox hosts.

**Live probe (run on the NiFi worker / same network as the flow):**

```bash
cd nifi-processors
export OPENSEARCH_HOST='#{same as HTTP Host}'
export OPENSEARCH_USER PASSWORD INDEX …
export VECTOR_DIM=3072
PYTHONPATH=upload python3 scripts/embedput_knox_bulk_probe.py
```

If **empty-vector curl** works from a laptop but **3072 probe** fails on the NiFi node, suspect payload size or node egress. If probe **succeeds** but the processor fails, compare `rag.opensearch.bulk.url` on the failure FF (must contain `refresh=true`, not `wait_for`).

**Knox `_bulk` 500 with ~20KB k-NN JSON (3072-d) but tiny bulk OK:**

TRITON sandbox Knox often returns `Service connectivity error` / `NonRepeatableRequestException` on `POST …/_bulk` with full embedding vectors. EmbedPut **1.3.19+** indexes via **`PUT …/{index}/_doc/{id}`** per chunk on `cdp-proxy-api` / `cdp-proxy-token` hosts (`rag.opensearch.bulk.url` shows `_doc/{id}`). Verify with:

```bash
curl -sS -u USER:PASS -H 'Content-Type: application/json' -X PUT \
  'https://…/cdp-proxy-api/opensearch/triton-index/_doc/knox-smoke-3072?refresh=true' \
  --data-binary @/tmp/doc.json
```

where `doc.json` is the same body as the second NDJSON line in bulk (no `_id` field).

**Kerberos User Service drop-down empty** (CDF NiFi 2.11):

1. **EmbedPut 1.3.7+** — Kerberos property uses `org.apache.nifi.controller.ControllerService` on CDF Python so you can select the PG **KerberosPasswordUserService** without **Incompatible Service Configured** (1.3.5–1.3.6 used `KerberosUserService` FQN for manifest; that breaks bundle pairing with `nifi-kerberos-user-service-nar`). After upgrade: **clear** Kerberos User Service, then re-pick the ENABLED password service (same as FetchCDP).
2. **CDF Kerberos UI (Add Service → “No data to display”)** — normal on Flow Designer Python processors; **do not** add a new service from the processor. Ensure an **ENABLED** `KerberosPasswordUserService` exists on the PG **Controller Services** tab (ReadyFlow / same as FetchCDP). On **EmbedPut 1.3.9+** the broken **Kerberos User Service** picker is hidden; leave **Kerberos Service Override** (Hint) **empty** when only one ENABLED Kerberos CS exists — runtime **auto-wire** handles login.
3. **1.2.9** used short name `KerberosUserService` (still `identifiesControllerService: null` on some CDF builds).
4. In the **same process group** as EmbedPut, open **Controller Services** (wrench). You need an **ENABLED** `KerberosPasswordUserService` with **Kerberos Principal** = `#{CDP Workload User}` and **Kerberos Password** set (ReadyFlow parameter / Vault) — **not** blank fields on a new unused service.
5. **EmbedPut 1.3.21+ (CDF Python):** Prefer **Kerberos User Service** = same ENABLED `KerberosPasswordUserService` as FetchCDP (`asControllerService` — `rag.kerberos.cs.wired=true`). If **`rag.kerberos.cs.wired=false`**, the processor is **not** using the FetchCDP CS; `kinit` uses EmbedPut’s Principal/Password fields only — fix wiring first. If the drop-down is empty, set **Kerberos Principal** / **Password** to the **exact** parameter expressions on that CS (not a copy/paste of the resolved principal string). **`rag.kerberos.cs.lookup=false`** only means `ControllerServiceLookup` is missing (normal on Python); override UUID still does not work without lookup. **`Cryptosystem internal error` / Pre-authentication failed on `kinit-cache`:** wrong password, stale parameter, or pod krb5/crypto — not OpenSearch. Compare shell `kinit -E` on **dfx-nifi-0** with the CS principal + password; check `rag.kerberos.password.len`, `rag.kerberos.principal.realm`, `rag.kerberos.fix`. Deploy **1.3.31+** (EL resolution + transform CS retry) and **`triton_nifi_kerberos.py`** from the char[] fix.

**Validate Kerberos before ingest (NiFi JVM classloader + login + 3072 `_bulk`):**

1. Upload the **full** `nifi-processors/upload/` tree (LiveTest imports the same helpers as EmbedPut).
2. Add **EmbedPutKerberosLiveTest** in the **same process group**, mirror EmbedPut: **HTTP Host**, **Index Name**, **Kerberos Principal/Password**, **Certificate Path** / **Insecure TLS**.
3. Wire **GenerateFlowFile** → **EmbedPutKerberosLiveTest** (single run). **1.1.0+** runs the matrix in **`transform`** (PG `#{CDP…}` parameters); older builds ran in `onScheduled` — still **Stop/Start** after property/deploy changes.
4. Success FlowFile JSON must show `"ok": true` with steps `classloader` (no `MISSING`), `login` (`ok: true`), `bulk_3072` (`http_status` &lt; 400). On failure read **`blockers`** + **`steps.login_paths`** (`kinit` is the real gate on CDF Python; `configuration_util` / `jaas_callback` are expected broken on Py4J). EmbedPut **1.3.29+** `rag.error` is **kinit-only** (no misleading ConfigurationUtil append). Attribute `rag.kerberos.matrix.ok` = `true`.
5. **CDF `app-log` / diagnostics bundle:** `PropertyDescriptor … 'description'` → **1.0.3+**. `unexpected keyword argument 'jvm'` → **1.0.4+**. **All properties invalid** (`not a supported property or has no Validator`) → **Ghost processor** (Python class not loaded): deploy full `upload/` (`triton_kerberos_live_matrix.py`, `triton_nifi_kerberos.py`, `triton_opensearch_kerberos.py`, `triton_embed_opensearch.py`, `triton_tls_ca.py`), version **1.0.5+**, read `app-log` for `Failed to load … EmbedPutKerberosLiveTest`, then **remove and re-add** the processor from the palette. EmbedPut `toCharArray` → **1.3.29+** `triton_nifi_kerberos.py`. LiveTest matrix `PasswordCallback` / `'list' object has no attribute '_get_object_id'` → redeploy **`triton_nifi_kerberos.py`** + **`triton_opensearch_kerberos.py`** (Java `char[]` via `String.toCharArray` or `reflect.Array.set`, never Python `list` or `ord` index assign) + **EmbedPutKerberosLiveTest 1.0.6+** (`onScheduled` exception → JSON body, `rag.kerberos.matrix.chars`). **“Cannot create Provenance Event Record because FlowFile Size is not set”** when viewing queue content → **1.0.8+** writes matrix JSON as **UTF-8 bytes** (same as EmbedPut); **1.0.9+** also reads the incoming FlowFile in `transform` (CDF provenance). If View content still fails, use queue **Attributes** (`rag.kerberos.matrix.blockers` / `.error`) or wire **failure** → **LogContent**. **`kerberos_principal_missing_@REALM`** with `#{CDP Workload User}` on Principal → **1.0.9+** resolves EL; **1.1.0+** resolves per FlowFile in `transform` (1.0.8 used raw `getValue()` and kinit saw the literal `#{…}` string).
6. CDSW / shell (host `kinit` only, no JVM): `PYTHONPATH=upload python3 scripts/embedput_kerberos_live_matrix.py` then `embedput_live_regression.py` if `host_kinit` passed — **does not** replace step 2–4 on NiFi.
7. When the drop-down **does** work, prefer **Kerberos User Service** wired to the same `KerberosPasswordUserService` as FetchCDP.

**Add Service dialog → “No data to display”** (CDF / NiFi 2 Flow Designer):

1. **Wrong scope** — Do **not** use **global** *Controller Settings* (hamburger menu). Those are *Management* controller services (reporting); processors cannot use them. Use **Configure** on the **process group** that contains **FetchCDPObjectStore** and **EmbedPut** → tab **Controller Services**.
2. **Use existing ReadyFlow CS** — Technical Preview flows often **already** ship a `KerberosPasswordUserService`. On the PG **Controller Services** tab you should see a **list** (not only Add). Wire the **same** service on EmbedPut; you may not need Add at all.
3. **Parent process group** — If the tab list is empty, select the **parent** PG on the canvas → **Configure** → **Controller Services**. Child PGs inherit parent services (unless policies block inheritance).
4. **Permissions** — An empty type catalog on **(+)** often means your user lacks **view/create controller services** on that PG. Ask for modify/DFM rights on the flow PG (CDF Ranger policies).
5. **Search** — Clear the filter; search `Kerberos` or `Password`. Remove tag filters.
6. **From processor property** — Prefer **Configure** on the PG over “create new service” inside the processor property (Python processors can show an empty catalog there); pick an existing service from the drop-down after **1.2.4+**.

**“Incompatible Service Configured”** — (a) stale reference after descriptor change: **clear** Kerberos User Service and re-select, or leave empty and use **Hint** / auto-wire; (b) on **1.3.5–1.3.6** with `KerberosUserService` FQN: deploy **1.3.7+**; (c) wrong type: pick **KerberosPasswordUserService** instance, not Keytab/TicketCache unless you know it works. Knox fallback: HTTP Host gateway + Username/Password, Kerberos empty.