# Deploy — NiFi `NatoDoctrineRAG` → Cloudera Semantic Search

CDF **NiFi 2** RAG-Pipeline für TTYD (NATO/STANAG). **Default (ReadyFlow):** **PartitionPdf → ChunkData** (+ Jolt/SplitJson) **→ PutOpenSearchVector** mit **Embedding Model = OpenAI Model** — nicht **PartitionPdf → ChunkDocument** (JSONL nur nach **ParseDocument**). Kein separater **EmbedData**-Schritt. Siehe [`NATO_RAG_CDF_FLOW.md`](./NATO_RAG_CDF_FLOW.md).

**Processor-Bundle:** Cloudera-Python-Prozessoren müssen `org.apache.nifi` · `python-extensions` · **`2.11.0.4.13.0.2-1`** (wie Ihr Deployment) tragen — **nicht** `1.1.0` (Ghost „Missing Processor“).

## Voraussetzungen

- Cloudera Data Flow Deployment mit **NiFi 2.x** (z. B. **2.11**) und AI-Prozessoren ([CDF 2.9 Release Notes](https://docs.cloudera.com/dataflow/cloud/release-notes/topics/cdf-whats-new-290.html))
- Object Store: **FetchCDPObjectStore** / **PutCDPObjectStore** (`com.cloudera` · `nifi-cdf-objectstore-nar`) — nicht **GetCDPObjectStore** (NiFi 2 Legacy-Bundle `2.6…`)
- **Cloudera Semantic Search** (OpenSearch) Index angelegt — Mapping [`opensearch/triton_ttyd_nato_rag_index.json`](./opensearch/triton_ttyd_nato_rag_index.json) (Lucene HNSW)
- Parameter: [`nato-rag-parameter-groups.json`](./nato-rag-parameter-groups.json) + `proj_triton`
- Optional: `NatoRagChunkExtract.py` für Repo-JSON/TXT ([`nifi-processors/upload/`](../nifi-processors/upload/README.md))

## 1. Index in Semantic Search

`knn_vector.dimension` muss zum **OpenAI**- bzw. **HuggingFace**-Embedding-Modell passen:

| Modus | Index-Vorlage | Parameter |
|--------|---------------|-----------|
| **OpenAI** (Default-Build) | [`opensearch/triton_ttyd_nato_rag_index_openai_3072.json`](./opensearch/triton_ttyd_nato_rag_index_openai_3072.json) für `text-embedding-3-large` (3072) | `nato.rag.openai.model`, `nato.rag.openai.api.key` |
| **Lokal / HF** (`CDF_RAG_EMBEDDING_MODE=embed_data`) | [`opensearch/triton_ttyd_nato_rag_index.json`](./opensearch/triton_ttyd_nato_rag_index.json) (768 für MiniLM) | `nato.rag.embedding.model`, `nato.rag.embedding.huggingface.api.key` |

Index nur mit **Lucene**-Engine (CSS-Vorgabe). **PutOpenSearchVector** legt den Index bei Bedarf an (**Engine** = Lucene im Export).

## 2. Manifest & PDFs in S3

```bash
aws s3 cp cdw-analyse/ontology/rag/sources.manifest.json \
  s3://YOUR-BUCKET/triton/rag/manifest/sources.manifest.json
```

Tier-A-PDFs: nach Fetch per NiFi unter `{#nato.rag.raw.s3.prefix}` — ReadyFlow-Muster [S3 → OpenSearch](https://docs.cloudera.com/dataflow/cloud/readyflow-overview-s3-opensearch/topics/cdf-readyflow-s3-opensearch.html).

**S3-sichere Dateinamen:** Manifest-`source_id` kann Sonderzeichen enthalten (z. B. `SIPRI:CESM-not-nato-lake-2025`). **PutCDPObjectStore** hat **keine** Property „Filename“ — der Objektname kommt **nur** aus dem FlowFile-Attribut **`filename`** ([Cloudera-Doku](https://docs.cloudera.com/cfm/4.13.0/nifi-components-cfm/components/com.cloudera/nifi-cdf-objectstore-nar/2.11.0.4.13.0.0-948/org.apache.nifi.processors.hadoop.PutCDPObjectStore/)).

TRITON-Export (**SetRagAttributes**): `rag.s3_safe_id` = `${source_id:replaceAll('[^a-zA-Z0-9._-]+', '-')}`, `filename` = `${rag.s3_safe_id}.pdf`, **ArchiveRawPdf** **Directory** = `${rag.s3_safe_id}`. `rag.source_id` bleibt für OpenSearch unverändert.

**Wenn UpdateAttribute `filename` im Flow Designer nicht setzen lässt** (ReadyFlow/reserviertes Attribut, Parameter-Kollision):

| Option | Aktion |
|--------|--------|
| **A — PutCDP Directory (EL)** | Nur auf **PutCDPObjectStore**: **Directory** = `${source_id:replaceAll('[^a-zA-Z0-9._-]+', '-')}`. Zusätzlich **ExecuteScript** (oder zweites UpdateAttribute per **Advanced → Rules**) setzt `filename` auf `${rag.s3_safe_id}.pdf`, falls die UI die Property `filename` dort erlaubt. |
| **B — Konstantes Leaf** | **Directory** (Put oder UpdateAttribute) = sanitized `source_id`; **`filename`** = Literal **`source.pdf`** (ein Objekt pro Unterordner). Funktioniert, wenn die UI wenigstens ein **konstantes** `filename` erlaubt. |
| **C — ExecuteScript** | Vor PutCDP: `source_id` lesen, `safe = re.sub(r'[^a-zA-Z0-9._-]+', '-', sid)`, `session.putAttribute(ff, 'filename', safe + '.pdf')`. |
| **D — Manifest** | `source_id` ohne `:` pflegen (z. B. `SIPRI-CESM-not-nato-lake-2025`); `fetch.s3_object_key` für manuell gestagte PDFs unverändert. |

UpdateAttribute: Property **`filename`** per **+ / Add property** (dynamisch) anlegen, nicht als Parameter `#{…}` binden. **Delete Attributes Expression** darf `filename` nicht löschen.

### ChunkDocument `JSONDecodeError` (z. B. `CEPA:….pdf`)

**Symptom:** `ChunkDocument.load_docs` → `json.loads` → `Expecting value: line 1 column 2` — Inhalt ist **kein JSON Lines** (oft rohes **PDF** `%PDF…` oder **HTML** 403/429 von InvokeHTTP).

| Ursache | Fix |
|--------|-----|
| **PartitionPdf → ChunkDocument** | Falsch. **PartitionPdf** liefert Unstructured-JSON; **ChunkDocument** erwartet JSONL von **ParseDocument**. **PartitionPdf → ChunkData** (+ SplitJson/Jolt wie ReadyFlow) **oder** **ParseDocument (PDF) → ChunkDocument** (ohne PartitionPdf). |
| PartitionPdf umgangen | **Fetch/InvokeHTTP → PartitionPdf `success` → Chunk\***. |
| Kein echtes PDF | Vor PartitionPdf FlowFile prüfen: HTML/JSON-Fehlerseite → stagen (`fetch.s3_object_key`) oder Retry. |

## 3. Flow import (empfohlen)

1. CDF **Catalog → Import Flow Definition** (nicht Flow-Designer-Draft, nicht `flow-spec.json`):
   - [`proj_triton_nato_rag_flow_definition.json`](./proj_triton_nato_rag_flow_definition.json) — **eine** versionierte PG, alle Prozessoren auf `flowContents`-Root (NiFi *Download flow definition* auf einer PG)
   - [`proj_triton_nato_rag_pg_flow_definition.json`](./proj_triton_nato_rag_pg_flow_definition.json) — identisch (Alias)
   - [`proj_triton_nato_rag-v1.json`](./proj_triton_nato_rag-v1.json) — Registry-Snapshot (gleicher Flow-Inhalt + Metadaten)

**Nicht** verschachtelte Root+Kind-PG-Exports verwenden — die lösen auf manchen CDF-Instanzen *„Flow definition must contain a versioned process group“* aus. Logik liegt in PG **`proj_triton_nato_rag`** (14 Prozessoren im Default-Export); in der UI kann danach in eine Unter-PG **`NatoDoctrineRAG`** gruppiert werden.

Fehler *„must contain a versioned process group“* kommt auch von **falscher Datei** (`flow-spec.json`) oder **Flow Designer**-Import statt Catalog.

**Fallback (garantiert CDF-konform):** Flow in **NiFi / Flow Management** anlegen → PG **Version → Start version control** (NiFi Registry) → **Download flow definition** → diese Datei importieren ([CDF-Doku](https://docs.cloudera.com/dataflow/cloud/develop-flow-definitions/topics/cdf-download-flow-definition.html)).
2. Beim **Deployment** beide Parameter-Gruppen anhängen: [`nato-rag-parameter-groups.json`](./nato-rag-parameter-groups.json) **und** [`triton-parameter-groups.json`](./triton-parameter-groups.json) (`cdp_workload_user`, `CDPEnvironment`, …). Der Import-JSON enthält nur **`nato_rag`** (CDF-kompatibles Format).
3. [`nato-rag-parameter-groups.json`](./nato-rag-parameter-groups.json) Werte setzen (S3-Prefixe, OpenSearch-Host, **OpenAI API Key**, Secrets). **Sensitivity** muss zu NiFi-Properties passen:
   - **Sensitive:** `nato.rag.azure.openai.api.key`, `nato.rag.opensearch.password`, `nato.rag.openai.api.key`, ggf. `nato.rag.embedding.huggingface.api.key`
   - **Nicht sensitive:** S3-Prefixe, OpenSearch-Host/Index, `nato.rag.openai.model`, Username, Text/Vector-Feldnamen, Cron  
4. Python: hochgeladenes **`NatoRagChunkExtract.py`** + CDF AI (`PartitionPdf`, `ChunkDocument`, `PutOpenSearchVector`) — `python-extensions` · **`2.11.0.4.13.0.2-1`** (wie ReadyFlow *S3 to OpenSearch*).
5. Flow **`proj_triton_nato_rag`**: Prozessoren **einmalig aktivieren**, `TriggerIngest` starten oder CRON `#{nato.rag.ingest.cron}`.

Regenerieren nach Spec-Änderungen: `python3 build_proj_triton_nato_rag_flow.py`.

## 4. Process Group (manueller Nachbau)

Falls kein Import: UI nach [`proj_triton_nato_rag-flow-spec.json`](./proj_triton_nato_rag-flow-spec.json).

### PDF-Zweig (CDF-Standard)

| # | Processor | Hinweis |
|---|-----------|---------|
| 1 | ListS3 / FetchS3Object | Quelle PDF |
| 2 | PartitionPdf | Cloudera AI |
| 3 | ChunkDocument | Chunk size / overlap (json-lines `text` + `metadata`) |
| 4 | PutOpenSearchVector | **OpenAI Model** + `HTTP Host` / Index aus `nato.rag.opensearch.*` |

### Manifest-Zweig (TRITON)

| # | Processor | Hinweis |
|---|-----------|---------|
| 1 | **FetchCDPObjectStore** (`com.cloudera` / `nifi-cdf-objectstore-nar`) | `filename` = `sources.manifest.json` |
| 2 | SplitJson | `sources[]` |
| 3 | RouteOnAttribute | PDF vs `repo_path` |
| 4 | InvokeHTTP / FetchCDPObjectStore | Fetch |
| 5 | PartitionPdf **oder** NatoRagChunkExtract | JSON → `Output Format: opensearch_jsonl` |
| 6 | PutOpenSearchVector | wie oben |

KPI: Relationship **failure** von PutOpenSearchVector überwachen.

## Azure OpenAI

Der ReadyFlow- und TRITON-**PutOpenSearchVector** (`Embedding Model` = **OpenAI Model**) nutzt in Apache NiFi `create_embedding_service()` nur **OpenAI API Key** und **OpenAI Model** — **keine** Properties für Azure **Base URL**, **API Type** oder **API Version**. Damit zeigt der Stock-Prozessor standardmäßig auf die **öffentliche OpenAI-API**, nicht auf `*.openai.azure.com`.

| Ziel | Empfehlung |
|------|------------|
| **OpenAI (Standard)** | `nato.rag.openai.api.key` + `nato.rag.openai.model` in **PutOpenSearchVector** (wie Technical Preview ReadyFlow). |
| **Azure OpenAI** | **`PutOpenSearchVectorAzure` (1.1.0+)** — self-contained für CDF Auto-Loader + **`cm-auto-global_cacerts.pem`**. Wie Stock **PutOpenSearchVector** (LangChain + Username/Password), nur Azure-Embeddings. **`EmbedPutOpenSearchVector`** nur wenn **master:9200 + Kerberos**. Siehe `PUT_OPENSEARCH_VECTOR_AZURE.md`. |
| **Public OpenAI** | Gleicher Prozessor, API Type `openai`, Key `nato.rag.openai.api.key`. |
| **OpenSearch (CSS)** | Gleiche **ENABLED** **`KerberosPasswordUserService`** wie **FetchCDPObjectStore** → **Kerberos User Service** oder **Kerberos User Service ID** (EmbedPut **1.3.0+**). **Certificate Path** leer (EmbedPut **1.3.1+** findet `cm-auto-global_cacerts.pem` auf dem NiFi-Pod). Username/Password leer. Siehe `EMBED_PUT_OPENSEARCH_VECTOR.md`. |

Siehe [`EMBED_PUT_OPENSEARCH_VECTOR.md`](../nifi-processors/docs/EMBED_PUT_OPENSEARCH_VECTOR.md).

TTYD-Query (`QueryOpenSearchVector` / HTTP k-NN) muss dieselbe Embedding-Quelle und **Dimension** wie der Ingest-Index verwenden.

## 5. Smoke

### OpenSearch / CSS (vor NiFi)

Vom **VPN / Netz mit Zugang** zum CSS-Gateway (Cloud Agents erreichen die Sandbox-Gateway-IP oft nicht — TLS-Handshake-Timeout):

**Knox JWT (sandbox, empfohlen):** Zuerst Cluster-State mit [`example-clients/python-client-knox-jwt/`](./example-clients/python-client-knox-jwt/) (Let's Encrypt **staging** root — siehe README dort).

```bash
cd nifi-flow/scripts
pip install -r requirements-smoke.txt
export OPENSEARCH_URL='https://triton-css-gateway…/triton-css/cdp-proxy-token/opensearch'
export OPENSEARCH_JWT_TOKEN='…'
export KNOX_CA_CERT=path/to/letsencrypt-stg-root-x1.pem
export OPENSEARCH_USER='…'   # nur für cdp-proxy-api
export OPENSEARCH_PASSWORD='…'
export AZURE_OPENAI_ENDPOINT='https://cemea-demo.openai.azure.com/'
export AZURE_OPENAI_API_KEY='…'
export AZURE_OPENAI_DEPLOYMENT='cemea-hol-text-embedding-3-large'
export AZURE_OPENAI_API_VERSION='2024-02-01'
python3 opensearch_rag_smoke_test.py --recreate
```

Nur Index/k-NN ohne Azure: `python3 opensearch_rag_smoke_test.py --random-vectors --recreate`. Default-Index: `triton_ttyd_nato_rag_smoke`.

CSS **Auth**: [`docs/CSS_USER_AUTH_PBC.md`](./docs/CSS_USER_AUTH_PBC.md). **Clients** (Kerberos Python / Knox JWT): [`docs/CSS_CLIENT_SIDE_EXAMPLES.md`](./docs/CSS_CLIENT_SIDE_EXAMPLES.md). **DLS:** [`docs/DLS_SECURITY_CSS_TESTING.md`](./docs/DLS_SECURITY_CSS_TESTING.md).

### Nach Ingest

1. Ingest `AAP-06` (Glossar JSON) → OpenSearch `_count` auf Index `triton_ttyd_nato_rag` **> 0**.
2. In NiFi: **QueryOpenSearchVector** mit Testfrage „OPSEC AIS“ **oder** TTYD `GET /api/agents/ttyd/rag/search?q=OPSEC` mit `TTYD_RAG_OPENSEARCH_URL` (#332).

## 6. flow_create (Deployment)

```bash
cdp df create-deployment \
  --flow-version-crn "crn:cdp:df:REGION:ACCOUNT:flow:proj_triton_nato_rag/v.1" \
  --deployment-name "proj_triton_nato_rag" \
  --parameter-groups "file://.../triton-parameter-groups.json" \
  --parameter-groups "file://.../nato-rag-parameter-groups.json" \
  --custom-python-configuration "file://.../triton-custom-python-config.json"
```

Siehe auch [`flow_create_nato_rag.sh`](./flow_create_nato_rag.sh) (Platzhalter-CRNs).