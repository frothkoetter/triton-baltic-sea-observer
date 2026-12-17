# Deploy — NiFi `NatoDoctrineRAG` → Cloudera Semantic Search

CDF **NiFi 2** RAG-Pipeline für TTYD (NATO/STANAG). **Default (ReadyFlow):** **PartitionPdf → ChunkDocument** (oder ChunkData + Jolt) **→ PutOpenSearchVector** mit **Embedding Model = OpenAI Model** — kein separater **EmbedData**-Schritt. Siehe [`NATO_RAG_CDF_FLOW.md`](./NATO_RAG_CDF_FLOW.md).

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

**Pfad CDP Object Store:** Unter Data Hub gehören Nutzerdaten typischerweise unter `s3a://<bucket>/data/user/<workload-user>/…`, nicht `s3a://<bucket>/user/<workload-user>/…`. `nato.rag.manifest.s3.prefix` und `nato.rag.raw.s3.prefix` müssen **diesen** Prefix inkl. abschließendem `/` enthalten.

### FetchCDPObjectStore: falscher Manifest-Pfad (`/user/…` statt `/data/user/…/rag/manifest/`)

**Symptom:** Bulletin z. B. `s3a://goes-se-sandbox/user/frothkoetter/sources.manifest.json` — es fehlen `data/` und `rag/manifest/`, obwohl im UI **Storage Location** `#{nato.rag.manifest.s3.prefix}` und **Filename** `sources.manifest.json` stehen.

**Erwartet:** `s3a://goes-se-sandbox/data/user/frothkoetter/rag/manifest/sources.manifest.json` (= aufgelöster **Storage Location** + **Filename**).

**Wenn die Parameter-Vorschau stimmt** (z. B. `#{nato.rag.manifest.s3.prefix}` → `s3a://…/data/user/…/rag/manifest/`), der Bulletin-Pfad aber `s3a://<bucket>/user/<user>/sources.manifest.json` bleibt, baut der Prozessor den Objekt-Key **anders** als die UI-Vorschau:

| Mechanismus | Details |
|-------------|---------|
| **Filename-Default** | [FetchCDPObjectStore](https://docs.cloudera.com/cfm/4.13.0/nifi-components-cfm/components/com.cloudera/nifi-cdf-objectstore-nar/2.11.0.4.13.0.0-948/org.apache.nifi.processors.hadoop.FetchCDPObjectStore/) Default **`${path}/${filename}`** (FlowFile-Attribute). ReadyFlow/Trigger setzt oft `path=user/frothkoetter` **ohne** `data/…/rag/manifest/`. |
| **Pfad-Bildung** | Effektiv `s3a://goes-se-sandbox` + `user/frothkoetter/sources.manifest.json` — passt exakt zum Fehler, auch wenn **Storage Location** im Parameter-Tooltip korrekt aussieht. |
| **Storage Location** | API `cdp-storage-location`; EL nur **JVM/Env** — für Manifest-Fetch reicht ein aufgelöster Parameter; wichtig ist die **Kombination** mit **Filename**. |

| Prüfung | Aktion |
|--------|--------|
| **Filename** | Für Manifest-Fetch **Literal** `sources.manifest.json` — **nicht** `${path}/${filename}`. TRITON-Export: [`FetchManifest`](./build_proj_triton_nato_rag_flow.py). |
| **Failure FlowFile** | Provenance / Queue: Attribute `path`, `filename`, `objectstore.failure.reason` — bei Default-EL steht `path=user/frothkoetter`. |
| Parameter-Kontext | Gruppe **`nato_rag`**, `nato.rag.manifest.s3.prefix` mit **`/data/user/…/rag/manifest/`** und trailing `/` |
| Smoke | Objekt unter `…/manifest/sources.manifest.json`; `nato.rag.raw.s3.prefix` analog `…/rag/raw/` |

**Bucket-Root + voller Key in Filename (falsch):** Storage Location `s3a://goes-se-sandbox/` und Filename `data/user/…/manifest/sources.manifest.json` führt bei FetchCDP oft zu  
`s3a://…/user/<workload-user>/data/user/…/manifest/sources.manifest.json` — CDP hängt **`user/frothkoetter/`** vor relative Keys. **Nicht** den kompletten Pfad nur in Filename packen.

**Richtig:**

| Storage Location | Filename |
|------------------|----------|
| `s3a://goes-se-sandbox/data/user/frothkoetter/rag/manifest/` (oder `#{nato.rag.manifest.s3.prefix}`) | Literal **`sources.manifest.json`** |

Kurztest: Storage Location = voller Verzeichnis-Prefix inkl. `/data/…/manifest/`, Filename nur `sources.manifest.json`, kein `${path}/${filename}`.

**Symptom bleibt `…/user/<user>/sources.manifest.json` trotz korrektem Storage + Literal-Filename:** Zur Laufzeit gilt fast immer noch **`filename` = `${path}/${filename}`** (ReadyFlow-Default), und **Storage Location** ist nur Datalake/Bucket (`s3a://goes-se-sandbox/`), nicht Ihr `…/data/…/manifest/`-Prefix. Die UI-Anzeige kann stimmen, der **persistierte** Processor-State oder das **laufende Deployment** oft nicht.

| Schritt | Aktion |
|--------|--------|
| 1 | Fetch **stoppen** → Configure → **Filename** explizit auf `sources.manifest.json` setzen → **Apply** → erneut starten (CDF: Flow-Version / Deployment synchronisieren, nicht nur Flow Designer Draft). |
| 2 | `failure`-Queue: Attribute **`path`** / **`filename`** prüfen — bei Default-EL: `path=user/frothkoetter`, `filename=sources.manifest.json`. |
| 3 | **Workaround** (upstream **UpdateAttribute** vor Fetch): `path` = `data/user/frothkoetter/rag/manifest`, `filename` = `sources.manifest.json`; Fetch **Storage Location** = `s3a://goes-se-sandbox`, **Filename** = `${path}/${filename}` (ListCDP-Muster). |
| 4 | Alternativ **ListCDPObjectStore** auf `…/manifest/` → Fetch mit Default-EL (Cloudera RAZ-Ingest). |
| 5 | Processor-JSON exportieren: `cdp-storage-location` und `filename` für id `fd3ebc79-…` müssen exakt so stehen wie in der UI. |

### Manifest-Fetch: korrekter Pfad, **403 Forbidden** / `AccessDeniedException`

**Symptom:** `getFileStatus on s3a://…/data/user/…/rag/manifest/sources.manifest.json` → `S3Exception: Forbidden`; Relationship oft **`comms.failure`** (wie transient behandeln, nach Policy-Fix erneut triggern).

**Bedeutung:** NiFi-Pfad und Filename stimmen; der **Kerberos-/Workload-Principal** des Fetch (z. B. `frothkoetter` über **KerberosPasswordUserService** / `cdp_workload_user`) darf über **IDBroker → IAM** bzw. **Ranger/RAZ** **nicht** `s3:GetObject` (und ggf. `s3:ListBucket` auf Prefix) auf diesen Key.

| Prüfung | Aktion |
|--------|--------|
| Identität | Auf dem **FetchCDP**-Prozessor: gleicher **Kerberos User Service** wie andere funktionierende Object-Store-Steps; Principal = Deployment-`cdp_workload_user`. |
| Ranger / RAZ | Policy für **Object Store** / `goes-se-sandbox`: **Read** auf `data/user/<workload>/rag/manifest/*` (und `…/raw/*` für den PDF-Zweig). |
| Upload vs NiFi | Manifest mit **derselben** Identität hochladen, mit der NiFi liest (CDSW/`hdfs dfs -put`, nicht nur persönlicher AWS-Key auf anderen Prefix). |
| KMS | Wenn Bucket SSE-KMS: IAM-Role der NiFi-Workload braucht `kms:Decrypt` auf den Key. |
| Smoke | Als Workload-User auf dem Data Services Cluster: `hdfs dfs -cat s3a://goes-se-sandbox/data/user/frothkoetter/rag/manifest/sources.manifest.json` (oder `aws s3 cp` mit assumierter DL-Rolle). 403 dort → Policy fixen, nicht NiFi. |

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
   - **Sensitive:** `nato.rag.opensearch.password`, `nato.rag.openai.api.key`, ggf. `nato.rag.embedding.huggingface.api.key`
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
| **Azure OpenAI** | **`EmbedPutOpenSearchVector` (≥1.2.5)** + `triton_embed_opensearch.py`: **Azure OpenAI API Key** = `nato.rag.azure.openai.api.key`. Embeddings laufen auch ohne `openai`-pip (stdlib HTTP). |
| **Public OpenAI** | Gleicher Prozessor, API Type `openai`, Key `nato.rag.openai.api.key`. |
| **OpenSearch (CSS)** | Stock **PutOpenSearchVector** hat **kein** Kerberos — nur Username/Password/CA (passt nicht zu FetchCDP **:9200**). **EmbedPut 1.3.10+**: ENABLED **`KerberosPasswordUserService`** in der PG wie FetchCDP; **Kerberos Service Override** leer (Auto-Wire); **Certificate Path** leer. Siehe `EMBED_PUT_OPENSEARCH_VECTOR.md`. |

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