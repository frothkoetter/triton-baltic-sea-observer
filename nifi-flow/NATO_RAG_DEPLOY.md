# Deploy — NiFi `NatoDoctrineRAG` → Cloudera Semantic Search

CDF **NiFi 2** RAG-Pipeline für TTYD (NATO/STANAG). Primär: **PartitionPdf → ChunkDocument** (NiFi **2.11**; früher ChunkData) **→ EmbedData → PutOpenSearchVector** — siehe [`NATO_RAG_CDF_FLOW.md`](./NATO_RAG_CDF_FLOW.md).

**Processor-Bundle:** Cloudera-Python-Prozessoren müssen `org.apache.nifi` · `python-extensions` · **`2.11.0.4.13.0.2-1`** (wie Ihr Deployment) tragen — **nicht** `1.1.0` (Ghost „Missing Processor“).

## Voraussetzungen

- Cloudera Data Flow Deployment mit **NiFi 2.x** (z. B. **2.11**) und AI-Prozessoren ([CDF 2.9 Release Notes](https://docs.cloudera.com/dataflow/cloud/release-notes/topics/cdf-whats-new-290.html))
- Object Store: **FetchCDPObjectStore** / **PutCDPObjectStore** (`com.cloudera` · `nifi-cdf-objectstore-nar`) — nicht **GetCDPObjectStore** (NiFi 2 Legacy-Bundle `2.6…`)
- **Cloudera Semantic Search** (OpenSearch) Index angelegt — Mapping [`opensearch/triton_ttyd_nato_rag_index.json`](./opensearch/triton_ttyd_nato_rag_index.json) (Lucene HNSW)
- Parameter: [`nato-rag-parameter-groups.json`](./nato-rag-parameter-groups.json) + `proj_triton`
- Optional: `NatoRagChunkExtract.py` für Repo-JSON/TXT ([`nifi-processors/upload/`](../nifi-processors/upload/README.md))

## 1. Index in Semantic Search

Dimension `vector_embedding` muss zu **EmbedData**-Modell passen (Default-Vorlage: 768). Index nur mit **Lucene**-Engine (CSS-Vorgabe).

## 2. Manifest & PDFs in S3

```bash
aws s3 cp cdw-analyse/ontology/rag/sources.manifest.json \
  s3://YOUR-BUCKET/triton/rag/manifest/sources.manifest.json
```

Tier-A-PDFs: nach Fetch per NiFi unter `{#nato.rag.raw.s3.prefix}` — ReadyFlow-Muster [S3 → OpenSearch](https://docs.cloudera.com/dataflow/cloud/readyflow-overview-s3-opensearch/topics/cdf-readyflow-s3-opensearch.html).

## 3. Flow import (empfohlen)

1. CDF **Catalog → Import Flow Definition** (nicht Flow-Designer-Draft, nicht `flow-spec.json`):
   - [`proj_triton_nato_rag_flow_definition.json`](./proj_triton_nato_rag_flow_definition.json) — **eine** versionierte PG, alle Prozessoren auf `flowContents`-Root (NiFi *Download flow definition* auf einer PG)
   - [`proj_triton_nato_rag_pg_flow_definition.json`](./proj_triton_nato_rag_pg_flow_definition.json) — identisch (Alias)
   - [`proj_triton_nato_rag-v1.json`](./proj_triton_nato_rag-v1.json) — Registry-Snapshot (gleicher Flow-Inhalt + Metadaten)

**Nicht** verschachtelte Root+Kind-PG-Exports verwenden — die lösen auf manchen CDF-Instanzen *„Flow definition must contain a versioned process group“* aus. Logik liegt in PG **`proj_triton_nato_rag`** (15 Prozessoren); in der UI kann danach in eine Unter-PG **`NatoDoctrineRAG`** gruppiert werden.

Fehler *„must contain a versioned process group“* kommt auch von **falscher Datei** (`flow-spec.json`) oder **Flow Designer**-Import statt Catalog.

**Fallback (garantiert CDF-konform):** Flow in **NiFi / Flow Management** anlegen → PG **Version → Start version control** (NiFi Registry) → **Download flow definition** → diese Datei importieren ([CDF-Doku](https://docs.cloudera.com/dataflow/cloud/develop-flow-definitions/topics/cdf-download-flow-definition.html)).
2. Beim **Deployment** beide Parameter-Gruppen anhängen: [`nato-rag-parameter-groups.json`](./nato-rag-parameter-groups.json) **und** [`triton-parameter-groups.json`](./triton-parameter-groups.json) (`cdp_workload_user`, `CDPEnvironment`, …). Der Import-JSON enthält nur **`nato_rag`** (CDF-kompatibles Format).
3. [`nato-rag-parameter-groups.json`](./nato-rag-parameter-groups.json) Werte setzen (S3-Prefixe, OpenSearch-Host, Secrets). **Sensitivity** muss zu NiFi-Properties passen:
   - **Sensitive:** `nato.rag.opensearch.password`, `nato.rag.embedding.model` (EmbedData *Model Name* auf NiFi 2.11)
   - **Nicht sensitive:** S3-Prefixe, OpenSearch-Host/Index, Username, Text/Vector-Feldnamen, Cron  
   Fehler *„Sensitive properties may only reference Sensitive Parameters“* bei **`nato.rag.embedding.model`**: Parameter im Deployment-Kontext **`nato_rag`** auf **Sensitive** setzen (oder Ghost-**EmbedData** durch echten Prozessor aus der Palette ersetzen).
4. Python: hochgeladenes **`NatoRagChunkExtract.py`** + CDF AI (`PartitionPdf`, `ChunkDocument`, `EmbedData`, `PutOpenSearchVector`) — alle mit gleicher `python-extensions`-NAR-Version wie im Canvas-Picker.
5. Flow **`proj_triton_nato_rag`**: Prozessoren **einmalig aktivieren**, `TriggerIngest` starten oder CRON `#{nato.rag.ingest.cron}`.

Regenerieren nach Spec-Änderungen: `python3 build_proj_triton_nato_rag_flow.py`.

## 4. Process Group (manueller Nachbau)

Falls kein Import: UI nach [`proj_triton_nato_rag-flow-spec.json`](./proj_triton_nato_rag-flow-spec.json).

### PDF-Zweig (CDF-Standard)

| # | Processor | Hinweis |
|---|-----------|---------|
| 1 | ListS3 / FetchS3Object | Quelle PDF |
| 2 | PartitionPdf | Cloudera AI |
| 3 | ChunkDocument | Chunk size / overlap (json-lines nach PartitionPdf) |
| 4 | EmbedData | Gleiches Modell wie TTYD-Query |
| 5 | PutOpenSearchVector | Host/Index aus Parameter `nato.rag.opensearch.*` |

### Manifest-Zweig (TRITON)

| # | Processor | Hinweis |
|---|-----------|---------|
| 1 | **FetchCDPObjectStore** (`com.cloudera` / `nifi-cdf-objectstore-nar`) | `filename` = `sources.manifest.json` |
| 2 | SplitJson | `sources[]` |
| 3 | RouteOnAttribute | PDF vs `repo_path` |
| 4 | InvokeHTTP / FetchCDPObjectStore | Fetch |
| 5 | PartitionPdf **oder** NatoRagChunkExtract | JSON → `Output Format: opensearch_jsonl` |
| 6 | EmbedData → PutOpenSearchVector | wie oben |

KPI: Relationship **failure** von PutOpenSearchVector überwachen.

## 5. Smoke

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