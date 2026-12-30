# css-analyse — OpenSearch operational text (SOCMINT + STANAG)

CML jobs to index **Iceberg** message tables into **Cloudera Semantic Search** (`triton_ops_text`, 768-d vectors).

| Script | Purpose |
|--------|---------|
| `create_opensearch_index.py` | Create index from `opensearch/triton_ops_text_index.json` |
| `ops_text_ingest.py` | `marine_messages` + `social_media_messages` → embeddings + bulk |
| `css_siterep_ingest.py` | Optional S3 PDF sitereps (separate index; needs `cml.data_v1`) |

## Index mapping highlights

- **`vector_embedding`** — `knn_vector`, dimension **768** (same default as NiFi **PutCssVector**)
- **`security_level`** — integer **1–6** (inferred from text markings)
- **`released_to`** — release string (`NATO_UNCLASSIFIED_TRAINING`, `REL_TO_…`, …)
- **`ranger_role`** — keyword list for Knox DLS (map in Ranger to user roles; see [`docs/CSS_AUTH_DLS_RUNBOOK.md`](../docs/CSS_AUTH_DLS_RUNBOOK.md))
- **`source_type`** — `socmint` | `surveillance`

Doctrine PDFs stay in **`triton_ttyd_nato_rag`**; this index is live/sim message text only.

## Embeddings

| `EMBEDDING_PROVIDER` | Backend |
|----------------------|---------|
| `local` (default) | `sentence-transformers` / `paraphrase-multilingual-mpnet-base-v2` (768, cosine-normalized) |
| `azure` | Azure OpenAI deployment + `dimensions=768` (`AZURE_OPENAI_*`) |

## Environment

| Variable | Description |
|----------|-------------|
| `TRINO_HOST`, `TRINO_PORT`, `TRINO_USER`, `TRINO_PASSWORD` | Iceberg `defense` catalog |
| `TRINO_CATALOG` | default `iceberg` |
| `OPS_TEXT_LOOKBACK_HOURS` | default `168`; set **`0`** for no time filter |
| `OPS_TEXT_SOCMINT_LIMIT` | default **`5000`** rows (why 48k table ≠ index size) |
| `OPS_TEXT_SURVEILLANCE_LIMIT` | default `5000`; **`0`** = no LIMIT |
| `OPENSEARCH_HOST`, `OPENSEARCH_PORT`, `OPENSEARCH_AUTH=kerberos` | CSS master :9200 |
| `OPENSEARCH_URL`, `OPENSEARCH_USER`, `OPENSEARCH_PASSWORD` | Knox `cdp-proxy-api` alternative |
| `OPENSEARCH_KNOX_*` | Aliased automatically to `OPENSEARCH_*` (same as triton-ui Application env) |
| `KERBEROS_PRINCIPAL`, `KERBEROS_PASSWORD` | CML `cml_job.py` runs `kinit -E` before ingest when `OPENSEARCH_AUTH=kerberos` |
| `OPENSEARCH_KERBEROS_USE_CURL=1` | Optional: force `curl --negotiate` for watermark search (auto fallback on 401 if `curl` works but `requests_kerberos` does not) |
| triton-ui only | `OPENSEARCH_KNOX_*` on **Application** env — **do not** copy Knox vars onto the CML **project** when `OPENSEARCH_HOST` is set (aliases used to force `OPENSEARCH_AUTH=basic` → **401** after `kinit`) |
| HTTP 403 after Kerberos | Auth OK (`curl --negotiate …/`); index ACL missing — `nifi-flow/scripts/css-triton-opensearch-verify.sh` |
| `OPENSEARCH_INDEX` | default `triton_ops_text` |
| `EMBED_BATCH_SIZE` | default `32` |

## Install

**SOCMINT/STANAG ingest only** (`ops_text_ingest.py`) — no PyMuPDF (avoids conflict with CML `pymupdf4llm`):

```bash
pip install -r requirements.txt
```

**SITREP PDF ingest** (`css_siterep_ingest.py`) — requires PyMuPDF **2.2.x** (same as `pymupdf4llm` on CML):

```bash
pip install -r requirements-siterep.txt
```

If you already ran an older `requirements.txt` that downgraded PyMuPDF:

```bash
pip install 'pymupdf>=2.2.0,<2.3'
```

For Azure embeddings set `EMBEDDING_PROVIDER=azure` and install `openai>=1.58,<2` only if your CML image does not already provide a compatible client.

## Commands

```bash
python create_opensearch_index.py          # once
python ops_text_ingest.py --create-index   # first bulk load
python ops_text_ingest.py --dry-run        # Trino + label + local embed, no CSS write
python ops_text_ingest.py --recreate-index # destructive reindex

### `docs.deleted` high on `triton_ops_text`

OpenSearch counts **updates** to the same `_id` as *deleted* tombstones until segments merge. If **indexed N** but `_cat/indices` shows `docs.count` ≪ N, rows shared one id.

Each **scenario** uses a **fixed tweet template** (same text every time) and **one `ts` per NiFi batch** — document ids are **`socmint-<sha256(full Trino row)>`** (metrics/trust distinguish posts). Ingest must print **`document_id schema version: 3`**. Identical duplicate rows get `~2` suffixes. Ingest aborts if unique id count &lt; row count.

```bash
python ops_text_ingest.py --recreate-index   # drop index + reload
python ops_text_ingest.py --full-backfill --recreate-index   # all Baltic SOCMINT + marine msgs
```

Default ingest loads **at most 5000** recent SOCMINT rows (**168h** lookback, Baltic bbox). For **~48k** `social_media_messages`, use:

```bash
export OPS_TEXT_LOOKBACK_HOURS=0
export OPS_TEXT_SOCMINT_LIMIT=0
python ops_text_ingest.py --recreate-index
# or: python ops_text_ingest.py --full-backfill --recreate-index
```

Expect long embed runtime (~50k × local **mpnet** on CPU — often **3–6+ hours**). **Interactive CML sessions** often die after **~1 hour** with **no OpenSearch writes** if the old all-in-one path ran; use **chunked ingest** (below) or a **Scheduled Job** with a long `timeout`.

#### Chunked ingest (writes every N docs)

| Variable | Default | Purpose |
|----------|---------|---------|
| `OPS_TEXT_INGEST_CHUNK_SIZE` | `500` | Embed + bulk per chunk; partial progress stays in the index |
| `EMBED_BATCH_SIZE` | `32` | Sub-batches inside each chunk |
| `OPENSEARCH_BULK_CHUNK_SIZE` | `200` | `helpers.bulk` slice size |
| `OPENSEARCH_BULK_REFRESH` | *(unset)* | `false` = no refresh mid-backfill; `wait_for` every bulk |

```bash
export OPS_TEXT_LOOKBACK_HOURS=0
export OPS_TEXT_SOCMINT_LIMIT=0
export OPS_TEXT_SURVEILLANCE_LIMIT=0
export OPS_TEXT_INGEST_CHUNK_SIZE=500
export EMBED_BATCH_SIZE=64
export OPENSEARCH_BULK_REFRESH=false
python ops_text_ingest.py --full-backfill
# omit --recreate-index if resuming after a partial run (upsert by _id)
```

Watch log lines `chunk 3/102 … cumulative 1500`.

#### Multi-session backfill (~50k rows, 1h session cap)

Page SOCMINT **newest first** (`ORDER BY ts DESC`). Do **not** `--recreate-index` after batch 1.

| Session | Env | Notes |
|---------|-----|--------|
| 1 | `SOCMINT_LIMIT=12000` `OFFSET=0` | ~12k newest |
| 2 | `LIMIT=12000` `OFFSET=12000` | next slice |
| 3 | `LIMIT=12000` `OFFSET=24000` | … |
| 4 | `LIMIT=12000` `OFFSET=36000` | … |
| 5 | `LIMIT=0` `OFFSET=48000` | remainder + all surveillance (small) |

```bash
export OPS_TEXT_LOOKBACK_HOURS=0 OPS_TEXT_SURVEILLANCE_LIMIT=0
export OPS_TEXT_SOCMINT_LIMIT=12000 OPS_TEXT_SOCMINT_OFFSET=0
export OPS_TEXT_INGEST_CHUNK_SIZE=400 OPENSEARCH_BULK_REFRESH=false
python ops_text_ingest.py --full-backfill
```

Scheduled job `triton-ops-text-incremental` uses **`--incremental`** only (fast); full backfill belongs in a **one-off job** with `timeout` ≥ `14400` (4h) or the multi-session table above.

### Incremental updates (after full backfill)

Reads `max(message_timestamp)` from OpenSearch, subtracts **`OPS_TEXT_INCREMENTAL_OVERLAP_MINUTES`** (default **5**), then fetches only newer rows from Trino and **upserts** by stable `_id` (no `--recreate-index`):

```bash
python ops_text_ingest.py --incremental
```

Suitable for a CML scheduled job (e.g. hourly). If nothing is new: `Nothing to index. (incremental: already up to date)`.

**CML scheduled job** (manifest [`scripts/cml/triton-scheduled-jobs.json`](../scripts/cml/triton-scheduled-jobs.json)):

| Cron | Script | Notes |
|------|--------|--------|
| `55 * * * *` | `css-analyse/cml_job.py` | Runs `--incremental`; name `triton-ops-text-incremental` |

One-time: `bash css-analyse/cdsw-build.sh`. Project env: `TRINO_*` + `OPENSEARCH_*` (see [`scripts/cml/triton-project.env.example`](../scripts/cml/triton-project.env.example)). Create via [`create_scheduled_jobs.py`](../scripts/cml/create_scheduled_jobs.py) or UI. Run **`--full-backfill --recreate-index`** manually before enabling the job.

Optional after a large reindex on the OpenSearch master: `POST …/triton_ops_text/_forcemerge?max_num_segments=1`

Tests: `python3 tests/test_security_labeling.py`

### Ranger DLS (operations)

1. Grant index **read** on `triton_ops_text` for the Knox/workload principal (DLS alone does not grant access).
2. Add **Document Level Security** rules with `terms` on `ranger_role` (roles from `security_labeling.py`), or **range** on `security_level` — [`docs/TRITON_OPS_TEXT_DLS_SECURITY_LEVEL.md`](../docs/TRITON_OPS_TEXT_DLS_SECURITY_LEVEL.md).
3. **Strict mode:** after backfill, documents without `ranger_role` stay visible in Phase 1 — re-ingest or accept until policies tighten.

Full steps: [`docs/CSS_AUTH_DLS_RUNBOOK.md`](../docs/CSS_AUTH_DLS_RUNBOOK.md).

**Security levels:** SOCMINT stays **1** unless explicit markings. **Surveillance/STANAG** uses **2–6** from `report_class` (POSREP→2, SITREP/SOCINT→3, FRAGO/WMSG→4) plus ops keywords (submarine, EMCON, ROE, …). Re-run `ops_text_ingest.py` to refresh labels in OpenSearch.

### Count by `security_level`

```bash
python ops_text_agg.py
# or raw JSON:
python ops_text_agg.py --json
```

OpenSearch DSL (`_search`, `size: 0`):

```json
{
  "size": 0,
  "aggs": {
    "by_security_level": {
      "terms": { "field": "security_level", "size": 20, "order": { "_key": "asc" } }
    }
  }
}
```

Manual index create (curl on master): use `settings` + `mappings` from `opensearch/triton_ops_text_index.json` as PUT `/{index}` body.