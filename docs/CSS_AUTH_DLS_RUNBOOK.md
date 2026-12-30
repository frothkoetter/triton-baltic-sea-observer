# Cloudera Semantic Search — Auth & DLS (TRITON)

Operational runbook aligned with **Cloudera Runtime — Working with Cloudera Semantic Search** (auth overview, Ranger plugin, document-level security) and this repo’s `triton_ops_text` / `ranger_role` model.

**Related repo docs**

| Topic | Path |
|-------|------|
| Knox JWT / PAM, `authinfo` | [`nifi-flow/docs/CSS_USER_AUTH_PBC.md`](../nifi-flow/docs/CSS_USER_AUTH_PBC.md) |
| DLS testing, `ranger_role`, profile search | [`nifi-flow/docs/DLS_SECURITY_CSS_TESTING.md`](../nifi-flow/docs/DLS_SECURITY_CSS_TESTING.md) |
| DLS by **`security_level`** (range policies, Query DSL) | [`TRITON_OPS_TEXT_DLS_SECURITY_LEVEL.md`](./TRITON_OPS_TEXT_DLS_SECURITY_LEVEL.md) |
| Ingest + labeling | [`css-analyse/README.md`](../css-analyse/README.md), [`css-analyse/security_labeling.py`](../css-analyse/security_labeling.py) |
| Application env (Knox) | [`scripts/cml/triton-application-dcs.env.example`](../scripts/cml/triton-application-dcs.env.example) |

## Architecture in TRITON

```text
Browser (#socmint)
  → triton-ui Application (one Knox credential in env)
  → Knox (cdp-proxy-api Basic OR cdp-proxy-token JWT)
  → OpenSearch (CSS)
  → Ranger: index Access → then DLS filters on search/_count

CML css-analyse jobs
  → kinit (Kerberos) → CSS master :9200
  → bulk index + ranger_role on each document
```

- **Ingest** should use **Kerberos to `:9200`**, not Knox (bulk, index admin).
- **UI search** uses **Knox only** (`triton-ui/server/ops-text-opensearch.js`).

## Authentication (what to configure)

| Surface | Method | TRITON usage |
|---------|--------|----------------|
| REST via Knox | PAM / Basic (`…/cdp-proxy-api/opensearch/`) | **Recommended** for long-running **triton-ui** (`OPENSEARCH_KNOX_USER` + password) |
| REST via Knox | JWT (`…/cdp-proxy-token/opensearch/`) | Short-lived; refresh token when #socmint returns **401** |
| REST direct | Kerberos SPNEGO | **css-analyse** ingest on CML (`OPENSEARCH_AUTH=kerberos`) |
| REST direct | Basic internal users | Ops / smoke tests; create via Security API |

Always use **POST** for `_search` through Knox (GET bodies are dropped). Bulk through Knox requires **`Content-Type: application/x-ndjson`**.

### Identity: one Application user vs per-human DLS

**triton-ui** sends **one** Knox identity from Application environment variables. All browser users share the same Ranger/DLS view unless you implement per-user Knox auth (out of scope for default showcase).

Trino **`TRINO_USER`** per session does **not** change OpenSearch identity when Knox creds are fixed on the Application.

### Verify identity through Knox

```bash
export OPENSEARCH_HOST='https://<gateway>/<cluster>/cdp-proxy-api/opensearch'
curl --cacert "$KNOX_CA_CERT" -u '${USER}:${PASSWORD}' \
  "${OPENSEARCH_HOST}/_plugins/_security/authinfo?pretty"
```

Use the reported `user_name` (and `backend_roles`) when naming Ranger policies.

## Authorization — Ranger index Access (fix HTTP 403)

DLS does **not** grant index access. First create an **Access** policy on service `<cluster>_opensearch`:

1. **Resource:** index `triton_ops_text` (or pattern).
2. **Permissions:** at least **`read`** (+ **`view_index_metadata`** if Dashboards).
3. **Principals:** Linux/LDAP user or group that Knox authenticates (same as `OPENSEARCH_KNOX_USER` for the Application).

Kerberos succeeding on `curl --negotiate …/` but search returning **403** usually means this policy is missing (not an app bug).

Helper: `nifi-flow/scripts/css-triton-opensearch-verify.sh`

## Document-level security (DLS)

### Data model (ingest)

Each document in `triton_ops_text` should include:

| Field | Purpose |
|-------|---------|
| `ranger_role` | **keyword** array — DLS filters in Ranger typically use `terms` on this field |
| `security_level` | 1–6 showcase heuristic (UI/analytics only; **not** a substitute for Ranger) |
| `released_to` | Release string for ops / future policies |

Roles are assigned in [`security_labeling.py`](../css-analyse/security_labeling.py), e.g. `triton_ops_read`, `triton_ops_confidential_read`, `triton_ops_secret_read`, `triton_ops_deu_read`, …

### Ranger DLS policy (example)

On **Document Level Security** for index `triton_ops_text`, one rule for group `baltic_analysts`:

```json
{"terms": {"ranger_role": ["triton_ops_read", "triton_ops_deu_read"]}}
```

Add roles for higher clearances in separate rules or combined `terms` lists. Multiple matching filters are combined with **OR** (Cloudera docs).

### Ranger DLS policy (clearance range on `security_level`)

Alternative to role `terms`: **read-down** by ingested integer **1–6** (`security_level` ≤ user max). One Document filter per Ranger group, e.g. confidential analysts (`M = 3`):

```json
{"range": {"security_level": {"lte": 3}}}
```

Persona table, strict mode (`exists`), and combined `bool` with `ranger_role`: [`TRITON_OPS_TEXT_DLS_SECURITY_LEVEL.md`](./TRITON_OPS_TEXT_DLS_SECURITY_LEVEL.md).

### Phase 1 vs strict

- **Phase 1 (default in field guide):** documents **without** `ranger_role` remain visible to any user with index **read**.
- **Strict:** after full backfill, require DLS rules that match only tagged docs; re-index legacy rows if needed.

### Verify DLS is applied

Search with profiling (same Knox base URL as production):

```bash
curl --cacert "$KNOX_CA_CERT" -u '${USER}:${PASSWORD}' \
  -H 'Content-Type: application/json' \
  "${OPENSEARCH_HOST}/triton_ops_text/_search" \
  -d '{"profile": true, "query": {"match_all": {}}}'
```

Inspect the profile for an extra **bool** filter on `ranger_role`. k-NN / semantic search is still a **search** — DLS applies (post-filter on neighbors).

### k-NN + DLS (semantic #socmint)

With DLS enabled, Cloudera documents recommend **increasing `k`** because hidden neighbors are dropped after retrieval. **triton-ui** supports:

```bash
OPENSEARCH_KNN_DLS_K_FACTOR=3   # default 1 — multiply internal knn k before cap 10000
```

Set on the **Application** when analysts see too few semantic hits under DLS.

### Writes and DLS

DLS does not block writes by ID. Prefer **read-only** Ranger permissions for analysts; optional cluster setting `plugins.security.dls.write_blocked=true` (admin).

## Cluster-level permissions (OpenSearch security roles)

Ranger does **not** grant cluster actions. If users see `security_exception` for `cluster:admin/knn_warmup_action` or `cluster:admin/opensearch/ml/predict`, map a **dedicated** security role via Security API (do not edit built-in `ranger_authorized_role` in place). See Cloudera doc *Granting cluster-level permissions*.

Local mpnet k-NN in triton-ui typically does not need `ml/predict`; warmup may be needed in some clusters.

## Quick checklist (new environment)

- [ ] Ranger plugin enabled on CSS service (Cloudera Manager).
- [ ] **Access** policy: `read` on `triton_ops_text` for Knox workload user / group.
- [ ] **DLS** policies: `terms` on `ranger_role` matching ingest roles.
- [ ] `authinfo` through Knox matches policy principals.
- [ ] Ingest: `OPENSEARCH_AUTH=kerberos`, documents include `ranger_role`.
- [ ] Application: `OPENSEARCH_KNOX_URL` + Basic **or** JWT; restart after env change.
- [ ] Semantic search: `requirements-cml-app.txt` installed; same embedding encoder as ingest (`EMBEDDING_PROVIDER=local`).
- [ ] Optional: `OPENSEARCH_KNN_DLS_K_FACTOR` when DLS + semantic k-NN under-delivers.