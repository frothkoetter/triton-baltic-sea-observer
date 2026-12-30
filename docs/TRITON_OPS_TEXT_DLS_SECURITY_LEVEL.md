# `triton_ops_text` — DLS by `security_level` (range policy)

Proposal for **Apache Ranger Document Level Security** on index **`triton_ops_text`**, using the ingested **`security_level`** integer (**1 = lowest** … **6 = highest**). Showcase / training heuristics only — see [`css-analyse/security_labeling.py`](../css-analyse/security_labeling.py).

**Prerequisites:** index **Access** (`read`) for the Knox principal ([`CSS_AUTH_DLS_RUNBOOK.md`](./CSS_AUTH_DLS_RUNBOOK.md)). DLS filters apply to **`_search`** and **`_count`** (including k-NN).

**Related:** role-based DLS via **`ranger_role`** (recommended default in TRITON) — same runbook. Range on **`security_level`** is a complementary **clearance ceiling** model.

---

## Field and ingest semantics

| `security_level` | Typical marking (text / STANAG heuristic) | Notes |
|------------------|-------------------------------------------|--------|
| **1** | Unmarked SOCMINT, UNCLASS training | Default `infer_security_level` |
| **2** | RESTRICTED / CUI / FOUO / NATO RESTRICTED; **min** for surveillance POSREP | `infer_surveillance_security_level` floor 2 |
| **3** | CONFIDENTIAL / SITREP / SOCINT bands | |
| **4** | SECRET / FRAGO / WMSG | |
| **5** | TOP SECRET / submarine–sonar bumps | |
| **6** | TS/SCI / COSMIC markers | |

Mapping: [`css-analyse/opensearch/triton_ops_text_index.json`](../css-analyse/opensearch/triton_ops_text_index.json) — `"security_level": { "type": "integer" }`.

---

## Clearance model (read-down)

Assign each Ranger group a **maximum sensitivity** `M` (1–6). A user may read documents where:

\[
\text{security\_level} \le M
\]

Lower numbers are less sensitive; higher numbers are more sensitive — same ordering as ingest.

**Personas (example — map to your LDAP/Ranger groups):**

| Ranger group | Max level `M` | Intended audience |
|--------------|---------------|-------------------|
| `triton_socmint_public` | **1** | SOCMINT-only, no STANAG traffic |
| `triton_ops_restricted` | **2** | Restricted + unclass |
| `triton_ops_confidential` | **3** | Confidential and below |
| `triton_ops_secret` | **4** | Secret and below |
| `triton_ops_top_secret` | **5** | TS and below |
| `triton_ops_full` | **6** | All showcase levels |

---

## Ranger policies (range)

**Service:** `<cluster>_opensearch` (e.g. `triton-css_opensearch`).  
**Policy type:** **Document Level Security**.  
**Resource:** index `triton_ops_text`.  
**Principals:** one group per row above (or combine groups only if they share the same `M`).

In the Ranger UI, paste the **Document filter** (OpenSearch Query DSL) into the DLS rule for that group. Multiple DLS rules that match the same user are combined with **OR** — use **separate policies** per clearance tier, each scoped to **disjoint** groups, so tiers do not widen each other.

### Document filter templates (`range`)

Replace `M` with the group’s maximum level.

**Single-tier (standard):**

```json
{
  "range": {
    "security_level": {
      "lte": 3
    }
  }
}
```

**Examples by persona:**

```json
{"range": {"security_level": {"lte": 1}}}
```

```json
{"range": {"security_level": {"lte": 2}}}
```

```json
{"range": {"security_level": {"lte": 3}}}
```

```json
{"range": {"security_level": {"lte": 4}}}
```

```json
{"range": {"security_level": {"lte": 5}}}
```

```json
{"range": {"security_level": {"lte": 6}}}
```

Optional **lower bound** (exclude “training only” unclass for ops-only groups):

```json
{
  "bool": {
    "must": [
      { "range": { "security_level": { "gte": 2, "lte": 4 } } }
    ]
  }
}
```

---

## Strict mode (after full backfill)

**Phase 1 (Cloudera default):** documents **without** `security_level` are still visible to users with index **read**, even when DLS is enabled.

**Strict:** hide documents missing `security_level`:

```json
{
  "bool": {
    "must": [
      { "range": { "security_level": { "lte": 3 } } },
      { "exists": { "field": "security_level" } }
    ]
  }
}
```

Re-ingest with [`css-analyse/ops_text_ingest.py`](../css-analyse/ops_text_ingest.py) so every doc has `security_level` before enabling strict filters.

---

## Defense in depth (range + `ranger_role`)

Ingest also sets **`ranger_role`** (keyword) from the same labels. To require **both** clearance ceiling and role membership (e.g. DEU release):

```json
{
  "bool": {
    "must": [
      { "range": { "security_level": { "lte": 3 } } },
      { "terms": { "ranger_role": ["triton_ops_read", "triton_ops_confidential_read", "triton_ops_deu_read"] } }
    ]
  }
}
```

Align `terms` lists with [`ranger_roles_for()`](../css-analyse/security_labeling.py). Prefer **one primary control**: either **`ranger_role`** (flexible release / FVEY) or **`security_level` range** (simple NATO tier ladder) — avoid contradictory duplicate policies on the same group.

---

## Verify (profile API)

As the Knox user under test ([`DLS_SECURITY_CSS_TESTING.md`](../nifi-flow/docs/DLS_SECURITY_CSS_TESTING.md)):

```bash
curl --cacert "$KNOX_CA_CERT" -u '${USER}:${PASSWORD}' \
  -H 'Content-Type: application/json' \
  "${OPENSEARCH_HOST}/triton_ops_text/_search" \
  -d '{"profile": true, "size": 0, "query": {"match_all": {}}}'
```

Confirm the rewritten query includes a **`range`** on `security_level` (and/or your `bool`/`terms`). Repeat with a user in `triton_ops_confidential` vs `triton_socmint_public` and compare hit counts.

Aggregations sanity check (ingest / same auth):

```bash
curl ... "${OPENSEARCH_HOST}/triton_ops_text/_search" -d '{
  "size": 0,
  "aggs": { "by_level": { "terms": { "field": "security_level", "size": 10, "order": { "_key": "asc" } } } }
}'
```

Or run [`css-analyse/ops_text_agg.py`](../css-analyse/ops_text_agg.py) on the master with Kerberos.

---

## k-NN / semantic search

DLS post-filters neighbors after retrieval. If semantic #socmint returns too few hits under DLS, raise **`OPENSEARCH_KNN_DLS_K_FACTOR`** on the triton-ui Application (see runbook).

---

## Recommendation summary

| Approach | Document filter | When to use |
|----------|-----------------|-------------|
| **A — Roles (TRITON default)** | `{"terms": {"ranger_role": ["…"]}}` | FVEY / DEU / mixed release strings |
| **B — Clearance range** | `{"range": {"security_level": {"lte": M}}}` | Simple NATO-style read-down by tier |
| **C — Combined** | `bool` + `must` range + `terms` | High assurance; more maintenance |

For **`security_level`-only** showcase tiers, deploy **policy set B** with one Ranger DLS policy per group and the matching **`lte`** value from the persona table above.