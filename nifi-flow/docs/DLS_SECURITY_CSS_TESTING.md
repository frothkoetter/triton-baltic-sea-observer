# Document-Level Security (DLS) — testing with Knox / TRITON CSS

Source: Cloudera field guide *Configuring Document-Level Security for Cloudera Semantic Search* (Ranger query interception).

## What DLS changes for you

- Every **search** and **`_count`** can be rewritten to require `ranger_role` (keyword array on documents). Field name is **fixed** as `ranger_role`.
- **Ingest** must set `ranger_role` on new documents (e.g. `["engineering_read"]`). NiFi **PutOpenSearchVector** / bulk index must include it in `metadata` or as a top-level field depending on your mapping.
- **Phase 1 rollout:** documents **without** `ranger_role` stay visible to any authenticated user who can search the index. After backfill, optional strict mode hides them.
- Bypass users (hardcoded): admin-style roles such as **admin**, **kibanaserver**, **opensearch** — not subject to DLS.

User authentication (machine user, Basic, Kerberos, Knox): [`CSS_USER_AUTH_PBC.md`](./CSS_USER_AUTH_PBC.md).

## Gateways (TRITON sandbox)

| Topology | URL pattern | Auth for tests |
|----------|-------------|----------------|
| **cdp-proxy-api** | `https://<gateway>/<cluster>/cdp-proxy-api/opensearch/` | **Basic** — workload/Linux user + password (PAM via Knox) |
| **cdp-proxy-token** | `…/cdp-proxy-token/opensearch/` | **Bearer** Knox JWT ([`example-clients/python-client-knox-jwt`](../example-clients/python-client-knox-jwt/)) |

TLS on public cloud sandboxes often chains to **Let's Encrypt staging** — use `letsencrypt-stg-root-x1.pem` as `KNOX_CA_CERT` / `curl --cacert` (see Knox JWT README).

Example **api** health check (run on VPN/allowlisted host):

```bash
export OPENSEARCH_HOST='https://triton-css-gateway.se-sandb.a465-9q4k.cloudera.site/triton-css/cdp-proxy-api/opensearch'
curl --cacert "$KNOX_CA_CERT" -u '${USER}:${PASSWORD}' "${OPENSEARCH_HOST}/_cluster/health?pretty"
```

## Index for RAG + DLS

Add `ranger_role` to the index mapping (see updated templates under `opensearch/`). Example role for showcase Phase 1:

```json
"ranger_role": { "type": "keyword" }
```

Documents:

```json
{
  "text": "…",
  "vector_embedding": [ … ],
  "ranger_role": ["triton_rag_read"]
}
```

Define **`triton_rag_read`** (and assign to users/groups) in **Ranger** for the OpenSearch/Knox policy.

## Verify DLS is applied (from the PDF)

Use the **Profile API** as the test user (through Knox, same base URL):

```bash
curl --cacert "$KNOX_CA_CERT" -u '${USER}:${PASSWORD}' \
  -H 'Content-Type: application/json' \
  "${OPENSEARCH_HOST}/triton_ttyd_nato_rag_smoke/_search" \
  -d '{"profile": true, "query": {"match_all": {}}}'
```

Inspect the profile output for the extra **bool** filter on `ranger_role`. k-NN / vector queries are still **search** queries — DLS applies there too when the plugin is enabled.

## Smoke test script

[`scripts/opensearch_rag_smoke_test.py`](../scripts/opensearch_rag_smoke_test.py) sets `ranger_role` on sample docs when `OPENSEARCH_DLS_ROLE` is set (default for smoke index: `triton_rag_read`).

```bash
export OPENSEARCH_URL='…/cdp-proxy-api/opensearch'   # or cdp-proxy-token
export OPENSEARCH_USER=… OPENSEARCH_PASSWORD=…        # api topology
# or OPENSEARCH_JWT_TOKEN=…
export KNOX_CA_CERT=…/letsencrypt-stg-root-x1.pem
export OPENSEARCH_DLS_ROLE='triton_rag_read'
python3 opensearch_rag_smoke_test.py --recreate
```

## Limitations (operational)

- DLS only on **`_search`** and **`_count`**, not arbitrary APIs.
- Very large role lists per user can hit `indices.query.bool.max_clause_count`.
- Phase 1: missing `ranger_role` on legacy docs = visible to all authenticated searchers.