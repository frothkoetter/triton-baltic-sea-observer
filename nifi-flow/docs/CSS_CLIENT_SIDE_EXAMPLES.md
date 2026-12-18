# Client-side examples (PbC) — index

Upstream naming and drift vs **payert/OpenSearch** `cdpd-master/example-clients`: [`../example-clients/UPSTREAM_MAPPING.md`](../example-clients/UPSTREAM_MAPPING.md).

Cloudera *Client-side examples* covers **in-VPC** clients to Semantic Search **master:9200** with **Kerberos + TLS**:

| Client | Path |
|--------|------|
| **Python** (opensearch-py) | [`example-clients/python-client-kerberos`](../example-clients/python-client-kerberos/) — `client.py`, `client_vector.py` |
| **Knox JWT** (external HTTPS) | [`example-clients/python-client-knox-jwt`](../example-clients/python-client-knox-jwt/) |
| **Shell verify** (SSH master) | [`scripts/css-triton-opensearch-verify.sh`](../scripts/css-triton-opensearch-verify.sh) |
| **RAG bulk + k-NN** (Knox or env URL) | [`scripts/opensearch_rag_smoke_test.py`](../scripts/opensearch_rag_smoke_test.py) |

## Choose a path

```text
Same VPC + keytab/kinit  →  master:9200  →  python-client-kerberos
Internet / Knox gateway  →  cdp-proxy-token|api  →  knox-jwt or smoke script
Quick curl on master     →  css-triton-opensearch-verify.sh
```

Auth background: [`CSS_USER_AUTH_PBC.md`](./CSS_USER_AUTH_PBC.md). DLS field `ranger_role`: [`DLS_SECURITY_CSS_TESTING.md`](./DLS_SECURITY_CSS_TESTING.md).

## TRITON env checklist

1. Machine/CDP user + keytab from Management Console → Get Keytab.
2. `cm-auto-global_cacerts.pem` (and `krb5.conf`) on the client host.
3. `OPENSEARCH_HOST=triton-css-master0.se-sandb.a465-9q4k.cloudera.site`
4. `kinit` then `python3 client.py` or negotiate curl (see user auth doc).