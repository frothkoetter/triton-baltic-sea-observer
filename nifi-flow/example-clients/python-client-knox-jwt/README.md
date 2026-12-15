# OpenSearch via Knox JWT (TRITON CSS sandbox)

Cloudera pattern: [`client.py`](./client.py) calls `cdp-proxy-token` / `opensearch` with `Authorization: Bearer <Knox JWT>`.

## TRITON Semantic Search (public cloud)

```bash
curl -fsSL -o letsencrypt-stg-root-x1.pem \
  https://letsencrypt.org/certs/staging/letsencrypt-stg-root-x1.pem

export KNOX_GATEWAY='https://triton-css-gateway.se-sandb.a465-9q4k.cloudera.site'
export KNOX_GATEWAY_NAME='triton-css'
export KNOX_CA_CERT="$PWD/letsencrypt-stg-root-x1.pem"
export KNOX_JWT='…'   # Knox Token Generation (Data Hub)

python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
python3 client.py
```

Cluster state URL (equivalent):

`{KNOX_GATEWAY}/{KNOX_GATEWAY_NAME}/cdp-proxy-token/opensearch/_cluster/state`

If TLS verification fails with only `gateway-client-trust.pem`, use `--partial-chain` or the staging root above.

## Auth verification (Cloudera PbC)

After TLS works, confirm the principal OpenSearch sees (same as direct `:9200` **authinfo** in the User Auth guide):

```bash
curl --cacert "$KNOX_CA_CERT" -H "Authorization: Bearer $KNOX_JWT" \
  "${KNOX_GATEWAY}/${KNOX_GATEWAY_NAME}/cdp-proxy-token/opensearch/_plugins/_security/authinfo?pretty"
```

For **cdp-proxy-api** use `-u 'user:pass'` instead of Bearer. See [`../../docs/CSS_USER_AUTH_PBC.md`](../../docs/CSS_USER_AUTH_PBC.md).

## RAG smoke test

After cluster state works, run [`../../scripts/opensearch_rag_smoke_test.py`](../../scripts/opensearch_rag_smoke_test.py) with:

```bash
export OPENSEARCH_URL="${KNOX_GATEWAY}/${KNOX_GATEWAY_NAME}/cdp-proxy-token/opensearch"
export OPENSEARCH_JWT_TOKEN="$KNOX_JWT"
export KNOX_CA_CERT=…
# optional: AZURE_OPENAI_* for 3072-dim embeddings
python3 ../../scripts/opensearch_rag_smoke_test.py --recreate
```