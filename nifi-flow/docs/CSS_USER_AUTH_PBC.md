# User authentication — Cloudera Semantic Search (public cloud)

Source: *User Authentication on Cloudera Semantic Search Cluster* (PbC) — Kerberos, Basic, and certificate-based auth.

Technical Preview; not for production SLAs.

## Who can access the cluster

| Identity | How to recognize it |
|----------|---------------------|
| **Machine user** | Created in CDP User Management; e.g. `srv_css-test-user-2`. Same name in Ranger policies and Kerberos keytab. |
| **CDP / workload user** | Human users; username often prefixed with **`csso_`** in Management Console. |
| **OpenSearch internal users** | Created via Security API (e.g. `srv_testuser-1`) with password and `backend_roles`; used for **Basic** auth to OpenSearch. |

Grant machine user access to the environment and sync to FreeIPA before testing. Verify on a cluster host: `id <machine-user>`.

## Three auth methods (direct OpenSearch `:9200`)

Replace `{OPENSEARCH_HOST}` with the **Semantic Search** endpoint (not necessarily the Knox URL). Use **`cm-auto-global_cacerts.pem`** (or sandbox **Let's Encrypt staging root**) for TLS.

### Basic (most relevant for Knox `cdp-proxy-api`)

1. As **admin**, create an internal user matching your workload/machine name and password ([PDF § Basic, step 2](file:User-Auth-CSS-PbC)):

```bash
curl --cacert "${CA_CERT}" -u admin:admin -H "Content-Type: application/json" \
  -X PUT "https://{OPENSEARCH_HOST}:9200/_plugins/_security/api/internalusers/srv_testuser-1" \
  -d '{"password": "…", "opendistro_security_roles": [], "backend_roles": []}'
```

2. **Verify** identity and roles:

```bash
curl --cacert "${CA_CERT}" -u 'srv_testuser-1:…' \
  "https://{OPENSEARCH_HOST}:9200/_plugins/_security/authinfo?pretty"
```

Expect `backend_roles` including **`ranger_authorized_role`** (and roles like `own_index`) once Ranger/Knox mapping is correct.

3. **Smoke** cluster access:

```bash
curl -i --cacert "${CA_CERT}" -u '<workload-username>:<password>' \
  "https://{OPENSEARCH_HOST}:9200/"
```

**Knox `cdp-proxy-api`:** Knox uses **PAM** against a Linux user on the gateway with the **same username/password** as used for Basic tests, or maps to OpenSearch internal users per your cluster policy. If `frothkoetter` fails through Knox but works on `:9200`, check Knox/Ranger policy and whether an **internal user** exists for that principal.

### Kerberos

Download machine user **keytab** from Management Console → User → Actions → Get Keytab.

```bash
kinit -kt /path/to/keytab srv_css-test-user-2@REALM
curl --cacert cm-auto-global_cacerts.pem --negotiate -u : "https://{OPENSEARCH_HOST}:9200/"
```

Ensure **`ranger_authorized_role`** includes cluster monitor permissions if you need `_cluster/health` ([PDF § Kerberos step 7](file:User-Auth-CSS-PbC)).

### Certificate (super admin)

Admin DNs in `security.authcz.admin_dn`; curl with `--cert admin.pem --key admin-key.pem`. Run management curls from **gateway/CM host** when Knox blocks external admin calls.

## Knox gateways (TRITON sandbox)

External clients usually hit **Knox**, not `:9200`:

| Topology | Auth | TRITON example |
|----------|------|----------------|
| **`cdp-proxy-api`** | PAM / Basic (username + password) | `https://triton-css-gateway…/triton-css/cdp-proxy-api/opensearch/` |
| **`cdp-proxy-token`** | Knox JWT `Authorization: Bearer …` | `…/triton-css/cdp-proxy-token/opensearch/` |

TLS: public cloud sandboxes often use **Let's Encrypt staging** — [`letsencrypt-stg-root-x1.pem`](https://letsencrypt.org/certs/staging/letsencrypt-stg-root-x1.pem). On-prem/direct node access: **`cm-auto-global_cacerts.pem`**.

**JWT path:** [`example-clients/python-client-knox-jwt`](../example-clients/python-client-knox-jwt/) — `KNOX_GATEWAY_NAME=triton-css`.

**Recommended auth checks through Knox (mirror PDF):**

```bash
export OPENSEARCH_HOST='https://triton-css-gateway.se-sandb.a465-9q4k.cloudera.site/triton-css/cdp-proxy-api/opensearch'

# Same as PDF authinfo, via Knox
curl --cacert "$CA_CERT" -u 'USER:PASS' \
  "${OPENSEARCH_HOST}/_plugins/_security/authinfo?pretty"

curl --cacert "$CA_CERT" -u 'USER:PASS' \
  "${OPENSEARCH_HOST}/_cluster/health?pretty"
```

For **JWT**:

```bash
curl --cacert "$CA_CERT" -H "Authorization: Bearer $KNOX_JWT" \
  "${OPENSEARCH_HOST_TOKEN}/_plugins/_security/authinfo?pretty"
```

(`OPENSEARCH_HOST_TOKEN` = `…/cdp-proxy-token/opensearch` base.)

## RAG / NiFi parameters

| Deployment knob | Maps to |
|-----------------|--------|
| `nato.rag.opensearch.username` / `password` | Knox **api** Basic → OpenSearch user |
| `nato.rag.openai.api.key` | Embeddings only (not CSS auth) |
| `OPENSEARCH_JWT_TOKEN` / `KNOX_JWT` | Knox **token** topology |

Document-level security (`ranger_role`) is separate — see [`DLS_SECURITY_CSS_TESTING.md`](./DLS_SECURITY_CSS_TESTING.md).

## TRITON sandbox (field notes)

Hosts (example):

| Host | Use |
|------|-----|
| `triton-css-master0.se-sandb.a465-9q4k.cloudera.site` | **OpenSearch REST on port 9200** (from inside VPC / SSH) |
| `triton-css-gateway.se-sandb.a465-9q4k.cloudera.site` | **Knox** — path `/triton-css/cdp-proxy-api/opensearch/` or `…/cdp-proxy-token/opensearch/` (**no `:9200`**) |

### Common mistakes

1. **Literal `{hostname}` in curl** — wrong: `https://{triton-css-master0…}:9200/…`. Use **`https://${OPENSEARCH_HOST}:9200/…`** or the full URL without braces.
2. **`:9200` on the gateway** — connection refused; Knox listens on **443** with path prefix, not 9200.
3. **`WWW-Authenticate: Negotiate`** on master:9200 with `-u frothkoetter:password` — node expects **Kerberos**, not Basic, for that principal. After `kinit -kt my.keytab frothkoetter@SE-SANDB.A465-9Q4K.CLOUDERA.SITE`:

```bash
OPENSEARCH_HOST="triton-css-master0.se-sandb.a465-9q4k.cloudera.site"
OPENSEARCH_URL="https://${OPENSEARCH_HOST}:9200"
curl -k --negotiate -u : "${OPENSEARCH_URL}/"
curl -k --negotiate -u : "${OPENSEARCH_URL}/_plugins/_security/authinfo?pretty"
```

4. **Admin Security API** (role patch from PDF) — use **internal `admin`** on **master** (your successful run):

```bash
curl -k -u admin:admin -X PATCH \
  "${OPENSEARCH_URL}/_plugins/_security/api/roles/ranger_authorized_role" \
  -H 'Content-Type: application/json' \
  -d '[{"op":"add","path":"/cluster_permissions","value":["cluster:monitor/main","cluster:monitor/health"]}]'
```

5. **Never `export PWD=…`** in bash — overwrites the working directory variable. Use `OPENSEARCH_PASSWORD` or a read-only var.
6. **`./f.sh: Permission denied`** — run `bash f.sh` or `chmod +x f.sh` (and ensure the mount allows execute).

### CDSW / laptop → cluster

- `kinit -kt my.keytab frothkoetter@SE-SANDB.A465-9Q4K.CLOUDERA.SITE` on the client.
- **SSH** to master with forwarded credentials: `ssh -K frothkoetter@triton-css-master0…` then **Kerberos curl** as above.
- Or stay off master and use **Knox** + Basic/JWT from [`opensearch_rag_smoke_test.py`](../scripts/opensearch_rag_smoke_test.py) with `KNOX_CA_CERT`.

Helper script (on master, after kinit): [`../scripts/css-triton-opensearch-verify.sh`](../scripts/css-triton-opensearch-verify.sh).

**PbC Python/Java clients** (opensearch-py, k-NN sample): [`CSS_CLIENT_SIDE_EXAMPLES.md`](./CSS_CLIENT_SIDE_EXAMPLES.md) → [`../example-clients/python-client-kerberos`](../example-clients/python-client-kerberos/).

## Troubleshooting

| Symptom | Check |
|---------|--------|
| 401 via Knox api | Linux/PAM user on gateway; internal OpenSearch user + password; Ranger Knox policy for `OPENSEARCH` on `cdp-proxy-api`. |
| 401 via Knox token | JWT not expired; audience `cdp-proxy-token`; user allowed on `opensearch` service. |
| `Negotiate` on master:9200 | Use `kinit` + `curl --negotiate -u :`, not Basic password. |
| Connection refused :9200 on gateway | Use Knox URL on 443, not gateway:9200. |
| TLS / handshake errors | Wrong CA file (staging root vs CM bundle); try `gateway-client-trust.pem` with `--partial-chain` in Knox JWT client. |
| `_cluster/health` forbidden | `ranger_authorized_role` cluster permissions (Kerberos section in PDF) — you fixed with admin PATCH. |
| User has no roles in `authinfo` | Ranger role mapping; zero roles can break DLS query rewrite (see DLS doc). |