# Python Kerberos client (Cloudera Semantic Search PbC)

Based on *Client-side examples* — **opensearch-py** + **requests_kerberos**. Must run in the **same VPC** as the cluster (CDSW, Data Hub edge node, SSH on `*-master0`).

## TRITON sandbox

```bash
# 1) Ticket (CDP user keytab)
kinit -kt my.keytab frothkoetter@SE-SANDB.A465-9Q4K.CLOUDERA.SITE
klist

# 2) Copy from cluster / CM host when off-master:
#    - cm-auto-global_cacerts.pem
#    - /etc/krb5.conf (realm SE-SANDB.A465-9Q4K.CLOUDERA.SITE)

export OPENSEARCH_HOST=triton-css-master0.se-sandb.a465-9q4k.cloudera.site
export OPENSEARCH_PORT=9200
export PRINCIPAL=frothkoetter@SE-SANDB.A465-9Q4K.CLOUDERA.SITE
export CA_CERTIFICATE_PATH=/path/to/cm-auto-global_cacerts.pem

python3 -m venv venv && source venv/bin/activate
# CDSW: use PIP_USER=0 or install-deps.sh (avoids "Can not perform a '--user' install")
export PIP_USER=0
pip install --no-user -r requirements.txt
python3 client.py
python3 client_vector.py

# Step 2 — ingest into existing triton_ttyd_nato_rag (does not recreate index):
export OPENSEARCH_VECTOR_INDEX=triton_ttyd_nato_rag
export AZURE_OPENAI_ENDPOINT='https://....openai.azure.com/'
export AZURE_OPENAI_API_KEY='...'
export AZURE_OPENAI_DEPLOYMENT='cemea-hol-text-embedding-3-large'
export AZURE_OPENAI_API_VERSION='2024-02-01'
pip install openai
python3 ingest_smoke.py
# Or: python3 ingest_smoke.py --random-vectors

# Dashboards SSH tunnel (single CAI terminal — no 2nd shell):
chmod 600 ~/id_rsa.pem
export SSH_IDENTITY=~/id_rsa.pem SSH_USER=frothkoetter
export SSH_JUMP_HOST=triton-css-gateway0.se-sandb.a465-9q4k.cloudera.site
export DASHBOARD_HOST=$SSH_JUMP_HOST
python3 dashboard_tunnel_smoke.py
python3 dashboard_tunnel_smoke.py --keep-alive   # hold tunnel until Ctrl+C
python3 dashboard_tunnel_smoke.py --info-only   # pod hostname / CAI env
```

### OpenSearch Dashboards UI — CAI Application (Option 2)

Knox does **not** expose Dashboards. `https://127.0.0.1:5601` works **inside the session pod only**; your laptop `localhost` is a different machine.

1. **Project environment variables** (Session → Environment or Project Settings):

   | Variable | Example |
   |----------|---------|
   | `SSH_IDENTITY` | `/home/cdsw/id_rsa.pem` (`chmod 600`) |
   | `SSH_USER` | `frothkoetter` |
   | `SSH_JUMP_HOST` | `triton-css-gateway0.se-sandb.a465-9q4k.cloudera.site` |
   | `DASHBOARD_HOST` | same as jump host, or `triton-css-master0...` if 5601 is on master |
   | `OPENSEARCH_INSECURE` | `1` (tunnel to HTTPS with lab cert) |
   | `LOCAL_PORT` | `5601` |
   | `LOCAL_BIND` | `0.0.0.0` (listen in pod for CAI Application proxy) |

2. **Project → Applications → New Application**

   | Field | Value |
   |-------|--------|
   | Name | `opensearch-dashboards` |
   | Subdomain | `opensearch-dashboards` (or default) |
   | Port | `5601` |
   | Command | absolute path to `run-dashboard-cai-app.sh` |

   Example command:

   `/home/cdsw/nifi-flow/example-clients/python-client-kerberos/run-dashboard-cai-app.sh`

3. **Launch** the application. Open the **HTTPS URL** the CAI UI shows (workspace domain + subdomain), **not** `localhost` on your laptop.

4. **Stop** the old manual tunnel in the terminal (Ctrl+C) if it also binds 5601 — only one listener on the port.

**Laptop (Option 1):** `ssh -i id_rsa.pem -L 5601:<gateway>:5601 frothkoetter@<gateway>` then `https://localhost:5601`.

**Do not** use `triton-css-gateway…:9200` — OpenSearch listens on **master:9200**. External Knox URLs are in [`python-client-knox-jwt`](../python-client-knox-jwt/).

### CDSW / no CA PEM yet

1. **Kerberos smoke without Python** (after `kinit`):

```bash
export OPENSEARCH_HOST=triton-css-master0.se-sandb.a465-9q4k.cloudera.site
bash ../../../scripts/css-triton-opensearch-verify.sh
# uses curl -k + --negotiate (same as your successful admin PATCH host)
```

2. **Python without PEM** (dev only):

```bash
export OPENSEARCH_INSECURE=1
export OPENSEARCH_VECTOR_DIM=8   # quick knn smoke; use 3072 for production index
bash install-deps.sh
python3 client.py && python3 client_vector.py
```

`klist` may show a principal like `frothkoetter/<workbench-id>.mlx.cloudera.site@REALM` — that is normal on CDSW if `kinit` succeeded.

**CA later:** from master/gateway Knox homepage → TLS Public Certificate PEM, or CM API  
`/api/v58/certs/truststore?type=PEM` → save as `cm-auto-global_cacerts.pem`, then unset `OPENSEARCH_INSECURE` and set `CA_CERTIFICATE_PATH`.

Dev-only TLS skip (matches `curl -k`): `export OPENSEARCH_INSECURE=1`.

Ensure `ranger_authorized_role` has cluster monitor permissions ([`CSS_USER_AUTH_PBC.md`](../../docs/CSS_USER_AUTH_PBC.md)).

**DLS / empty k-NN hits:** `client_vector.py` skips `ranger_role` on the test doc unless `OPENSEARCH_DLS_ROLE` is set. Indexing `ranger_role: ["triton_rag_read"]` while your user only has `ranger_authorized_role` makes **search return `[]`**. Re-run after `git pull` or delete index `triton_rag_kerb_smoke` and run again without `OPENSEARCH_DLS_ROLE`.

## Java example

The PbC guide also documents a **Java** HttpClient 5 + JAAS keytab client (`jaas.conf`, truststore JKS). Not vendored here; use Cloudera’s distribution or mirror under `example-clients/java-client-kerberos/` when needed.

## References

- [OpenSearch Python client](https://docs.opensearch.org/latest/clients/python-low-level/)
- [k-NN basics sample](https://github.com/opensearch-project/opensearch-py/blob/main/samples/knn/knn_basics.py)