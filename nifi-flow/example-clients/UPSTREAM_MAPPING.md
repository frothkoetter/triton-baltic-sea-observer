# Upstream `example-clients` mapping (payert/OpenSearch)

Internal source of truth (CDP):  
`https://github.infra.cloudera.com/payert/OpenSearch/tree/cdpd-master/example-clients`

This repo keeps **TRITON-specific** copies under `nifi-flow/example-clients/`. Names differ from upstream on purpose where noted.

## Directory mapping

| payert/OpenSearch `cdpd-master` | TRITON (`nifi-flow/example-clients`) | Notes |
|---------------------------------|--------------------------------------|--------|
| `python-client-tls-kerberos/` | [`python-client-kerberos/`](./python-client-kerberos/) | Same PbC pattern: **master:9200**, TLS + `kinit` + `opensearch-py`. TRITON adds `client_vector.py`, `ingest_smoke.py`, CAI Dashboards tunnel helpers. |
| `python-client-knox-jwt/` | [`python-client-knox-jwt/`](./python-client-knox-jwt/) | Same Knox `cdp-proxy-token` / `opensearch` JWT flow. TRITON README is a **sandbox shortcut**; upstream README is the full PbC guide (on-prem + PEM/JKS + partial chain). |
| `java-client-tls-kerberos/` | *(not vendored)* | Java HttpClient 5 + JAAS keytab — use upstream tree or mirror here when needed. See [`python-client-kerberos/README.md`](./python-client-kerberos/README.md#java-example). |

## Knox JWT drift (diff summary)

When comparing `diff -ru payert/.../python-client-knox-jwt triton/.../python-client-knox-jwt`:

| Area | Upstream | TRITON |
|------|----------|--------|
| **README** | Full PbC: requirements, CM `cm-auto-global_cacerts.pem`, Let's Encrypt staging root, `gateway-client-trust.pem`, `knoxcli.sh export-cert`, `--partial-chain`, `--metric _all --raw` | TRITON hostnames (`triton-css`), `authinfo` curl, link to [`opensearch_rag_smoke_test.py`](../scripts/opensearch_rag_smoke_test.py) |
| **client.py** | Longer class docstrings | Same logic + extra `KnoxOpenSearchClient.get()` for arbitrary paths (e.g. `authinfo`) |
| **requirements.txt** | Pinned `requests==2.32.4`, `certifi==2026.11.20` (eMudhra root removal) | Loose `requests>=2.28.0,<3` |
| **.gitignore** | Present | Add locally if you use `venv/` in-repo |

**Recommendation:** For production-ish laptops/CI, prefer upstream **pinned** `requirements.txt` when copying from payert; keep TRITON README for sandbox URLs only, or merge upstream TLS sections back into TRITON README as an appendix.

## EmbedPut / NiFi Kerberos

Upstream **Python/Java TLS+Kerberos clients** validate **ticket + :9200** from CDSW or an edge node. They do **not** replace NiFi **KerberosPasswordUserService** wiring on **EmbedPutOpenSearchVector** — use those clients to prove workload principal/password after `kinit -E` matches the ENABLED CS.

## Refresh from upstream

On VPN:

```bash
git clone -b cdpd-master https://github.infra.cloudera.com/payert/OpenSearch.git
diff -ru OpenSearch/example-clients/ triton-baltic-sea-observer/nifi-flow/example-clients/
```

After pull, reconcile `client.py` / `requirements.txt` for Knox JWT; port any new files under `java-client-tls-kerberos/` if Java parity is required.