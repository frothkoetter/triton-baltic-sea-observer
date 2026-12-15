#!/usr/bin/env python3
"""Semantic Search Python client — TLS + Kerberos (PbC client-side examples).

Requires a valid ticket: kinit -kt my.keytab principal@REALM

Run inside the same VPC as the CSS cluster (CDSW, master SSH, etc.).

  export OPENSEARCH_HOST=triton-css-master0.se-sandb.a465-9q4k.cloudera.site
  export OPENSEARCH_PORT=9200
  export CA_CERTIFICATE_PATH=/path/to/cm-auto-global_cacerts.pem
  # optional: export OPENSEARCH_INSECURE=1  (dev only, skips TLS verify)

  python3 client.py
"""
from __future__ import annotations

import json
import os
import sys

from opensearchpy import OpenSearch, RequestsHttpConnection
from requests_kerberos import HTTPKerberosAuth, OPTIONAL


def build_client() -> OpenSearch:
    host = os.environ.get("OPENSEARCH_HOST", "").strip()
    if not host:
        raise SystemExit("Set OPENSEARCH_HOST (Semantic Search master FQDN)")
    port = int(os.environ.get("OPENSEARCH_PORT", "9200"))
    ca = os.environ.get("CA_CERTIFICATE_PATH", "").strip()
    insecure = os.environ.get("OPENSEARCH_INSECURE", "").strip() in {"1", "true", "yes"}
    common = dict(
        hosts=[{"host": host, "port": port}],
        http_auth=HTTPKerberosAuth(mutual_authentication=OPTIONAL),
        use_ssl=True,
        connection_class=RequestsHttpConnection,
        timeout=60,
    )
    if insecure:
        return OpenSearch(verify_certs=False, ssl_show_warn=False, **common)
    if ca:
        return OpenSearch(verify_certs=True, ca_certs=ca, **common)
    return OpenSearch(verify_certs=True, **common)


def main() -> int:
    principal = os.environ.get("PRINCIPAL", "(klist)")
    print(f"Kerberos principal (hint): {principal}")
    client = build_client()
    info = client.info()
    print("cluster info:", json.dumps(info, indent=2)[:2000])
    health = client.cluster.health()
    print("cluster health:", json.dumps(health, indent=2))
    try:
        auth = client.transport.perform_request("GET", "/_plugins/_security/authinfo")
        print("authinfo:", json.dumps(auth, indent=2))
    except Exception as exc:
        print("authinfo (optional):", exc, file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())