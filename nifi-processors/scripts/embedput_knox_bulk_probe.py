#!/usr/bin/env python3
"""Mirror EmbedPut OpenSearch bulk (stdlib) on the NiFi node or laptop.

Run where NiFi runs to compare with a working curl:

  cd nifi-processors
  export OPENSEARCH_HOST='https://…/triton-css/cdp-proxy-api/opensearch'
  export OPENSEARCH_USER='…'
  export OPENSEARCH_PASSWORD='…'
  export OPENSEARCH_INDEX='triton-index'
  export VECTOR_DIM='3072'   # set 0 for tiny smoke vector
  export INSECURE_TLS='false'
  # optional: export CA_CERTIFICATE_PATH=/path/cm-auto-global_cacerts.pem
  PYTHONPATH=upload python3 scripts/embedput_knox_bulk_probe.py
"""
from __future__ import annotations

import json
import os
import sys

from triton_embed_opensearch import bulk_ndjson, document_from_record
from triton_opensearch_kerberos import (
    MODULE_VERSION,
    normalize_opensearch_host,
    opensearch_bulk,
    opensearch_bulk_url,
)


def main() -> int:
    host = normalize_opensearch_host(os.environ.get("OPENSEARCH_HOST", ""))
    if not host:
        print("Set OPENSEARCH_HOST", file=sys.stderr)
        return 2
    user = os.environ.get("OPENSEARCH_USER", "")
    password = os.environ.get("OPENSEARCH_PASSWORD", "")
    index = os.environ.get("OPENSEARCH_INDEX", "triton-index")
    dim = int(os.environ.get("VECTOR_DIM", "3072"))
    insecure = os.environ.get("INSECURE_TLS", "false").lower() == "true"
    ca = os.environ.get("CA_CERTIFICATE_PATH", "")

    if dim > 0:
        vec = [0.001] * dim
    else:
        vec = []
    doc = document_from_record(
        {"text": "embedput knox probe", "metadata": {"chunk_id": "probe-3072"}},
        vec,
        text_field="text",
        vector_field="vector_embedding",
        ranger_role=None,
    )
    bulk = bulk_ndjson(index, [doc])
    url = opensearch_bulk_url(host)
    print(f"helper={MODULE_VERSION} url={url} bytes={len(bulk)}")

    status, payload = opensearch_bulk(
        host,
        bulk,
        username=user,
        password=password,
        ca_certificate_path=ca,
        insecure_tls=insecure,
        jvm=None,
        kerberos_user=None,
    )
    print(f"HTTP {status}")
    print(json.dumps(payload, ensure_ascii=False)[:3000])
    return 0 if status < 400 and payload.get("errors") is not True else 1


if __name__ == "__main__":
    raise SystemExit(main())