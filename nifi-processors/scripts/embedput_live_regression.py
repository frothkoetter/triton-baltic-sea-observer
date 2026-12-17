#!/usr/bin/env python3
"""Live regression: EmbedPut-equivalent 3072-d bulk on CSS :9200 (Kerberos) and optional Knox control.

Run on VPN / NiFi node / CDSW where CSS is reachable. Secrets via environment only.

Kerberos (same identity as #{CDP Workload User} on NiFi):
  export KRB5_PRINCIPAL='frothkoetter@REALM.EXAMPLE'
  export KRB5_PASSWORD='...'          # optional if klist already valid
  # or: kinit … before running

CSS master (EmbedPut HTTP Host):
  export OPENSEARCH_HOST='https://triton-css-master0….cloudera.site:9200'
  export OPENSEARCH_INDEX='triton-rag-3072'
  export CA_CERTIFICATE_PATH=/path/to/cm-auto-global_cacerts.pem   # optional
  export OPENSEARCH_INSECURE=0

  cd nifi-processors
  PYTHONPATH=upload python3 scripts/embedput_live_regression.py

Optional Knox sanity (proves gateway small-doc OK, 3072 often fails):
  export OPENSEARCH_KNOX_HOST='https://…/triton-css/cdp-proxy-api/opensearch'
  export OPENSEARCH_USER='…'
  export OPENSEARCH_PASSWORD='…'

Unittest entry (same checks):
  export EMBEDPUT_LIVE_REGRESSION=1
  PYTHONPATH=upload:tests python3 -m unittest tests.test_embedput_live_regression -v
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from typing import Any

from triton_embed_opensearch import bulk_ndjson, document_from_record
from triton_opensearch_kerberos import (
    MODULE_VERSION,
    normalize_opensearch_host,
    opensearch_bulk_url,
    opensearch_ingest_documents,
)


def _fail(msg: str) -> None:
    raise RuntimeError(msg)


def _kinit_with_password(principal: str, password: str, extra_args: list[str]) -> str:
    proc = subprocess.run(
        ["kinit", *extra_args, principal],
        input=(password + "\n").encode("utf-8"),
        capture_output=True,
        check=False,
    )
    err = (proc.stderr or proc.stdout or b"").decode("utf-8", errors="replace")
    if proc.returncode == 0:
        return ""
    return err[:500]


def ensure_kerberos_ticket() -> None:
    principal = os.environ.get("KRB5_PRINCIPAL", "").strip()
    password = os.environ.get("KRB5_PASSWORD", "")
    if principal and password:
        attempts: list[list[str]] = []
        if os.environ.get("KINIT_ENTERPRISE", "").strip().lower() in {"1", "true", "yes"}:
            attempts.append(["-E"])
        elif "/" in principal.split("@", 1)[0]:
            attempts.extend([["-E"], []])
        else:
            attempts.append([])
        alt = os.environ.get("KRB5_PRINCIPAL_ALT", "").strip()
        principals = [principal]
        if alt and alt not in principals:
            principals.append(alt)
        errors: list[str] = []
        for princ in principals:
            for extra in attempts:
                err = _kinit_with_password(princ, password, extra)
                if not err:
                    return
                flag = " ".join(extra) if extra else "(default)"
                errors.append(f"{princ!r} {flag}: {err}")
        _fail(
            "kinit failed — verify CDP Workload User Password in CDF (not NiFi UI guess). "
            "Try manual: kinit -E '<CDP Workload User>'. Details: "
            + " | ".join(errors[:3])
        )
        return
    proc = subprocess.run(["klist", "-s"], capture_output=True, check=False)
    if proc.returncode != 0:
        _fail(
            "No Kerberos ticket — kinit first or set KRB5_PRINCIPAL + KRB5_PASSWORD"
        )


def _requests_kerberos_post(
    url: str,
    body: bytes,
    *,
    ca_certificate_path: str,
    insecure_tls: bool,
) -> tuple[int, dict[str, Any]]:
    import requests
    from requests_kerberos import HTTPKerberosAuth, OPTIONAL

    verify: bool | str = True
    if insecure_tls:
        verify = False
    elif (ca_certificate_path or "").strip():
        verify = ca_certificate_path.strip()
    resp = requests.post(
        url,
        data=body,
        headers={
            "Content-Type": "application/x-ndjson",
            "User-Agent": f"triton-embedput-live/{MODULE_VERSION}",
        },
        auth=HTTPKerberosAuth(mutual_authentication=OPTIONAL),
        verify=verify,
        timeout=180,
    )
    text = resp.text
    try:
        payload = json.loads(text) if text else {}
    except json.JSONDecodeError:
        payload = {"raw": text[:2000]}
    return resp.status_code, payload


def run_kerberos_9200_regression(
    *,
    host: str | None = None,
    index: str | None = None,
    vector_dim: int | None = None,
    ca: str | None = None,
    insecure: bool | None = None,
) -> dict[str, Any]:
    """Index one 3072-d document via _bulk on :9200 (requests_kerberos). Returns summary dict."""
    ensure_kerberos_ticket()
    host_norm = normalize_opensearch_host(
        host or os.environ.get("OPENSEARCH_HOST", "")
    )
    if not host_norm or ":9200" not in host_norm:
        _fail("OPENSEARCH_HOST must be CSS master https://…:9200")
    idx = (index or os.environ.get("OPENSEARCH_INDEX", "triton-rag-3072")).strip()
    dim = vector_dim if vector_dim is not None else int(
        os.environ.get("VECTOR_DIM", "3072")
    )
    ca_path = ca if ca is not None else os.environ.get("CA_CERTIFICATE_PATH", "")
    insecure_tls = insecure if insecure is not None else os.environ.get(
        "OPENSEARCH_INSECURE", ""
    ).strip().lower() in {"1", "true", "yes"}

    doc_id = f"embedput-live-reg-{uuid.uuid4().hex[:12]}"
    vec = [0.001] * dim
    doc = document_from_record(
        {
            "text": "embedput live regression 3072 bulk",
            "metadata": {"chunk_id": doc_id},
        },
        vec,
        text_field="text",
        vector_field="vector_embedding",
        ranger_role=None,
    )
    doc["_id"] = doc_id

    action = {"index": {"_index": idx, "_id": doc_id}}
    bulk = (json.dumps(action) + "\n" + json.dumps(doc) + "\n").encode("utf-8")
    url = opensearch_bulk_url(host_norm)
    status, payload = _requests_kerberos_post(
        url,
        bulk,
        ca_certificate_path=ca_path,
        insecure_tls=insecure_tls,
    )
    if status >= 400:
        _fail(f"bulk HTTP {status}: {json.dumps(payload)[:1500]}")
    if payload.get("errors") is True:
        _fail(f"bulk errors: {json.dumps(payload)[:1500]}")
    return {
        "path": "kerberos_9200",
        "helper": MODULE_VERSION,
        "url": url,
        "bytes": len(bulk),
        "http_status": status,
        "doc_id": doc_id,
        "index": idx,
        "vector_dim": dim,
    }


def run_knox_control_if_configured() -> dict[str, Any] | None:
    knox = normalize_opensearch_host(os.environ.get("OPENSEARCH_KNOX_HOST", ""))
    if not knox:
        return None
    user = os.environ.get("OPENSEARCH_USER", "")
    password = os.environ.get("OPENSEARCH_PASSWORD", "")
    if not user or not password:
        _fail("OPENSEARCH_KNOX_HOST set but OPENSEARCH_USER/PASSWORD missing")
    index = os.environ.get("OPENSEARCH_INDEX", "triton-rag-3072")
    ca = os.environ.get("CA_CERTIFICATE_PATH", "")
    insecure = os.environ.get("OPENSEARCH_INSECURE", "").strip().lower() in {
        "1",
        "true",
        "yes",
    }
    dim = int(os.environ.get("KNOX_CONTROL_DIM", "8"))
    doc = document_from_record(
        {
            "text": "knox control small vector",
            "metadata": {"chunk_id": "knox-control"},
        },
        [0.01] * dim,
        text_field="text",
        vector_field="vector_embedding",
        ranger_role=None,
    )
    doc["_id"] = f"knox-control-{uuid.uuid4().hex[:8]}"
    status, payload, url, nbytes = opensearch_ingest_documents(
        knox,
        index,
        [doc],
        username=user,
        password=password,
        ca_certificate_path=ca,
        insecure_tls=insecure,
        jvm=None,
        kerberos_user=None,
    )
    return {
        "path": "knox_control",
        "url": url,
        "bytes": nbytes,
        "http_status": status,
        "payload": payload,
        "vector_dim": dim,
    }


def main() -> int:
    try:
        summary = run_kerberos_9200_regression()
        print("OK kerberos :9200", json.dumps(summary, indent=2))
        knox = run_knox_control_if_configured()
        if knox is not None:
            print("Knox control", json.dumps(knox, indent=2))
            if knox["http_status"] >= 400:
                return 1
        return 0
    except Exception as exc:
        print(str(exc), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())