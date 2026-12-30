"""OpenSearch client for Cloudera Semantic Search (Kerberos, Knox Basic, or URL)."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

from opensearchpy import OpenSearch, RequestsHttpConnection, helpers


def _load_index_ddl(name: str | None = None) -> dict:
    index_name = name or os.environ.get("OPENSEARCH_INDEX", "triton_ops_text")
    ddl_path = Path(__file__).resolve().parent / "opensearch" / "triton_ops_text_index.json"
    raw = json.loads(ddl_path.read_text(encoding="utf-8"))
    body = {
        "settings": raw["settings"],
        "mappings": raw["mappings"],
    }
    return index_name, body


def _kerberos_ticket_valid() -> bool:
    klist = shutil.which("klist")
    if not klist:
        return False
    try:
        proc = subprocess.run(
            [klist, "-s"],
            capture_output=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return proc.returncode == 0


def _normalize_opensearch_host(host: str) -> str:
    h = (host or "").strip().rstrip("/")
    for prefix in ("https://", "http://"):
        if h.lower().startswith(prefix):
            h = h[len(prefix) :]
    if ":" in h and not h.startswith("["):
        h = h.rsplit(":", 1)[0]
    return h


def _normalize_bearer(token: str) -> str:
    t = token.strip()
    if t.lower().startswith("bearer "):
        return t[7:].strip()
    return t


def sync_opensearch_env_aliases() -> None:
    """Map triton-ui / Knox env names onto OPENSEARCH_* for ingest jobs."""
    host = (os.environ.get("OPENSEARCH_HOST") or "").strip()
    knox_url = (os.environ.get("OPENSEARCH_KNOX_URL") or "").strip()
    # CML ingest targets CSS master :9200 + Kerberos. Application Knox vars on the *project*
    # env must not override OPENSEARCH_AUTH or credentials (causes 401 after kinit).
    if host:
        return
    # css-analyse without OPENSEARCH_HOST may use Knox URL on OPENSEARCH_URL (non-default).
    if knox_url and not (os.environ.get("OPENSEARCH_URL") or "").strip():
        os.environ["OPENSEARCH_URL"] = knox_url
    for src, dst in (
        ("OPENSEARCH_KNOX_USER", "OPENSEARCH_USER"),
        ("OPENSEARCH_KNOX_PASSWORD", "OPENSEARCH_PASSWORD"),
        ("OPENSEARCH_KNOX_TOKEN", "OPENSEARCH_BEARER_TOKEN"),
    ):
        val = (os.environ.get(src) or "").strip()
        if val and not (os.environ.get(dst) or "").strip():
            os.environ[dst] = val
    knox_auth = (os.environ.get("OPENSEARCH_KNOX_AUTH") or "").strip().lower()
    if knox_auth == "basic" and (os.environ.get("OPENSEARCH_USER") or "").strip():
        os.environ["OPENSEARCH_AUTH"] = "basic"


def _http_kerberos_auth():
    """Same as embedput_live_regression / python-client-kerberos (derive SPN from request URL)."""
    from requests_kerberos import HTTPKerberosAuth, OPTIONAL

    return HTTPKerberosAuth(mutual_authentication=OPTIONAL)


def _klist_principal_hint() -> str:
    klist = shutil.which("klist") or "klist"
    try:
        proc = subprocess.run(
            [klist],
            capture_output=True,
            timeout=10,
            check=False,
            text=True,
        )
    except (OSError, subprocess.TimeoutExpired):
        return ""
    for line in (proc.stdout or "").splitlines():
        if "Default principal:" in line:
            return line.split(":", 1)[1].strip()
    return ""


def _kerberos_curl_json_post(url: str, body: dict) -> dict:
    """POST JSON with curl --negotiate (CML fallback when requests_kerberos returns 401)."""
    curl = shutil.which("curl")
    if not curl:
        raise RuntimeError("curl not found for Kerberos SPNEGO fallback")
    cmd = [
        curl,
        "-sS",
        "--negotiate",
        "-u",
        ":",
        "-H",
        "Content-Type: application/json",
        "-d",
        "@-",
        url,
    ]
    if not _tls_verify_option():
        cmd.insert(1, "-k")
    proc = subprocess.run(
        cmd,
        input=json.dumps(body).encode("utf-8"),
        capture_output=True,
        timeout=int(os.environ.get("OPENSEARCH_TIMEOUT", "120")),
        check=False,
    )
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or b"").decode("utf-8", errors="replace")
        hint = _klist_principal_hint()
        raise RuntimeError(
            f"curl --negotiate POST failed ({proc.returncode}) for {url}: {err[:500]}"
            + (f" (klist principal: {hint})" if hint else "")
        )
    return json.loads(proc.stdout.decode("utf-8"))


def _tls_verify_option():
    verify = os.environ.get("OPENSEARCH_VERIFY_CERTS", "false").lower() in (
        "1",
        "true",
        "yes",
    )
    ca = (os.environ.get("OPENSEARCH_CA_CERT") or "").strip()
    if verify and ca:
        return ca
    return verify


def kerberos_requests_search(index: str, body: dict) -> dict:
    """POST _search with Kerberos; curl fallback when requests_kerberos gets 401 on CML."""
    import requests

    host = _normalize_opensearch_host(os.environ.get("OPENSEARCH_HOST") or "")
    port = int(os.environ.get("OPENSEARCH_PORT", "9200"))
    if not host:
        raise RuntimeError("OPENSEARCH_HOST required for kerberos_requests_search")
    url = f"https://{host}:{port}/{index.lstrip('/')}/_search"
    use_curl = (os.environ.get("OPENSEARCH_KERBEROS_USE_CURL") or "").strip().lower() in (
        "1",
        "true",
        "yes",
    )
    if use_curl:
        return _kerberos_curl_json_post(url, body)

    auth = _http_kerberos_auth()
    try:
        resp = requests.post(
            url,
            json=body,
            auth=auth,
            verify=_tls_verify_option(),
            timeout=int(os.environ.get("OPENSEARCH_TIMEOUT", "120")),
        )
        resp.raise_for_status()
        return resp.json()
    except requests.HTTPError as exc:
        if exc.response is not None and exc.response.status_code == 401:
            return _kerberos_curl_json_post(url, body)
        raise


def build_opensearch_client() -> OpenSearch:
    sync_opensearch_env_aliases()
    url = (os.environ.get("OPENSEARCH_URL") or "").strip()
    host = _normalize_opensearch_host(os.environ.get("OPENSEARCH_HOST") or "")
    port = int(os.environ.get("OPENSEARCH_PORT", "9200"))
    user = (os.environ.get("OPENSEARCH_USER") or "").strip()
    password = (os.environ.get("OPENSEARCH_PASSWORD") or "").strip()
    bearer = _normalize_bearer(os.environ.get("OPENSEARCH_BEARER_TOKEN") or "")
    verify = os.environ.get("OPENSEARCH_VERIFY_CERTS", "false").lower() in (
        "1",
        "true",
        "yes",
    )
    ca = (os.environ.get("OPENSEARCH_CA_CERT") or "").strip()

    http_auth = None

    if host:
        auth_mode = (os.environ.get("OPENSEARCH_AUTH") or "kerberos").lower()
        if auth_mode == "basic" and user and password:
            http_auth = (user, password)
        elif auth_mode == "kerberos":
            if not _kerberos_ticket_valid():
                raise RuntimeError(
                    "OpenSearch kerberos auth requires klist -s (run css-analyse/cml_job.py which "
                    "kinit's via KERBEROS_PRINCIPAL/KERBEROS_PASSWORD, or kinit manually in the notebook)."
                )
            http_auth = _http_kerberos_auth()

        return OpenSearch(
            hosts=[{"host": host, "port": port}],
            http_auth=http_auth,
            use_ssl=True,
            verify_certs=verify,
            ca_certs=ca or None,
            ssl_show_warn=False,
            connection_class=RequestsHttpConnection,
        )

    if url:
        if user and password:
            http_auth = (user, password)
        headers = {"Authorization": f"Bearer {bearer}"} if bearer and not http_auth else None
        if not http_auth and not headers:
            raise RuntimeError(
                "OpenSearch Knox URL is set but no credentials: OPENSEARCH_KNOX_TOKEN or "
                "OPENSEARCH_KNOX_USER/PASSWORD. For CML ingest use OPENSEARCH_HOST + kerberos instead."
            )
        return OpenSearch(
            hosts=[url],
            http_auth=http_auth,
            headers=headers,
            use_ssl=url.lower().startswith("https"),
            verify_certs=verify,
            ca_certs=ca or None,
            ssl_show_warn=False,
            connection_class=RequestsHttpConnection,
        )

    raise RuntimeError(
        "OpenSearch not configured: set OPENSEARCH_HOST (+ OPENSEARCH_PORT, kerberos) for "
        "css-analyse ingest, or OPENSEARCH_URL for Knox. See scripts/cml/triton-project.env.example."
    )


def ensure_index(client: OpenSearch, *, recreate: bool = False) -> str:
    index_name, body = _load_index_ddl()
    if client.indices.exists(index=index_name):
        if recreate:
            client.indices.delete(index=index_name)
        else:
            return index_name
    client.indices.create(index=index_name, body=body)
    return index_name


def bulk_index(
    client: OpenSearch,
    index: str,
    actions: list[dict],
    *,
    refresh: str | bool = "wait_for",
    chunk_size: int | None = None,
) -> tuple[int, list]:
    if not actions:
        return 0, []
    if chunk_size is None:
        chunk_size = int(os.environ.get("OPENSEARCH_BULK_CHUNK_SIZE", "200"))
    ok, errors = helpers.bulk(
        client,
        actions,
        refresh=refresh,
        chunk_size=max(1, chunk_size),
        max_retries=3,
        raise_on_error=False,
    )
    err_list = errors if isinstance(errors, list) else []
    return int(ok), err_list