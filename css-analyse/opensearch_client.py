"""OpenSearch client for Cloudera Semantic Search (Kerberos, Knox Basic, or URL)."""
from __future__ import annotations

import json
import os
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


def build_opensearch_client() -> OpenSearch:
    url = (os.environ.get("OPENSEARCH_URL") or "").strip()
    host = (os.environ.get("OPENSEARCH_HOST") or "").strip()
    port = int(os.environ.get("OPENSEARCH_PORT", "9200"))
    user = (os.environ.get("OPENSEARCH_USER") or "").strip()
    password = (os.environ.get("OPENSEARCH_PASSWORD") or "").strip()
    verify = os.environ.get("OPENSEARCH_VERIFY_CERTS", "false").lower() in (
        "1",
        "true",
        "yes",
    )
    ca = (os.environ.get("OPENSEARCH_CA_CERT") or "").strip()

    http_auth = None
    connection_class = RequestsHttpConnection

    if url:
        # Full URL (Knox proxy): host list is parsed by opensearch-py from hosts param
        if user and password:
            http_auth = (user, password)
        return OpenSearch(
            hosts=[url],
            http_auth=http_auth,
            use_ssl=url.lower().startswith("https"),
            verify_certs=verify,
            ca_certs=ca or None,
            ssl_show_warn=False,
            connection_class=connection_class,
        )

    auth_mode = (os.environ.get("OPENSEARCH_AUTH") or "kerberos").lower()
    if auth_mode == "basic" and user and password:
        http_auth = (user, password)
    elif auth_mode == "kerberos":
        from requests_kerberos import HTTPKerberosAuth, OPTIONAL

        http_auth = HTTPKerberosAuth(mutual_authentication=OPTIONAL)

    return OpenSearch(
        hosts=[{"host": host, "port": port}],
        http_auth=http_auth,
        use_ssl=True,
        verify_certs=verify,
        ca_certs=ca or None,
        ssl_show_warn=False,
        connection_class=connection_class,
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
) -> tuple[int, list]:
    if not actions:
        return 0, []
    ok, errors = helpers.bulk(
        client,
        actions,
        refresh=refresh,
        max_retries=3,
        raise_on_error=False,
    )
    err_list = errors if isinstance(errors, list) else []
    return int(ok), err_list