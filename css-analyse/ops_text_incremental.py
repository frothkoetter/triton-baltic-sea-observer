"""Incremental ingest watermark from OpenSearch max(message_timestamp)."""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Any, TYPE_CHECKING

if TYPE_CHECKING:
    from opensearchpy import OpenSearch


def _overlap_delta() -> timedelta:
    raw = (os.environ.get("OPS_TEXT_INCREMENTAL_OVERLAP_MINUTES") or "5").strip()
    try:
        minutes = max(0, int(raw))
    except ValueError:
        minutes = 5
    return timedelta(minutes=minutes)


def _parse_os_max(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(float(value) / 1000.0, tz=timezone.utc)
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def _kerberos_host_watermark_search() -> bool:
    host = (os.environ.get("OPENSEARCH_HOST") or "").strip()
    auth = (os.environ.get("OPENSEARCH_AUTH") or "kerberos").lower()
    return bool(host) and auth == "kerberos"


def read_index_max_message_timestamp(client: "OpenSearch", index: str) -> datetime | None:
    """Latest message_timestamp in index (UTC), or None if empty / field missing."""
    from opensearchpy.exceptions import (
        AuthenticationException,
        AuthorizationException,
        NotFoundError,
    )

    body = {
        "size": 0,
        "aggs": {"max_ts": {"max": {"field": "message_timestamp"}}},
    }
    try:
        if _kerberos_host_watermark_search():
            from opensearch_client import kerberos_requests_search

            resp = kerberos_requests_search(index, body)
        else:
            resp = client.search(index=index, body=body, ignore_unavailable=True)
    except NotFoundError:
        return None
    except AuthenticationException as exc:
        raise RuntimeError(
            "OpenSearch HTTP 401 on watermark search. For CML ingest use "
            "OPENSEARCH_HOST + OPENSEARCH_AUTH=kerberos (not Knox JWT on the project env). "
            "Remove OPENSEARCH_KNOX_* from the CML *project* when OPENSEARCH_HOST is set — "
            "Knox belongs on the triton-ui Application only. "
            "See css-analyse/README.md."
        ) from exc
    except AuthorizationException as exc:
        raise RuntimeError(
            f"OpenSearch denied read on index {index!r} (HTTP 403). Kerberos auth succeeded "
            f"(curl --negotiate to cluster / works) but this principal lacks index permissions "
            f"for search/HEAD. Map user to ranger_authorized_role on CSS — see "
            f"nifi-flow/scripts/css-triton-opensearch-verify.sh (authinfo + index HEAD test). "
            f"Detail: {exc}"
        ) from exc
    agg = (resp.get("aggregations") or {}).get("max_ts") or {}
    if agg.get("value") is None and not agg.get("value_as_string"):
        return None
    return _parse_os_max(agg.get("value_as_string") or agg.get("value"))


def incremental_since_timestamp(client: "OpenSearch", index: str) -> datetime | None:
    """Watermark for Trino: max indexed ts minus overlap (re-upsert edge rows)."""
    latest = read_index_max_message_timestamp(client, index)
    if latest is None:
        return None
    return latest - _overlap_delta()


def format_trino_timestamp(dt: datetime) -> str:
    """ISO string Trino accepts in timestamp '…' literals."""
    utc = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return utc.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]