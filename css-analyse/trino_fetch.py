"""Fetch SOCMINT and marine surveillance rows from Iceberg (Trino)."""
from __future__ import annotations

import os
from typing import Any

import trino
from ops_documents import iter_ops_documents

__all__ = [
    "trino_connect",
    "fetch_surveillance_rows",
    "fetch_socmint_rows",
    "print_ingest_scope",
    "iter_ops_documents",
]
from trino.auth import BasicAuthentication


def trino_connect():
    from trino_env import prepare_trino_env

    prepare_trino_env()
    host = os.environ["TRINO_HOST"].strip()
    port = int(os.environ.get("TRINO_PORT", "443"))
    user = os.environ["TRINO_USER"].strip()
    password = os.environ.get("TRINO_PASSWORD", "")
    catalog = os.environ.get("TRINO_CATALOG", "iceberg")
    schema = os.environ.get("TRINO_SCHEMA", "defense")
    http_scheme = os.environ.get("TRINO_HTTP_SCHEME", "https")
    auth = BasicAuthentication(user, password) if password else None
    return trino.dbapi.connect(
        host=host,
        port=port,
        user=user,
        http_scheme=http_scheme,
        auth=auth,
        catalog=catalog,
        schema=schema,
    )


def _lookback_hours() -> int | None:
    """None = no time filter (full table subject to geo/limit). Set OPS_TEXT_LOOKBACK_HOURS=0."""
    raw = (os.environ.get("OPS_TEXT_LOOKBACK_HOURS") or "168").strip().lower()
    if raw in ("0", "all", "none", "off"):
        return None
    return int(raw)


def _row_limit(env_key: str, default: int) -> int | None:
    """None = no SQL LIMIT. Set OPS_TEXT_SOCMINT_LIMIT=0 for full Baltic fetch."""
    raw = (os.environ.get(env_key) or str(default)).strip()
    if raw == "0":
        return None
    return int(raw)


def _row_offset(env_key: str) -> int:
    raw = (os.environ.get(env_key) or "0").strip()
    return max(0, int(raw))


def _limit_offset_sql(limit: int | None, offset: int) -> str:
    if limit is None and offset <= 0:
        return ""
    if limit is None:
        raise ValueError(
            f"SQL OFFSET={offset} requires a LIMIT — set e.g. OPS_TEXT_SOCMINT_LIMIT=15000"
        )
    if offset > 0:
        return f"\n    OFFSET {offset} LIMIT {limit}"
    return f"\n    LIMIT {limit}"


def _ts_filter_sql(hours: int | None, ts_expr: str) -> str:
    if hours is None:
        return ""
    return f"""
      AND {ts_expr} >= current_timestamp - interval '{hours}' hour"""


def _incremental_since_sql(ts_expr: str) -> str:
    """Rows strictly after OPS_TEXT_INCREMENTAL_SINCE (set by ops_text_ingest --incremental)."""
    raw = (os.environ.get("OPS_TEXT_INCREMENTAL_SINCE") or "").strip()
    if not raw:
        return ""
    safe = raw.replace("'", "''")
    return f"""
      AND {ts_expr} > timestamp '{safe}'"""


_SOCMINT_TS = """coalesce(
        try(from_iso8601_timestamp(ts)),
        try(from_iso8601_timestamp(replace(ts, 'Z', '+00:00'))),
        try_cast(replace(ts, 'Z', '') AS timestamp)
      )"""


def fetch_surveillance_rows(conn) -> list[dict[str, Any]]:
    hours = _lookback_hours()
    limit = _row_limit("OPS_TEXT_SURVEILLANCE_LIMIT", 5000)
    offset = _row_offset("OPS_TEXT_SURVEILLANCE_OFFSET")
    limit_sql = _limit_offset_sql(limit, offset)
    catalog = os.environ.get("TRINO_CATALOG", "iceberg")
    sql = f"""
    SELECT
      message_id,
      message_subject,
      message_text,
      message_from,
      message_to,
      message_dtg,
      message_timestamp,
      message_latitude,
      message_longitude,
      CASE
        WHEN lower(coalesce(message_subject, '')) LIKE '%socint%' THEN 'SOCINT'
        WHEN lower(coalesce(message_subject, '')) LIKE '%sitrep%' THEN 'SITREP'
        WHEN lower(coalesce(message_subject, '')) LIKE '%posrep%' THEN 'POSREP'
        WHEN lower(coalesce(message_subject, '')) LIKE '%spot%'
          OR lower(coalesce(message_subject, '')) LIKE '%contact%' THEN 'SPOT'
        WHEN lower(coalesce(message_subject, '')) LIKE '%frago%' THEN 'FRAGO'
        WHEN lower(coalesce(message_subject, '')) LIKE '%wmsg%' THEN 'WMSG'
        ELSE 'OTHER'
      END AS report_class
    FROM {catalog}.defense.marine_messages
    WHERE 1=1{_ts_filter_sql(hours, "message_timestamp")}{_incremental_since_sql("message_timestamp")}
    ORDER BY message_timestamp DESC{limit_sql}
    """
    cur = conn.cursor()
    cur.execute(sql)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def fetch_socmint_rows(conn) -> list[dict[str, Any]]:
    hours = _lookback_hours()
    limit = _row_limit("OPS_TEXT_SOCMINT_LIMIT", 5000)
    offset = _row_offset("OPS_TEXT_SOCMINT_OFFSET")
    limit_sql = _limit_offset_sql(limit, offset)
    catalog = os.environ.get("TRINO_CATALOG", "iceberg")
    sql = f"""
    SELECT
      user_name,
      user_username,
      tweet,
      ts,
      priority,
      latitude,
      longitude,
      platform,
      intel_category,
      trust_tag,
      disinformation_flag,
      verification_notes,
      scenario_id,
      correlation_hint
    FROM {catalog}.defense.social_media_messages
    WHERE latitude BETWEEN 53.0 AND 66.0
      AND longitude BETWEEN 9.0 AND 31.0{_ts_filter_sql(hours, _SOCMINT_TS)}{_incremental_since_sql(_SOCMINT_TS)}
    ORDER BY {_SOCMINT_TS} DESC{limit_sql}
    """
    cur = conn.cursor()
    cur.execute(sql)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def print_ingest_scope(conn) -> None:
    """Log why Iceberg row counts exceed OpenSearch ingest (limits + filters)."""
    catalog = os.environ.get("TRINO_CATALOG", "iceberg")
    hours = _lookback_hours()
    soc_limit = _row_limit("OPS_TEXT_SOCMINT_LIMIT", 5000)
    surv_limit = _row_limit("OPS_TEXT_SURVEILLANCE_LIMIT", 5000)
    soc_off = _row_offset("OPS_TEXT_SOCMINT_OFFSET")
    surv_off = _row_offset("OPS_TEXT_SURVEILLANCE_OFFSET")
    cur = conn.cursor()
    cur.execute(f"SELECT count(*) FROM {catalog}.defense.social_media_messages")
    soc_total = int(cur.fetchone()[0])
    cur.execute(f"""
        SELECT count(*) FROM {catalog}.defense.social_media_messages
        WHERE latitude BETWEEN 53.0 AND 66.0 AND longitude BETWEEN 9.0 AND 31.0
        {_ts_filter_sql(hours, _SOCMINT_TS)}
    """)
    soc_eligible = int(cur.fetchone()[0])
    cur.execute(f"SELECT count(*) FROM {catalog}.defense.marine_messages")
    surv_total = int(cur.fetchone()[0])
    since = (os.environ.get("OPS_TEXT_INCREMENTAL_SINCE") or "").strip()
    print(
        "Ingest scope: "
        f"social_media_messages total={soc_total}, "
        f"baltic+timefilter eligible={soc_eligible}, "
        f"fetch LIMIT={soc_limit or 'none'} OFFSET={soc_off}; "
        f"marine_messages total={surv_total}, "
        f"surveillance LIMIT={surv_limit or 'none'} OFFSET={surv_off}; "
        f"lookback_hours={hours if hours is not None else 'all'}"
        + (f"; incremental_since>{since}" if since else "")
    )