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
    "iter_ops_documents",
]
from trino.auth import BasicAuthentication


def trino_connect():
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


def _hours() -> int:
    return int(os.environ.get("OPS_TEXT_LOOKBACK_HOURS", "168"))


def fetch_surveillance_rows(conn) -> list[dict[str, Any]]:
    hours = _hours()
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
  WHERE message_timestamp >= current_timestamp - interval '{hours}' hour
    ORDER BY message_timestamp DESC
    LIMIT {int(os.environ.get("OPS_TEXT_SURVEILLANCE_LIMIT", "5000"))}
    """
    cur = conn.cursor()
    cur.execute(sql)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def fetch_socmint_rows(conn) -> list[dict[str, Any]]:
    hours = _hours()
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
      AND longitude BETWEEN 9.0 AND 31.0
      AND coalesce(
        try(from_iso8601_timestamp(ts)),
        try(from_iso8601_timestamp(replace(ts, 'Z', '+00:00'))),
        try_cast(replace(ts, 'Z', '') AS timestamp)
      ) >= current_timestamp - interval '{hours}' hour
    ORDER BY coalesce(
      try(from_iso8601_timestamp(ts)),
      try(from_iso8601_timestamp(replace(ts, 'Z', '+00:00'))),
      try_cast(replace(ts, 'Z', '') AS timestamp)
    ) DESC
    LIMIT {int(os.environ.get("OPS_TEXT_SOCMINT_LIMIT", "5000"))}
    """
    cur = conn.cursor()
    cur.execute(sql)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]