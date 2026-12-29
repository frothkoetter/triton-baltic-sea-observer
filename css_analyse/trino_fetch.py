"""Fetch SOCMINT and marine surveillance rows from Iceberg (Trino)."""
from __future__ import annotations

import os
from typing import Any, Iterator

import trino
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


def iter_ops_documents(
    surveillance: list[dict[str, Any]],
    socmint: list[dict[str, Any]],
) -> Iterator[dict[str, Any]]:
    """Normalize warehouse rows to OpenSearch _source payloads (no vector yet)."""
    for row in surveillance:
        subject = (row.get("message_subject") or "").strip()
        body = (row.get("message_text") or "").strip()
        text = f"{subject}\n{body}".strip() if subject else body
        if not text:
            continue
        mid = (row.get("message_id") or "").strip()
        dtg = (row.get("message_dtg") or "").strip()
        if mid and dtg:
            doc_id = f"{mid}|{dtg}"
        elif mid:
            doc_id = mid
        else:
            doc_id = f"surv-{hash(text) & 0xFFFFFFFF:x}"
        yield {
            "source_type": "surveillance",
            "document_id": doc_id,
            "text": text,
            "message_timestamp": row.get("message_timestamp"),
            "latitude": row.get("message_latitude"),
            "longitude": row.get("message_longitude"),
            "message_from": row.get("message_from"),
            "message_to": row.get("message_to"),
            "message_subject": subject or None,
            "report_class": row.get("report_class"),
            "region_tag": "baltic",
        }

    for row in socmint:
        text = (row.get("tweet") or "").strip()
        if not text:
            continue
        user = (row.get("user_username") or row.get("user_name") or "unknown").strip()
        ts = (row.get("ts") or "").strip()
        scenario = (row.get("scenario_id") or "").strip()
        # scenario_id is a *template* in NiFi sim — many posts share it; id must be per event.
        doc_id = "|".join(
            p for p in (scenario, user, ts) if p
        ) or f"socmint-{hash(text) & 0xFFFFFFFF:x}"
        yield {
            "source_type": "socmint",
            "document_id": doc_id,
            "text": text,
            "message_timestamp": ts,
            "latitude": row.get("latitude"),
            "longitude": row.get("longitude"),
            "platform": row.get("platform"),
            "intel_category": row.get("intel_category"),
            "trust_tag": row.get("trust_tag"),
            "disinformation_flag": bool(row.get("disinformation_flag")),
            "scenario_id": scenario or None,
            "user_username": user,
            "region_tag": "baltic",
        }