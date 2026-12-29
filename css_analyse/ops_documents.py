"""Normalize warehouse rows to OpenSearch documents (no Trino dependency)."""
from __future__ import annotations

from typing import Any, Iterator

from doc_ids import DocIdDeduper, row_fingerprint

DOC_ID_SCHEMA_VERSION = 3


def iter_ops_documents(
    surveillance: list[dict[str, Any]],
    socmint: list[dict[str, Any]],
) -> Iterator[dict[str, Any]]:
    dedupe = DocIdDeduper()
    for row in surveillance:
        subject = (row.get("message_subject") or "").strip()
        body = (row.get("message_text") or "").strip()
        text = f"{subject}\n{body}".strip() if subject else body
        if not text:
            continue
        doc_id = dedupe.unique(f"surveillance-{row_fingerprint(row)}")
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
        # Scenario template → identical tweet text; same ts per NiFi batch — hash full row (metrics, trust, …).
        doc_id = dedupe.unique(f"socmint-{row_fingerprint(row)}")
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