"""Normalize warehouse rows to OpenSearch documents (no Trino dependency)."""
from __future__ import annotations

from typing import Any, Iterator


def iter_ops_documents(
    surveillance: list[dict[str, Any]],
    socmint: list[dict[str, Any]],
) -> Iterator[dict[str, Any]]:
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
        doc_id = "|".join(p for p in (scenario, user, ts) if p) or (
            f"socmint-{hash(text) & 0xFFFFFFFF:x}"
        )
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