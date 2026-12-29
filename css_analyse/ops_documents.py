"""Normalize warehouse rows to OpenSearch documents (no Trino dependency)."""
from __future__ import annotations

import hashlib
from typing import Any, Iterator


def _text_fingerprint(text: str, nbytes: int = 16) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[: nbytes]


def _join_id(*parts: str) -> str:
    return "|".join(p for p in parts if p)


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
        fp = _text_fingerprint(text)
        if mid and dtg:
            doc_id = _join_id(mid, dtg, fp)
        elif mid:
            doc_id = _join_id(mid, fp)
        else:
            doc_id = f"surv-{fp}"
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
        # NiFi MessengerSimulator sets one ts per flowfile batch — reuse scenario|user|ts without text collides.
        fp = _text_fingerprint(text)
        doc_id = _join_id(scenario, user, ts, fp) if (scenario or user or ts) else f"socmint-{fp}"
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