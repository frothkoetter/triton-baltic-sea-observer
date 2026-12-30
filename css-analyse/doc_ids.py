"""Stable per-row OpenSearch document_id (one warehouse row → one id)."""
from __future__ import annotations

import hashlib
import json
from typing import Any


class DocIdDeduper:
    """Suffix ~2, ~3 when two Trino rows serialize identically (re-ingest duplicates)."""

    def __init__(self) -> None:
        self._counts: dict[str, int] = {}

    def unique(self, base: str) -> str:
        n = self._counts.get(base, 0) + 1
        self._counts[base] = n
        return base if n == 1 else f"{base}~{n}"


def row_fingerprint(row: dict[str, Any]) -> str:
    payload = json.dumps(row, sort_keys=True, default=str, ensure_ascii=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:24]


DOC_ID_SCHEMA_VERSION = 3