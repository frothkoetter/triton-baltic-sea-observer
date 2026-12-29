from __future__ import annotations

import json
from typing import Any

import requests

SCHEMA = "triton/nifi-ingest/v1"


def build_envelope(
    *,
    simulator: str,
    attributes: dict[str, str],
    body: dict[str, Any] | None = None,
    body_text: str | None = None,
    content_type: str = "application/json",
) -> dict[str, Any]:
    msg: dict[str, Any] = {
        "schema": SCHEMA,
        "simulator": simulator,
        "content_type": content_type,
        "attributes": {k: str(v) for k, v in attributes.items()},
    }
    if body is not None:
        msg["body"] = body
    if body_text is not None:
        msg["body_text"] = body_text
    return msg


def post_ingest(
    *,
    url: str,
    token: str,
    envelope: dict[str, Any],
    timeout_seconds: int = 120,
) -> None:
    if not url:
        raise RuntimeError("NIFI_INGEST_URL is not set")
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    resp = requests.post(
        url,
        data=json.dumps(envelope, ensure_ascii=False).encode("utf-8"),
        headers=headers,
        timeout=timeout_seconds,
    )
    if resp.status_code >= 300:
        raise RuntimeError(
            f"NiFi ingest HTTP {resp.status_code}: {resp.text[:500]}"
        )