from __future__ import annotations

import os
import uuid
from datetime import datetime, timezone
from typing import Any

SCHEMA = "triton/nifi-ingest/v1"


def get_s3_client() -> Any:
    import boto3

    session = boto3.session.Session()
    kwargs: dict[str, Any] = {}
    endpoint = os.environ.get("AWS_ENDPOINT_URL") or os.environ.get("S3_ENDPOINT_URL")
    if endpoint:
        kwargs["endpoint_url"] = endpoint
    region = os.environ.get("AWS_DEFAULT_REGION") or os.environ.get("AWS_REGION")
    if region:
        kwargs["region_name"] = region
    return session.client("s3", **kwargs)


def upload_bytes(
    *,
    bucket: str,
    key: str,
    data: bytes,
    content_type: str,
) -> str:
    client = get_s3_client()
    client.put_object(
        Bucket=bucket,
        Key=key,
        Body=data,
        ContentType=content_type,
    )
    return f"s3a://{bucket}/{key}"


def unique_key(prefix: str, basename: str) -> tuple[str, str]:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    uid = uuid.uuid4().hex[:8]
    name = basename
    if "." in basename:
        stem, dot, ext = basename.rpartition(".")
        name = f"{stem}_{stamp}_{uid}.{ext}"
    else:
        name = f"{basename}_{stamp}_{uid}"
    key = f"{prefix.rstrip('/')}/{name}"
    return key, name