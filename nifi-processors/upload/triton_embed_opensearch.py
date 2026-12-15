"""Embed text chunks and bulk-index into OpenSearch (stdlib + optional openai)."""
from __future__ import annotations

import base64
import json
import ssl
import urllib.error
import urllib.request
from typing import Any


def parse_opensearch_jsonl(body: bytes) -> list[dict[str, Any]]:
    """Parse PutOpenSearchVector / NatoRagChunkExtract opensearch_jsonl body."""
    text = body.decode("utf-8", errors="replace").strip()
    if not text:
        return []
    records: list[dict[str, Any]] = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        row = json.loads(line)
        if "text" not in row and "page_content" in row:
            row = {"text": row["page_content"], "metadata": row.get("metadata") or {}}
        records.append(row)
    return records


def document_from_record(
    record: dict[str, Any],
    vector: list[float],
    *,
    text_field: str,
    vector_field: str,
    ranger_role: list[str] | None,
) -> dict[str, Any]:
    text = record.get("text") or ""
    meta = record.get("metadata") or {}
    doc: dict[str, Any] = {text_field: text, vector_field: vector}
    chunk_id = meta.get("chunk_id") or meta.get("id")
    if chunk_id:
        doc["chunk_id"] = str(chunk_id)
        doc["_id"] = str(chunk_id)
    if meta.get("source_id"):
        doc["source_id"] = str(meta["source_id"])
    if meta.get("page_start") not in (None, ""):
        try:
            doc["page_start"] = int(meta["page_start"])
        except (TypeError, ValueError):
            doc["page_start"] = meta["page_start"]
    if meta.get("classification_max"):
        doc["classification_max"] = str(meta["classification_max"])
    if meta.get("region_tags"):
        tags = meta["region_tags"]
        if isinstance(tags, str):
            doc["region_tags"] = [t.strip() for t in tags.split(",") if t.strip()]
        elif isinstance(tags, list):
            doc["region_tags"] = [str(t) for t in tags]
    if ranger_role:
        doc["ranger_role"] = ranger_role
    return doc


def embed_texts(
    texts: list[str],
    *,
    api_type: str,
    api_key: str,
    model: str,
    azure_endpoint: str,
    azure_deployment: str,
    azure_api_version: str,
    expected_dim: int,
) -> list[list[float]]:
    if not texts:
        return []
    try:
        from openai import AzureOpenAI, OpenAI
    except ImportError as e:
        raise RuntimeError(
            "openai package required in NiFi Python extension venv"
        ) from e

    api_type = api_type.strip().lower()
    if api_type == "azure":
        client = AzureOpenAI(
            api_version=azure_api_version,
            azure_endpoint=azure_endpoint.rstrip("/"),
            api_key=api_key,
        )
        deployment = azure_deployment or model
        vectors: list[list[float]] = []
        for t in texts:
            resp = client.embeddings.create(input=[t], model=deployment)
            vec = list(resp.data[0].embedding)
            if expected_dim and len(vec) != expected_dim:
                raise ValueError(f"embedding dim {len(vec)} != expected {expected_dim}")
            vectors.append(vec)
        return vectors

    client = OpenAI(api_key=api_key)
    vectors = []
    for t in texts:
        resp = client.embeddings.create(input=[t], model=model)
        vec = list(resp.data[0].embedding)
        if expected_dim and len(vec) != expected_dim:
            raise ValueError(f"embedding dim {len(vec)} != expected {expected_dim}")
        vectors.append(vec)
    return vectors


def bulk_ndjson(
    index: str,
    docs: list[dict[str, Any]],
) -> bytes:
    lines: list[str] = []
    for doc in docs:
        doc_id = doc.pop("_id", None)
        action: dict[str, Any] = {"index": {"_index": index}}
        if doc_id:
            action["index"]["_id"] = doc_id
        lines.append(json.dumps(action))
        lines.append(json.dumps(doc))
    return ("\n".join(lines) + "\n").encode("utf-8")


def opensearch_bulk(
    host: str,
    bulk_body: bytes,
    *,
    username: str,
    password: str,
    insecure_tls: bool,
) -> tuple[int, dict[str, Any]]:
    base = host.rstrip("/")
    url = f"{base}/_bulk?refresh=wait_for"
    headers = {"Content-Type": "application/x-ndjson"}
    if username:
        token = base64.b64encode(f"{username}:{password}".encode()).decode("ascii")
        headers["Authorization"] = f"Basic {token}"
    ctx = ssl.create_default_context()
    if insecure_tls:
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    req = urllib.request.Request(url, data=bulk_body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=300) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            return resp.status, payload
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace")
        try:
            payload = json.loads(body)
        except json.JSONDecodeError:
            payload = {"error": body[:2000]}
        return e.code, payload


def ingest_flowfile_body(
    body: bytes,
    *,
    index: str,
    text_field: str,
    vector_field: str,
    api_type: str,
    api_key: str,
    model: str,
    azure_endpoint: str,
    azure_deployment: str,
    azure_api_version: str,
    expected_dim: int,
    host: str,
    username: str,
    password: str,
    insecure_tls: bool,
    ranger_role: list[str] | None,
    max_chunks_per_flowfile: int,
) -> dict[str, Any]:
    records = parse_opensearch_jsonl(body)
    if not records:
        raise ValueError("no chunks in flowfile")
    if max_chunks_per_flowfile > 0:
        records = records[:max_chunks_per_flowfile]
    texts = [r.get("text") or "" for r in records]
    vectors = embed_texts(
        texts,
        api_type=api_type,
        api_key=api_key,
        model=model,
        azure_endpoint=azure_endpoint,
        azure_deployment=azure_deployment,
        azure_api_version=azure_api_version,
        expected_dim=expected_dim,
    )
    docs = [
        document_from_record(
            rec,
            vec,
            text_field=text_field,
            vector_field=vector_field,
            ranger_role=ranger_role,
        )
        for rec, vec in zip(records, vectors, strict=True)
    ]
    bulk = bulk_ndjson(index, docs)
    status, payload = opensearch_bulk(
        host,
        bulk,
        username=username,
        password=password,
        insecure_tls=insecure_tls,
    )
    errors = payload.get("errors") is True
    return {
        "http_status": status,
        "chunk_count": len(docs),
        "errors": errors,
        "opensearch": payload,
    }