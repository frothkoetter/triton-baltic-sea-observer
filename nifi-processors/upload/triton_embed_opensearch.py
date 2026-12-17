"""Embed text chunks and bulk-index into OpenSearch (stdlib + optional openai)."""
from __future__ import annotations

import json
import re
import ssl
from typing import Any

from triton_opensearch_kerberos import (
    java_http_post_json,
    opensearch_bulk,
    ssl_context_for_opensearch,
)


def sanitize_azure_secret(value: str) -> str:
    """Strip whitespace/BOM/quotes from CDF parameter or copy-paste."""
    return (value or "").strip().strip('"').strip("'").lstrip("\ufeff")


def azure_embeddings_401_hint(*, base: str, deployment: str) -> str:
    safe_base = (base or "").split("?")[0]
    return (
        f" — called {safe_base}/openai/deployments/{deployment or '?'}/embeddings "
        "(header api-key). Key and Endpoint must be from the **same** Azure OpenAI "
        "resource in Portal; NiFi param nato.rag.azure.openai.api.key "
        "(not nato.rag.openai.api.key). After fixing CDF parameters, restart the flow deployment."
    )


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


def parse_embeddings_json_response(
    text: str,
    *,
    http_code: int,
    url: str = "",
) -> dict[str, Any]:
    """Azure/OpenAI embeddings body must be JSON; avoid opaque json.loads errors."""
    raw = text or ""
    body = raw.strip()
    if body and all(c == "\x00" for c in raw):
        safe_url = (url or "").split("?")[0]
        raise RuntimeError(
            f"Azure/OpenAI embeddings JVM HTTP read returned null bytes (HTTP {http_code}). "
            f"URL={safe_url or '(unknown)'} — deploy EmbedPut 1.3.10+ (Py4J byte[] fix)."
        )
    if not body:
        safe_url = (url or "").split("?")[0]
        raise RuntimeError(
            f"Azure/OpenAI embeddings returned empty body (HTTP {http_code}). "
            f"URL={safe_url or '(unknown)'} — check Endpoint, Deployment Name, and API key."
        )
    try:
        return json.loads(body)
    except json.JSONDecodeError as exc:
        snippet = body[:320].replace("\n", " ")
        safe_url = (url or "").split("?")[0]
        raise RuntimeError(
            f"Azure/OpenAI embeddings returned non-JSON (HTTP {http_code}): {snippet!r} "
            f"URL={safe_url or '(unknown)'} — proxy HTML, wrong host, or blocked egress?"
        ) from exc


def normalize_azure_openai_config(
    endpoint: str,
    deployment: str,
    api_version: str,
) -> tuple[str, str, str]:
    """Strip pasted deployment URLs; return (resource_base, deployment_name, api_version)."""
    ep = (endpoint or "").strip()
    dep = (deployment or "").strip()
    ver = (api_version or "2024-02-01").strip()
    if not ep:
        return ep, dep, ver
    if "/openai/deployments/" in ep:
        root = re.match(r"(https?://[^/?#]+)", ep, re.IGNORECASE)
        if root:
            ep = root.group(1)
        mdep = re.search(r"/openai/deployments/([^/?#]+)", endpoint, re.IGNORECASE)
        if mdep and (not dep or "CHANGEME" in dep.upper()):
            dep = mdep.group(1)
        mver = re.search(r"[?&]api-version=([^&]+)", endpoint, re.IGNORECASE)
        if mver:
            ver = mver.group(1)
    ep = ep.rstrip("/")
    if ep.lower().endswith("/openai"):
        ep = ep[: -len("/openai")]
    return ep, dep, ver


def _http_post_json(
    url: str,
    headers: dict[str, str],
    payload: dict[str, Any],
    *,
    ca_certificate_path: str = "",
    insecure_tls: bool = False,
    jvm: Any = None,
) -> dict[str, Any]:
    import urllib.error
    import urllib.request

    if jvm is not None:
        return java_http_post_json(
            jvm,
            url,
            headers,
            payload,
            ca_certificate_path=ca_certificate_path,
            insecure_tls=insecure_tls,
        )

    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={**headers, "Content-Type": "application/json"},
    )
    ctx = ssl_context_for_opensearch(
        ca_certificate_path=ca_certificate_path,
        insecure_tls=insecure_tls,
        jvm=jvm,
    )
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=180) as resp:
            raw = resp.read().decode("utf-8")
            return parse_embeddings_json_response(raw, http_code=resp.status, url=url)
    except urllib.error.URLError as e:
        reason = str(getattr(e, "reason", e))
        msg = str(e)
        if "CERTIFICATE_VERIFY_FAILED" in reason or "CERTIFICATE_VERIFY_FAILED" in msg:
            raise RuntimeError(
                "Azure/OpenAI embeddings HTTPS TLS verify failed "
                f"({reason[:200]}). On DFX without cm-auto-global_cacerts.pem, deploy "
                "EmbedPut 1.3.6+ (JVM egress). Short-term: Insecure TLS=true on EmbedPut."
            ) from e
        raise RuntimeError(f"Azure/OpenAI embeddings request failed: {msg[:500]}") from e
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", errors="replace")
        hint = ""
        if e.code == 404:
            hint = (
                " — check Azure OpenAI Endpoint (resource base only) and Deployment Name "
                "(Azure Portal *deployment* id, e.g. cemea-hol-text-embedding-3-large, "
                "not the model name text-embedding-3-large)"
            )
        if e.code == 401:
            hint = (
                " — invalid api-key or Endpoint hostname for that key "
                "(same resource in Azure Portal)"
            )
        raise RuntimeError(f"embeddings HTTP {e.code}: {detail[:800]}{hint}") from e


def _vectors_from_embedding_response(
    data: dict[str, Any],
    expected_dim: int,
) -> list[list[float]]:
    rows = sorted(data.get("data") or [], key=lambda row: int(row.get("index", 0)))
    vectors: list[list[float]] = []
    for row in rows:
        vec = list(row["embedding"])
        if expected_dim and len(vec) != expected_dim:
            raise ValueError(f"embedding dim {len(vec)} != expected {expected_dim}")
        vectors.append(vec)
    if not vectors:
        raise RuntimeError("embeddings response contained no vectors")
    return vectors


def _embed_azure_http(
    texts: list[str],
    *,
    azure_api_key: str,
    azure_endpoint: str,
    azure_deployment: str,
    azure_api_version: str,
    expected_dim: int,
    ca_certificate_path: str = "",
    insecure_tls: bool = False,
    jvm: Any = None,
) -> list[list[float]]:
    azure_api_key = sanitize_azure_secret(azure_api_key)
    azure_endpoint = sanitize_azure_secret(azure_endpoint)
    azure_deployment = sanitize_azure_secret(azure_deployment)
    if not azure_api_key:
        raise ValueError("Azure OpenAI API Key required")
    if "CHANGEME" in azure_api_key.upper():
        raise ValueError(
            "Azure API key still placeholder — set CDF parameter "
            "nato.rag.azure.openai.api.key (sensitive)"
        )
    base, deployment, api_ver = normalize_azure_openai_config(
        azure_endpoint,
        azure_deployment,
        azure_api_version,
    )
    if not deployment:
        raise ValueError("Azure Deployment Name required")
    if "CHANGEME" in base.upper() or "CHANGEME" in deployment.upper():
        raise ValueError(
            "Azure Endpoint/Deployment still CHANGEME — set nato.rag.azure.openai.endpoint "
            "and .deployment to your Azure resource (see NATO_RAG_DEPLOY.md smoke example)"
        )
    url = (
        f"{base}/openai/deployments/{deployment}/embeddings"
        f"?api-version={api_ver}"
    )
    payload = _http_post_json(
        url,
        {"api-key": azure_api_key},
        {"input": texts},
        ca_certificate_path=ca_certificate_path,
        insecure_tls=insecure_tls,
        jvm=jvm,
    )
    return _vectors_from_embedding_response(payload, expected_dim)


def _embed_openai_http(
    texts: list[str],
    *,
    openai_api_key: str,
    model: str,
    expected_dim: int,
    ca_certificate_path: str = "",
    insecure_tls: bool = False,
    jvm: Any = None,
) -> list[list[float]]:
    if not openai_api_key:
        raise ValueError("OpenAI API Key required for public OpenAI API")
    url = "https://api.openai.com/v1/embeddings"
    headers = {"Authorization": f"Bearer {openai_api_key}"}
    payload = _http_post_json(
        url,
        headers,
        {"model": model, "input": texts},
        ca_certificate_path=ca_certificate_path,
        insecure_tls=insecure_tls,
        jvm=jvm,
    )
    return _vectors_from_embedding_response(payload, expected_dim)


def embed_texts_cloud(
    texts: list[str],
    *,
    api_type: str,
    azure_api_key: str,
    openai_api_key: str,
    model: str,
    azure_endpoint: str,
    azure_deployment: str,
    azure_api_version: str,
    expected_dim: int,
    ca_certificate_path: str = "",
    insecure_tls: bool = False,
    jvm: Any = None,
) -> list[list[float]]:
    if not texts:
        return []
    api_type = api_type.strip().lower()
    # Prefer NiFi JVM HTTPS when jvm is set (DFX trustStore); else stdlib urllib + CA / Insecure TLS.
    if api_type == "azure":
        base, dep, ver = normalize_azure_openai_config(
            azure_endpoint,
            azure_deployment or model,
            azure_api_version,
        )
        return _embed_azure_http(
            texts,
            azure_api_key=azure_api_key,
            azure_endpoint=base,
            azure_deployment=dep,
            azure_api_version=ver,
            expected_dim=expected_dim,
            ca_certificate_path=ca_certificate_path,
            insecure_tls=insecure_tls,
            jvm=jvm,
        )
    if api_type == "openai":
        return _embed_openai_http(
            texts,
            openai_api_key=openai_api_key,
            model=model,
            expected_dim=expected_dim,
            ca_certificate_path=ca_certificate_path,
            insecure_tls=insecure_tls,
            jvm=jvm,
        )
    raise ValueError(f"unsupported Embedding API Type: {api_type!r}")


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


def _ingest_records(
    records: list[dict[str, Any]],
    vectors: list[list[float]],
    *,
    index: str,
    text_field: str,
    vector_field: str,
    host: str,
    username: str,
    password: str,
    ca_certificate_path: str,
    insecure_tls: bool,
    ranger_role: list[str] | None,
    jvm: Any,
    kerberos_user: Any,
) -> dict[str, Any]:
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
    from triton_opensearch_kerberos import (
        MODULE_VERSION,
        normalize_opensearch_host,
        opensearch_bulk_url,
    )

    host = normalize_opensearch_host(host)
    bulk = bulk_ndjson(index, docs)
    bulk_url = opensearch_bulk_url(host)
    status, payload = opensearch_bulk(
        host,
        bulk,
        username=username,
        password=password,
        ca_certificate_path=ca_certificate_path,
        insecure_tls=insecure_tls,
        jvm=jvm,
        kerberos_user=kerberos_user,
    )
    errors = payload.get("errors") is True
    return {
        "http_status": status,
        "chunk_count": len(docs),
        "errors": errors,
        "opensearch": payload,
        "bulk_url": bulk_url,
        "bulk_bytes": len(bulk),
        "jvm_helper": MODULE_VERSION,
    }


def _prepare_records(body: bytes, max_chunks_per_flowfile: int) -> list[dict[str, Any]]:
    records = parse_opensearch_jsonl(body)
    if not records:
        raise ValueError("no chunks in flowfile")
    if max_chunks_per_flowfile > 0:
        records = records[:max_chunks_per_flowfile]
    return records


def ingest_flowfile_cloud(
    body: bytes,
    *,
    index: str,
    text_field: str,
    vector_field: str,
    api_type: str,
    azure_api_key: str,
    openai_api_key: str,
    model: str,
    azure_endpoint: str,
    azure_deployment: str,
    azure_api_version: str,
    expected_dim: int,
    host: str,
    username: str,
    password: str,
    ca_certificate_path: str,
    insecure_tls: bool,
    ranger_role: list[str] | None,
    max_chunks_per_flowfile: int,
    jvm: Any = None,
    kerberos_user: Any = None,
) -> dict[str, Any]:
    records = _prepare_records(body, max_chunks_per_flowfile)
    texts = [r.get("text") or "" for r in records]
    vectors = embed_texts_cloud(
        texts,
        api_type=api_type,
        azure_api_key=azure_api_key,
        openai_api_key=openai_api_key,
        model=model,
        azure_endpoint=azure_endpoint,
        azure_deployment=azure_deployment,
        azure_api_version=azure_api_version,
        expected_dim=expected_dim,
        ca_certificate_path=ca_certificate_path,
        insecure_tls=insecure_tls,
        jvm=jvm,
    )
    return _ingest_records(
        records,
        vectors,
        index=index,
        text_field=text_field,
        vector_field=vector_field,
        host=host,
        username=username,
        password=password,
        ca_certificate_path=ca_certificate_path,
        insecure_tls=insecure_tls,
        ranger_role=ranger_role,
        jvm=jvm,
        kerberos_user=kerberos_user,
    )


# Back-compat alias for tests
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
    ca_certificate_path: str = "",
) -> dict[str, Any]:
    azure_key = api_key if api_type == "azure" else ""
    openai_key = api_key if api_type == "openai" else ""
    return ingest_flowfile_cloud(
        body,
        index=index,
        text_field=text_field,
        vector_field=vector_field,
        api_type=api_type,
        azure_api_key=azure_key,
        openai_api_key=openai_key,
        model=model,
        azure_endpoint=azure_endpoint,
        azure_deployment=azure_deployment,
        azure_api_version=azure_api_version,
        expected_dim=expected_dim,
        host=host,
        username=username,
        password=password,
        ca_certificate_path=ca_certificate_path,
        insecure_tls=insecure_tls,
        ranger_role=ranger_role,
        max_chunks_per_flowfile=max_chunks_per_flowfile,
    )