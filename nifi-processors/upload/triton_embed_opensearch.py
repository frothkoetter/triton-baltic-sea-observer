"""Embed text chunks and bulk-index into OpenSearch (stdlib + optional openai)."""
from __future__ import annotations

import json
import re
import ssl
from typing import Any

from triton_opensearch_kerberos import opensearch_bulk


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


def _urllib_ssl_context(*, insecure_tls: bool) -> ssl.SSLContext:
    if insecure_tls:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return ctx
    try:
        import truststore

        truststore.inject_into_ssl()
    except ImportError:
        pass
    return ssl.create_default_context()


def _http_post_json(
    url: str,
    headers: dict[str, str],
    payload: dict[str, Any],
    *,
    insecure_tls: bool = False,
) -> dict[str, Any]:
    import urllib.error
    import urllib.request

    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={**headers, "Content-Type": "application/json"},
    )
    ctx = _urllib_ssl_context(insecure_tls=insecure_tls)
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=180) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", errors="replace")
        hint = ""
        if e.code == 404:
            hint = (
                " — check Azure OpenAI Endpoint (resource base only) and Deployment Name "
                "(Azure Portal *deployment* id, e.g. cemea-hol-text-embedding-3-large, "
                "not the model name text-embedding-3-large)"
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
    insecure_tls: bool = False,
) -> list[list[float]]:
    if not azure_api_key:
        raise ValueError("Azure OpenAI API Key required")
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
        insecure_tls=insecure_tls,
    )
    return _vectors_from_embedding_response(payload, expected_dim)


def _embed_openai_http(
    texts: list[str],
    *,
    openai_api_key: str,
    model: str,
    expected_dim: int,
    insecure_tls: bool = False,
) -> list[list[float]]:
    if not openai_api_key:
        raise ValueError("OpenAI API Key required for public OpenAI API")
    url = "https://api.openai.com/v1/embeddings"
    headers = {"Authorization": f"Bearer {openai_api_key}"}
    payload = _http_post_json(
        url, headers, {"model": model, "input": texts}, insecure_tls=insecure_tls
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
    insecure_tls: bool = False,
) -> list[list[float]]:
    if not texts:
        return []
    api_type = api_type.strip().lower()
    try:
        from openai import AzureOpenAI, OpenAI
    except ImportError:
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
                insecure_tls=insecure_tls,
            )
        return _embed_openai_http(
            texts,
            openai_api_key=openai_api_key,
            model=model,
            expected_dim=expected_dim,
            insecure_tls=insecure_tls,
        )
    if api_type == "azure":
        if not azure_api_key:
            raise ValueError("Azure OpenAI API Key required")
        base, deployment, api_ver = normalize_azure_openai_config(
            azure_endpoint,
            azure_deployment or model,
            azure_api_version,
        )
        if "CHANGEME" in base.upper() or "CHANGEME" in (deployment or "").upper():
            raise ValueError(
                "Azure Endpoint/Deployment still CHANGEME — set Parameters/Vault for Azure OpenAI"
            )
        client = AzureOpenAI(
            api_version=api_ver,
            azure_endpoint=base,
            api_key=azure_api_key,
        )
        vectors: list[list[float]] = []
        for t in texts:
            resp = client.embeddings.create(input=[t], model=deployment)
            vec = list(resp.data[0].embedding)
            if expected_dim and len(vec) != expected_dim:
                raise ValueError(f"embedding dim {len(vec)} != expected {expected_dim}")
            vectors.append(vec)
        return vectors

    if not openai_api_key:
        raise ValueError("OpenAI API Key required for public OpenAI API")
    client = OpenAI(api_key=openai_api_key)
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
    bulk = bulk_ndjson(index, docs)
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
        insecure_tls=insecure_tls,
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