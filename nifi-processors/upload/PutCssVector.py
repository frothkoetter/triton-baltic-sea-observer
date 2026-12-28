"""
PutCssVector — embed text or a PDF and index it in Cloudera Semantic Search.

Accepts JSONL (`{"text", "metadata"}`, same shape as NatoRagChunkExtract
opensearch_jsonl) or a PDF (PyMuPDF). Embeddings come from Azure OpenAI
(`openai` Azure client). The index write uses opensearch-py (Username/Password
+ CA), Lucene HNSW, cosinesimil — the CSS knn mapping used by the TRITON clients.

NiFi pip-installs ProcessorDetails.dependencies into this processor's venv only.
Do not copy them into upload/requirements.txt: that file is installed for every
Python processor, and pymupdf 2.2 also installs onnxruntime.

azure-core is required. onScheduled builds the client with AzureKeyCredential;
without azure-core, NiFi logs ModuleNotFoundError: No module named 'azure'.
openai, pymupdf, and opensearch-py do not provide that package.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from nifiapi.flowfiletransform import FlowFileTransform, FlowFileTransformResult
from nifiapi.properties import ExpressionLanguageScope, PropertyDescriptor, StandardValidators

_EXT_DIR = Path(__file__).resolve().parent
_CA_PEM_BASENAME = "cm-auto-global_cacerts.pem"
_CA_CANDIDATES: tuple[str, ...] = (
    "/opt/nifi/nifi-current/python/extensions/cm-auto-global_cacerts.pem",
    "/opt/cloudera/AutoTLS/cm-auto-global_cacerts.pem",
    "/etc/cloudera/autotls/cm-auto-global_cacerts.pem",
    "/var/lib/cloudera-scm-agent/certs/cm-auto-global_cacerts.pem",
    "/etc/nifi/certs/cm-auto-global_cacerts.pem",
)


def normalize_azure_openai_config(
    endpoint: str,
    deployment: str,
    api_version: str,
) -> tuple[str, str, str]:
    """Strip a pasted deployment URL down to resource base, deployment, api version."""
    import re

    ep = (endpoint or "").strip()
    dep = (deployment or "").strip()
    ver = (api_version or "2024-02-01").strip()
    if "/openai/deployments/" in ep:
        root = re.match(r"(https?://[^/?#]+)", ep, re.IGNORECASE)
        if root:
            ep = root.group(1)
        found = re.search(r"/openai/deployments/([^/?#]+)", endpoint, re.IGNORECASE)
        if found and (not dep or "CHANGEME" in dep.upper()):
            dep = found.group(1)
        found_ver = re.search(r"[?&]api-version=([^&]+)", endpoint, re.IGNORECASE)
        if found_ver:
            ver = found_ver.group(1)
    ep = ep.rstrip("/")
    if ep.lower().endswith("/openai"):
        ep = ep[: -len("/openai")]
    return ep, dep, ver


def chunk_plain_text(text: str, max_tokens: int, overlap_ratio: float) -> list[str]:
    """Word-window chunks. max_tokens <= 0 returns the whole text as one chunk."""
    words = [w for w in (text or "").split() if w]
    if not words:
        return []
    if max_tokens <= 0 or len(words) <= max_tokens:
        return [" ".join(words)]
    overlap = max(0, int(max_tokens * overlap_ratio))
    if overlap >= max_tokens:
        overlap = max(0, max_tokens - 1)
    step = max(1, max_tokens - overlap)
    chunks: list[str] = []
    index = 0
    while index < len(words):
        chunks.append(" ".join(words[index : index + max_tokens]))
        if index + max_tokens >= len(words):
            break
        index += step
    return chunks


def is_pdf_payload(data: bytes, filename: str = "", mime: str = "") -> bool:
    if data.startswith(b"%PDF"):
        return True
    if (filename or "").lower().endswith(".pdf"):
        return True
    return "pdf" in (mime or "").lower()


def looks_like_jsonl(data: bytes) -> bool:
    for line in data.splitlines():
        stripped = line.strip()
        if stripped:
            return stripped.startswith(b"{")
    return False


def parse_jsonl_documents(data: bytes, id_field_name: str | None, file_name: str) -> list[dict[str, Any]]:
    """JSONL rows with text + optional metadata. Blank lines are skipped."""
    rows: list[dict[str, Any]] = []
    text = data.decode("utf-8")
    for line_no, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            doc = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Could not parse line {line_no} as JSON") from exc
        if not isinstance(doc, dict):
            raise ValueError(f"Line {line_no} is not a JSON object")
        body = doc.get("text")
        if not isinstance(body, str) or not body.strip():
            raise ValueError(f"Line {line_no} is missing a non-empty text field")
        metadata = doc.get("metadata") if isinstance(doc.get("metadata"), dict) else {}
        doc_id = None
        if id_field_name:
            doc_id = metadata.get(id_field_name)
        if doc_id is None:
            doc_id = f"{file_name}-{line_no}"
        rows.append({"text": body, "metadata": metadata, "id": str(doc_id)})
    if not rows:
        raise ValueError("JSONL payload contained no documents")
    return rows


def pdf_page_texts(data: bytes, max_pages: int) -> list[str]:
    import pymupdf

    doc = pymupdf.open(stream=data, filetype="pdf")
    try:
        limit = doc.page_count if max_pages <= 0 else min(doc.page_count, max_pages)
        return [(doc[i].get_text() or "") for i in range(limit)]
    finally:
        doc.close()


def documents_from_pdf(
    data: bytes,
    *,
    file_name: str,
    source_id: str,
    max_pages: int,
    max_tokens: int,
    overlap_ratio: float,
    max_chunks: int,
) -> list[dict[str, Any]]:
    pages = pdf_page_texts(data, max_pages)
    rows: list[dict[str, Any]] = []
    for page_no, page_text in enumerate(pages, start=1):
        for seq, chunk in enumerate(chunk_plain_text(page_text, max_tokens, overlap_ratio)):
            rows.append(
                {
                    "text": chunk,
                    "metadata": {
                        "source_id": source_id,
                        "filename": file_name,
                        "page_start": page_no,
                        "page_end": page_no,
                        "chunk_id": f"{source_id}:page:{page_no}:seq:{seq}",
                    },
                    "id": f"{file_name}-p{page_no}-{seq}",
                }
            )
            if max_chunks and len(rows) >= max_chunks:
                return rows
    if not rows:
        raise ValueError("PDF contained no extractable text")
    return rows


def documents_from_plain_text(
    data: bytes,
    *,
    file_name: str,
    source_id: str,
    max_tokens: int,
    overlap_ratio: float,
    max_chunks: int,
) -> list[dict[str, Any]]:
    text = data.decode("utf-8", errors="replace")
    rows: list[dict[str, Any]] = []
    for seq, chunk in enumerate(chunk_plain_text(text, max_tokens, overlap_ratio)):
        rows.append(
            {
                "text": chunk,
                "metadata": {
                    "source_id": source_id,
                    "filename": file_name,
                    "chunk_id": f"{source_id}:seq:{seq}",
                },
                "id": f"{file_name}-{seq}",
            }
        )
        if max_chunks and len(rows) >= max_chunks:
            break
    if not rows:
        raise ValueError("FlowFile contained no text")
    return rows


def resolve_ca_path(configured: str | None) -> str:
    raw = (configured or "").strip()
    names: list[str] = []
    if raw:
        names.append(raw)
        names.append(str(_EXT_DIR / Path(raw).name))
    else:
        names.append(str(_EXT_DIR / _CA_PEM_BASENAME))
    names.extend(_CA_CANDIDATES)
    seen: set[str] = set()
    for candidate in names:
        if not candidate or candidate in seen:
            continue
        seen.add(candidate)
        if Path(candidate).is_file():
            return candidate
    return raw


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, list):
        return [_json_safe(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    return str(value)


def _source_document(
    row: dict[str, Any],
    vector: list[float],
    *,
    text_field: str,
    vector_field: str,
) -> dict[str, Any]:
    source: dict[str, Any] = {
        text_field: row["text"],
        vector_field: vector,
    }
    metadata = row.get("metadata") or {}
    if isinstance(metadata, dict):
        for key, value in metadata.items():
            if value is None or key in source:
                continue
            source[str(key)] = _json_safe(value)
    return source


def css_index_body(dimension: int, text_field: str, vector_field: str) -> dict[str, Any]:
    """Lucene HNSW + cosinesimil, matching the TRITON CSS k-NN client."""
    return {
        "settings": {"index": {"knn": True}},
        "mappings": {
            "properties": {
                text_field: {"type": "text"},
                vector_field: {
                    "type": "knn_vector",
                    "dimension": dimension,
                    "space_type": "cosinesimil",
                    "method": {
                        "name": "hnsw",
                        "engine": "lucene",
                        "parameters": {"ef_construction": 128, "m": 16},
                    },
                },
            }
        },
    }


def _azure_client(api_key: str, endpoint: str, api_version: str):
    from azure.core.credentials import AzureKeyCredential
    from openai import AzureOpenAI

    key = (api_key or "").strip()
    if not key:
        raise ValueError("Azure OpenAI API Key required")
    if "CHANGEME" in key.upper():
        raise ValueError(
            "Azure API key is still a placeholder — set nato.rag.azure.openai.api.key"
        )
    endpoint = (endpoint or "").strip().rstrip("/")
    if not endpoint:
        raise ValueError("Azure OpenAI Endpoint required")
    credential = AzureKeyCredential(key)
    return AzureOpenAI(
        api_key=credential.key,
        azure_endpoint=f"{endpoint}/",
        api_version=(api_version or "2024-02-01").strip(),
    )


class _AzureEmbeddingService:
    def __init__(self, client: Any, deployment: str, expected_dim: int) -> None:
        self.client = client
        self.deployment = deployment
        self.expected_dim = expected_dim

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        vectors: list[list[float]] = []
        batch_size = 16
        for start in range(0, len(texts), batch_size):
            batch = texts[start : start + batch_size]
            response = self.client.embeddings.create(model=self.deployment, input=batch)
            rows = sorted(response.data, key=lambda row: row.index)
            if len(rows) != len(batch):
                raise RuntimeError(
                    f"Azure embeddings returned {len(rows)} vectors for {len(batch)} inputs"
                )
            for row in rows:
                vector = [float(v) for v in row.embedding]
                if self.expected_dim and len(vector) != self.expected_dim:
                    raise ValueError(
                        f"embedding dim {len(vector)} != expected {self.expected_dim}"
                    )
                vectors.append(vector)
        return vectors


def create_embedding_service(context) -> _AzureEmbeddingService:
    api_key = context.getProperty(PutCssVector.AZURE_OPENAI_API_KEY).getValue()
    endpoint = context.getProperty(PutCssVector.AZURE_ENDPOINT).getValue()
    deployment = context.getProperty(PutCssVector.AZURE_DEPLOYMENT).getValue()
    api_version = context.getProperty(PutCssVector.AZURE_API_VERSION).getValue() or "2024-02-01"
    dim_raw = context.getProperty(PutCssVector.VECTOR_DIMENSION).getValue() or "0"
    base, dep, ver = normalize_azure_openai_config(endpoint or "", deployment or "", api_version)
    if not dep or "CHANGEME" in dep.upper() or "CHANGEME" in base.upper():
        raise RuntimeError(
            "Azure Endpoint and Deployment Name must be the Portal resource and deployment id"
        )
    client = _azure_client(api_key or "", base, ver)
    try:
        expected_dim = int(dim_raw)
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"Vector Dimension is not an integer: {dim_raw!r}") from exc
    return _AzureEmbeddingService(client, dep, expected_dim)


def _as_bool(value: str | None) -> bool:
    return (value or "").strip().lower() in {"true", "1", "yes"}


def build_opensearch_client(http_host: str, username: str, password: str, ca_path: str, insecure: bool):
    from opensearchpy import OpenSearch

    parsed = urlparse((http_host or "").strip())
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError(f"HTTP Host must be an http(s) URL, got {http_host!r}")
    use_ssl = parsed.scheme == "https"
    port = parsed.port or (443 if use_ssl else 80)
    prefix = (parsed.path or "").rstrip("/")
    kwargs: dict[str, Any] = {
        "hosts": [{"host": parsed.hostname, "port": port}],
        "use_ssl": use_ssl,
        "timeout": 120,
    }
    if prefix:
        kwargs["url_prefix"] = prefix
    if username and password:
        kwargs["http_auth"] = (username, password)
    if use_ssl:
        if insecure:
            kwargs["verify_certs"] = False
            kwargs["ssl_show_warn"] = False
        else:
            if not ca_path or not Path(ca_path).is_file():
                raise RuntimeError(
                    "HTTPS OpenSearch needs a CA PEM (Certificate Path or "
                    "cm-auto-global_cacerts.pem beside this processor). "
                    "Insecure TLS=true is dev-only."
                )
            kwargs["verify_certs"] = True
            kwargs["ca_certs"] = ca_path
    return OpenSearch(**kwargs)


def ensure_index(client: Any, index_name: str, dimension: int, text_field: str, vector_field: str) -> None:
    exists = client.indices.exists(index=index_name)
    if hasattr(exists, "body"):
        exists = bool(exists.body)
    if exists:
        return
    client.indices.create(
        index=index_name,
        body=css_index_body(dimension, text_field, vector_field),
    )


def bulk_index(client: Any, actions: list[dict[str, Any]]) -> int:
    from opensearchpy import helpers

    success, errors = helpers.bulk(client, actions, raise_on_error=False, stats_only=False)
    if errors:
        sample = errors[0] if isinstance(errors, list) else errors
        raise RuntimeError(f"OpenSearch bulk failed: {json.dumps(sample, default=str)[:1500]}")
    return int(success)


class PutCssVector(FlowFileTransform):
    class Java:
        implements = ["org.apache.nifi.python.processor.FlowFileTransform"]

    class ProcessorDetails:
        version = "1.0.0"
        description = (
            "Embed a PDF (PyMuPDF) or JSONL text with Azure OpenAI and index vectors in "
            "Cloudera Semantic Search (opensearch-py, Lucene cosinesimil). "
            "Deps install into this processor venv only: pymupdf==2.2.0, openai==3.74.1, "
            "opensearch-py==3.2.0, azure-core (AzureKeyCredential)."
        )
        dependencies = [
            "pymupdf==2.2.0",
            "openai==3.74.1",
            "opensearch-py==3.2.0",
            "azure-core==1.41.0",
        ]
        tags = ["triton", "css", "opensearch", "vector", "azure", "embeddings", "pdf"]

    def __init__(self, **kwargs):
        kwargs.pop("jvm", None)
        super().__init__(**kwargs)
        self.embeddings: _AzureEmbeddingService | None = None

    AZURE_OPENAI_API_KEY = PropertyDescriptor(
        name="Azure OpenAI API Key",
        description="Azure key (#{nato.rag.azure.openai.api.key}).",
        required=True,
        sensitive=True,
    )
    AZURE_ENDPOINT = PropertyDescriptor(
        name="Azure OpenAI Endpoint",
        description="Resource base URL, e.g. https://myresource.openai.azure.com/ (not the embeddings path).",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    AZURE_DEPLOYMENT = PropertyDescriptor(
        name="Azure Deployment Name",
        description="Embedding deployment id (#{nato.rag.azure.openai.deployment}), not the model name.",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    AZURE_API_VERSION = PropertyDescriptor(
        name="Azure API Version",
        description="Azure OpenAI API version.",
        default_value="2024-02-01",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    HTTP_HOST = PropertyDescriptor(
        name="HTTP Host",
        description="CSS/OpenSearch URL (#{nato.rag.opensearch.host}). Knox paths are sent as url_prefix.",
        required=True,
        validators=[StandardValidators.URL_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
    )
    USERNAME = PropertyDescriptor(
        name="Username",
        description="Basic auth user for CSS/Knox (#{nato.rag.opensearch.username}). Leave empty for no auth.",
        required=False,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
    )
    PASSWORD = PropertyDescriptor(
        name="Password",
        description="Basic auth password (#{nato.rag.opensearch.password}).",
        required=False,
        sensitive=True,
    )
    CERTIFICATE_PATH = PropertyDescriptor(
        name="Certificate Path",
        description=(
            "CA PEM for HTTPS. Default cm-auto-global_cacerts.pem is resolved beside this file "
            "or from the CM AutoTLS path on the node."
        ),
        default_value=_CA_PEM_BASENAME,
        required=False,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    INDEX_NAME = PropertyDescriptor(
        name="Index Name",
        description="Target CSS index (#{nato.rag.opensearch.index}).",
        default_value="triton_ttyd_nato_rag",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
    )
    VECTOR_FIELD = PropertyDescriptor(
        name="Vector Field Name",
        description="knn_vector field (#{nato.rag.opensearch.vector.field}).",
        default_value="vector_embedding",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
    )
    TEXT_FIELD = PropertyDescriptor(
        name="Text Field Name",
        description="Text field stored next to the vector.",
        default_value="text",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
    )
    DOC_ID_FIELD_NAME = PropertyDescriptor(
        name="Document ID Field Name",
        description="Metadata field used as the OpenSearch document id. Blank generates filename-N.",
        required=False,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
    )
    VECTOR_DIMENSION = PropertyDescriptor(
        name="Vector Dimension",
        description="Expected embedding length (3072 for text-embedding-3-large). 0 skips the check.",
        default_value="3072",
        required=True,
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
    )
    CHUNK_MAX_TOKENS = PropertyDescriptor(
        name="Chunk Max Tokens",
        description="Word-window size when the FlowFile is a PDF or plain text. JSONL is not re-chunked.",
        default_value="600",
        required=True,
        validators=[StandardValidators.POSITIVE_INTEGER_VALIDATOR],
    )
    CHUNK_OVERLAP_RATIO = PropertyDescriptor(
        name="Chunk Overlap Ratio",
        description="Fraction of Chunk Max Tokens repeated at each boundary (0–0.5).",
        default_value="0.12",
        required=True,
    )
    PDF_MAX_PAGES = PropertyDescriptor(
        name="PDF Max Pages",
        description="Maximum PDF pages to read. 0 means all pages.",
        default_value="0",
        required=True,
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
    )
    MAX_CHUNKS = PropertyDescriptor(
        name="Max Chunks",
        description="Cap chunks indexed from one PDF or plain-text FlowFile. 0 means no cap.",
        default_value="200",
        required=True,
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
    )
    CREATE_INDEX = PropertyDescriptor(
        name="Create Index",
        description="Create the index with Lucene HNSW cosinesimil mapping when it does not exist.",
        allowable_values=["true", "false"],
        default_value="true",
        required=True,
    )
    INSECURE_TLS = PropertyDescriptor(
        name="Insecure TLS",
        description="Skip TLS verification for HTTPS OpenSearch. Dev only.",
        allowable_values=["true", "false"],
        default_value="false",
        required=True,
    )

    property_descriptors = [
        AZURE_OPENAI_API_KEY,
        AZURE_ENDPOINT,
        AZURE_DEPLOYMENT,
        AZURE_API_VERSION,
        HTTP_HOST,
        USERNAME,
        PASSWORD,
        CERTIFICATE_PATH,
        INDEX_NAME,
        DOC_ID_FIELD_NAME,
        VECTOR_FIELD,
        TEXT_FIELD,
        VECTOR_DIMENSION,
        CHUNK_MAX_TOKENS,
        CHUNK_OVERLAP_RATIO,
        PDF_MAX_PAGES,
        MAX_CHUNKS,
        CREATE_INDEX,
        INSECURE_TLS,
    ]

    def getPropertyDescriptors(self):
        return self.property_descriptors

    def onScheduled(self, context):
        self.embeddings = create_embedding_service(context)

    def _rows(self, context, flowfile) -> list[dict[str, Any]]:
        data = flowfile.getContentsAsBytes() or b""
        filename = flowfile.getAttribute("filename") or "flowfile"
        mime = flowfile.getAttribute("mime.type") or ""
        source_id = flowfile.getAttribute("rag.source_id") or filename
        max_tokens = int(context.getProperty(self.CHUNK_MAX_TOKENS).getValue() or "600")
        overlap = float(context.getProperty(self.CHUNK_OVERLAP_RATIO).getValue() or "0.12")
        max_pages = int(context.getProperty(self.PDF_MAX_PAGES).getValue() or "0")
        max_chunks = int(context.getProperty(self.MAX_CHUNKS).getValue() or "0")
        id_field = context.getProperty(self.DOC_ID_FIELD_NAME).evaluateAttributeExpressions(flowfile).getValue()
        if is_pdf_payload(data, filename, mime):
            return documents_from_pdf(
                data,
                file_name=filename,
                source_id=source_id,
                max_pages=max_pages,
                max_tokens=max_tokens,
                overlap_ratio=overlap,
                max_chunks=max_chunks,
            )
        if looks_like_jsonl(data):
            return parse_jsonl_documents(data, id_field, filename)
        return documents_from_plain_text(
            data,
            file_name=filename,
            source_id=source_id,
            max_tokens=max_tokens,
            overlap_ratio=overlap,
            max_chunks=max_chunks,
        )

    def transform(self, context, flowfile):
        attrs = dict(flowfile.getAttributes() or {})
        try:
            if self.embeddings is None:
                self.embeddings = create_embedding_service(context)
            rows = self._rows(context, flowfile)
            vectors = self.embeddings.embed_documents([row["text"] for row in rows])
            if len(vectors) != len(rows):
                raise RuntimeError(f"embedded {len(vectors)} texts for {len(rows)} documents")
            http_host = context.getProperty(self.HTTP_HOST).evaluateAttributeExpressions(flowfile).getValue()
            index_name = context.getProperty(self.INDEX_NAME).evaluateAttributeExpressions(flowfile).getValue()
            text_field = context.getProperty(self.TEXT_FIELD).evaluateAttributeExpressions(flowfile).getValue() or "text"
            vector_field = (
                context.getProperty(self.VECTOR_FIELD).evaluateAttributeExpressions(flowfile).getValue()
                or "vector_embedding"
            )
            username = context.getProperty(self.USERNAME).evaluateAttributeExpressions(flowfile).getValue() or ""
            password = context.getProperty(self.PASSWORD).getValue() or ""
            insecure = _as_bool(context.getProperty(self.INSECURE_TLS).getValue())
            ca_path = ""
            if (http_host or "").strip().lower().startswith("https://") and not insecure:
                ca_path = resolve_ca_path(context.getProperty(self.CERTIFICATE_PATH).getValue())
            client = build_opensearch_client(http_host or "", username, password, ca_path, insecure)
            if _as_bool(context.getProperty(self.CREATE_INDEX).getValue()):
                ensure_index(client, index_name, len(vectors[0]), text_field, vector_field)
            actions = [
                {
                    "_op_type": "index",
                    "_index": index_name,
                    "_id": row["id"],
                    "_source": _source_document(
                        row,
                        vector,
                        text_field=text_field,
                        vector_field=vector_field,
                    ),
                }
                for row, vector in zip(rows, vectors)
            ]
            indexed = bulk_index(client, actions)
        except Exception as exc:
            attrs["css.error"] = str(exc)[:2000]
            attrs["css.processor.version"] = self.ProcessorDetails.version
            return FlowFileTransformResult(
                relationship="failure",
                attributes=attrs,
                contents=flowfile.getContentsAsBytes(),
            )
        attrs["css.chunk.count"] = str(indexed)
        attrs["css.index"] = index_name
        attrs["css.processor.version"] = self.ProcessorDetails.version
        return FlowFileTransformResult(
            relationship="success",
            attributes=attrs,
            contents=flowfile.getContentsAsBytes(),
        )
