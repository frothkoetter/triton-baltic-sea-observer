# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""NiFi processor that embeds text and writes it to Cloudera Semantic Search.

The OpenSearch write path follows Apache NiFi PutOpenSearchVector and
OpenSearchVectorUtils at commit 7f29dc5b608b1b4f19866f4a63387d30878742d2:
https://github.com/apache/nifi/blob/7f29dc5b608b1b4f19866f4a63387d30878742d2/nifi-python-extensions/nifi-text-embeddings-module/src/main/python/vectorstores/PutOpenSearchVector.py

This file is self-contained. Cloudera DataFlow loads only PutCssVector.py,
so the embedding and OpenSearch helpers live here instead of local modules.
"""

import hashlib
import json
import urllib.error
import urllib.request
from urllib.parse import quote, urlsplit, urlunsplit

from nifiapi.documentation import use_case
from nifiapi.flowfiletransform import FlowFileTransform, FlowFileTransformResult
from nifiapi.properties import (
    ExpressionLanguageScope,
    PropertyDependency,
    PropertyDescriptor,
    StandardValidators,
)

OPENAI = "openai"
AZURE_OPENAI = "azureopenai"

# Space types. Display value, OpenSearch space_type.
L2 = ("L2 (Euclidean distance)", "l2")
L1 = ("L1 (Manhattan distance)", "l1")
LINF = ("L-infinity (chessboard) distance", "linf")
COSINESIMIL = ("Cosine similarity", "cosinesimil")

# Stay under the embeddings request size limit.
EMBEDDING_BATCH_SIZE = 128


class ProviderEmbeddings:
    """LangChain-compatible embeddings object (embed_documents / embed_query)."""

    def __init__(self, provider, client, model, api_key, embedding_size, endpoint_host):
        self.provider = provider
        self._client = client
        self.model = model
        self._api_key = api_key
        self.embedding_size = embedding_size
        self.endpoint_host = endpoint_host
        self._cached_documents = None
        self._cached_vectors = None

    def __repr__(self):
        return f"ProviderEmbeddings(provider={self.provider!r}, model={self.model!r})"

    def clear_cache(self):
        self._cached_documents = None
        self._cached_vectors = None

    def embed_documents(self, texts):
        documents = list(texts)
        if self._cached_documents == documents and self._cached_vectors is not None:
            return list(self._cached_vectors)
        vectors = []
        try:
            for start in range(0, len(documents), EMBEDDING_BATCH_SIZE):
                chunk = documents[start:start + EMBEDDING_BATCH_SIZE]
                if not chunk:
                    continue
                # dimensions is ignored by Azure api-version 2023-05-15.
                # 2024-02-01 still supports dimensions. The default API version is 2024-12-01-preview.
                response = self._client.embeddings.create(
                    model=self.model,
                    input=chunk,
                    dimensions=self.embedding_size,
                )
                ordered = sorted(response.data, key=lambda item: item.index)
                vectors.extend(item.embedding for item in ordered)
        except Exception as exc:
            detail = _failure_text(exc)
            raise RuntimeError(
                f"embeddings {self.provider} {self.endpoint_host}: {_redact(detail, self._api_key)}"
            ) from None
        self._cached_documents = documents
        self._cached_vectors = vectors
        return vectors

    def embed_query(self, text):
        return self.embed_documents([text])[0]


def create_embedding_service(context):
    """Build the embeddings client selected by Embeddings Provider."""
    provider = context.getProperty(PutCssVector.EMBEDDINGS_PROVIDER).getValue()
    api_key = context.getProperty(PutCssVector.API_KEY).getValue()
    if not api_key:
        raise ValueError("API Key is required")
    embedding_size = _embedding_size(context)

    if provider == OPENAI:
        model = context.getProperty(PutCssVector.MODEL).getValue()
        if not model:
            raise ValueError("Model is required when Embeddings Provider is openai")
        return ProviderEmbeddings(
            OPENAI, _openai_client(api_key), model, api_key, embedding_size, "api.openai.com"
        )

    if provider == AZURE_OPENAI:
        endpoint = context.getProperty(PutCssVector.AZURE_OPENAI_ENDPOINT).getValue()
        deployment = context.getProperty(PutCssVector.DEPLOYMENT).getValue()
        api_version = context.getProperty(PutCssVector.API_VERSION).getValue()
        if not endpoint:
            raise ValueError("Azure OpenAI Endpoint is required when Embeddings Provider is azureopenai")
        if not deployment:
            raise ValueError("Deployment is required when Embeddings Provider is azureopenai")
        if not api_version:
            raise ValueError("API Version is required when Embeddings Provider is azureopenai")
        client = _azure_client(api_key, endpoint, api_version)
        return ProviderEmbeddings(
            AZURE_OPENAI, client, deployment, api_key, embedding_size, _endpoint_host(endpoint)
        )

    raise ValueError(f"Unsupported Embeddings Provider: {provider}")


def _embedding_size(context):
    """knn_vector dimension OpenSearchVectorSearch writes when it creates an index.

    That mapping sets dimension from the embedding length, so the provider is
    asked for this many dimensions.
    """
    raw = context.getProperty(PutCssVector.EMBEDDING_SIZE).getValue()
    if raw is None or raw == "":
        return 768
    size = int(raw)
    if size < 1:
        raise ValueError("Embedding Size must be a positive integer")
    return size


def _openai_client(api_key):
    from openai import OpenAI

    return OpenAI(api_key=api_key)


def _azure_client(api_key, azure_endpoint, api_version):
    from azure.core.credentials import AzureKeyCredential
    from openai import AzureOpenAI

    credential = AzureKeyCredential(api_key)
    return AzureOpenAI(
        azure_endpoint=azure_endpoint.rstrip("/"),
        api_key=credential.key,
        api_version=api_version,
    )


def _bearer_auth(token):
    """OpenSearch urllib3 calls this as http_auth(method, url, body) and sends the returned headers."""

    def auth(method, url, body):
        return {"Authorization": "Bearer " + token}

    return auth


def ensure_bulk_newline(body):
    """Return bulk NDJSON as bytes ending in a newline.

    bytes are a repeatable request entity. A file or generator is one-shot, and Knox
    cannot retry that POST.
    """
    if hasattr(body, "read"):
        body = body.read()
    if isinstance(body, str):
        payload = body.encode("utf-8")
    elif isinstance(body, bytes):
        payload = body
    elif isinstance(body, bytearray):
        payload = bytes(body)
    else:
        payload = json.dumps(body).encode("utf-8")
    if payload.endswith(b"\n"):
        return payload
    return payload + b"\n"


def _send_bulk_ndjson(client):
    """Send bulk as bytes with Content-Length so Knox can retry the POST."""
    original = client.bulk

    def bulk(body, *args, **kwargs):
        payload = ensure_bulk_newline(body)
        headers = dict(kwargs.pop("headers", None) or {})
        headers["content-type"] = "application/x-ndjson"
        headers["content-length"] = str(len(payload))
        transport = getattr(client, "transport", None)
        if transport is not None and hasattr(transport, "perform_request"):
            # opensearch-py bulk() iterates a non-string body. Give it text, with the
            # byte length already set so the HTTP client does not switch to chunked encoding.
            return transport.perform_request(
                "POST",
                "/_bulk",
                params=kwargs.pop("params", None),
                body=payload.decode("utf-8"),
                headers=headers,
            )
        return original(payload, *args, headers=headers, **kwargs)

    client.bulk = bulk


def bulk_action_bytes(index_name, doc_id, text_field, vector_field, text, vector, metadata):
    """One OpenSearch bulk action as NDJSON bytes, including the trailing newline."""
    meta = {"index": {"_index": index_name, "_id": str(doc_id)}}
    source = {text_field: text, vector_field: vector, "metadata": metadata}
    payload = (
        json.dumps(meta, ensure_ascii=False, separators=(",", ":"))
        + "\n"
        + json.dumps(source, ensure_ascii=False, separators=(",", ":"))
        + "\n"
    ).encode("utf-8")
    return payload


def _service_url(http_host, suffix):
    base = (http_host or "").strip()
    if not base.endswith("/"):
        base += "/"
    return base + suffix.lstrip("/")


def knn_index_body(dimension, vector_field, engine, space_type, ef_search, ef_construction, m):
    return {
        "settings": {"index": {"knn": True, "knn.algo_param.ef_search": ef_search}},
        "mappings": {
            "properties": {
                vector_field: {
                    "type": "knn_vector",
                    "dimension": dimension,
                    "method": {
                        "name": "hnsw",
                        "space_type": space_type,
                        "engine": engine,
                        "parameters": {"ef_construction": ef_construction, "m": m},
                    },
                }
            }
        },
    }


def knox_http(url, token, payload, method, opener=None, timeout=120):
    """POST or GET through Knox with a repeatable body.

    urllib sends Content-Length and Connection: close. Knox can then retry the
    backend call. A chunked keep-alive body becomes a one-shot stream, and Knox
    answers 500 NonRepeatableRequestException.
    """
    headers = {
        "Authorization": "Bearer " + token,
        "Connection": "close",
    }
    data = None
    if payload is not None:
        data = payload
        headers["Content-Type"] = "application/x-ndjson" if method == "POST" else "application/json"
        headers["Content-Length"] = str(len(data))
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    open_url = opener or urllib.request.urlopen
    try:
        with open_url(request, timeout=timeout) as response:
            status = getattr(response, "status", None) or response.getcode()
            return status, response.read()
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", "replace")
        title = ""
        start = body.find("<title>")
        end = body.find("</title>")
        if start >= 0 and end > start:
            title = body[start + len("<title>"):end].strip()
        detail = title or body[:300]
        raise RuntimeError(f"http {exc.code} {urlsplit(url).path}: {detail}") from None


def write_knox_bulk(
    http_host,
    token,
    index_name,
    text_field,
    vector_field,
    texts,
    vectors,
    metadatas,
    ids,
    mapping,
    opener=None,
):
    """Write one document per POST, the same shape as the working Knox ingest script."""
    if not (len(texts) == len(vectors) == len(metadatas) == len(ids)):
        raise RuntimeError("embedding count does not match the documents")
    index_url = _service_url(http_host, quote(index_name, safe=""))
    try:
        knox_http(index_url, token, None, "GET", opener=opener)
    except RuntimeError as exc:
        if not str(exc).startswith("http 404 "):
            raise
        knox_http(
            index_url,
            token,
            json.dumps(mapping).encode("utf-8"),
            "PUT",
            opener=opener,
        )
    bulk_url = _service_url(http_host, "_bulk")
    for text, vector, metadata, doc_id in zip(texts, vectors, metadatas, ids):
        payload = bulk_action_bytes(
            index_name, doc_id, text_field, vector_field, text, vector, metadata
        )
        status, raw = knox_http(bulk_url, token, payload, "POST", opener=opener)
        parsed = json.loads(raw.decode("utf-8"))
        if status != 200 or parsed.get("errors"):
            raise RuntimeError(f"bulk index {index_name}: {json.dumps(parsed)[:400]}")


def create_authentication_params(context):
    """Build the OpenSearch client auth kwargs used by PutOpenSearchVector."""
    params = {"verify_certs": "true"}
    knox_token = context.getProperty(PutCssVector.KNOX_TOKEN).getValue()
    if isinstance(knox_token, str):
        knox_token = knox_token.strip()
    if knox_token:
        params["http_auth"] = _bearer_auth(knox_token)
        return params

    username = context.getProperty(PutCssVector.USERNAME).getValue()
    password = context.getProperty(PutCssVector.PASSWORD).getValue()

    if username is not None and password is not None:
        params["http_auth"] = (username, password)

    return params


_TEXT_KEYS = ("text", "tweet", "page_content", "partition_value", "chunk", "content")


def _coerce_text(doc):
    """Text from PutOpenSearchVector JSONL or ChunkData / LangChain records."""
    text = doc.get("text")
    if isinstance(text, str):
        return text
    for key in _TEXT_KEYS[1:]:
        value = doc.get(key)
        if isinstance(value, str) and value.strip():
            return value
    return None


def _coerce_metadata(doc):
    """Use metadata when present. Otherwise keep sibling ids and labels."""
    raw = doc.get("metadata")
    metadata = dict(raw) if isinstance(raw, dict) else {}
    for key, value in doc.items():
        if key in _TEXT_KEYS or key == "metadata" or key in metadata or value is None:
            continue
        if isinstance(value, (str, int, float, bool)):
            metadata[key] = value
        elif isinstance(value, list) and all(isinstance(item, str) for item in value):
            metadata[key] = value
    return metadata


def _fallback_doc_id(file_name, line_no, doc):
    """Id for one source record when Document ID Field Name is empty.

    Filename plus line number is stable across a looping FlowFile, so a
    100-message simulator overwrites the same OpenSearch ids forever.
    A hash of the record keeps a retry of the same bytes idempotent and
    gives a new id when the generator emits a new message.
    """
    canonical = json.dumps(doc, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str)
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
    stem = file_name or "flowfile"
    return f"{stem}-{line_no}-{digest}"


def _append_document(texts, metadatas, ids, doc, line_no, id_field_name, file_name):
    if not isinstance(doc, dict):
        raise ValueError(f"parse line {line_no}: must be a JSON object")
    text = _coerce_text(doc)
    if text is None:
        keys = ", ".join(sorted(str(key) for key in doc)) or "none"
        raise ValueError(f"parse line {line_no}: missing a string 'text' field (keys: {keys})")
    metadata = _coerce_metadata(doc)
    texts.append(text)
    filtered_metadata = {key: value for key, value in metadata.items() if value is not None}
    metadatas.append(filtered_metadata)
    doc_id = None
    if id_field_name:
        doc_id = metadata.get(id_field_name)
        if doc_id is None:
            doc_id = doc.get(id_field_name)
    if doc_id is None:
        doc_id = _fallback_doc_id(file_name, line_no, doc)
    ids.append(str(doc_id))


def parse_documents(json_lines, id_field_name, file_name):
    """Parse JSONL for PutOpenSearchVector, or one ChunkData JSON array.

    Each record needs text. ``tweet`` (SOCMINT), ``page_content``,
    ``partition_value``, ``chunk``, and ``content`` are accepted when ``text``
    is absent. A missing ``metadata`` object is filled from the other fields.
    Blank lines are ignored. Null metadata values are dropped.
    """
    texts = []
    metadatas = []
    ids = []
    payload = json_lines.strip()
    if payload.startswith("["):
        try:
            docs = json.loads(payload)
        except Exception:
            docs = None
        if isinstance(docs, list):
            for index, doc in enumerate(docs, start=1):
                _append_document(texts, metadatas, ids, doc, index, id_field_name, file_name)
            return {"texts": texts, "metadatas": metadatas, "ids": ids}

    for i, line in enumerate(json_lines.split("\n"), start=1):
        if not line.strip():
            continue
        try:
            doc = json.loads(line)
        except Exception as exc:
            raise ValueError(f"parse line {i}: could not parse JSON") from exc
        if isinstance(doc, list):
            for offset, item in enumerate(doc):
                _append_document(texts, metadatas, ids, item, i, id_field_name, file_name + "-" + str(offset))
            continue
        _append_document(texts, metadatas, ids, doc, i, id_field_name, file_name)

    return {"texts": texts, "metadatas": metadatas, "ids": ids}


@use_case(
    description="Create embeddings for JSONL text and store them in Cloudera Semantic Search (OpenSearch).",
    notes="Each line is a JSON object with a string 'text' field and a 'metadata' object. "
          "Set HTTP Host to the CSS OpenSearch URL. Choose Embeddings Provider openai or azureopenai.",
    keywords=["css", "cloudera", "semantic search", "opensearch", "embedding", "vector", "azure", "openai"],
    configuration="""
                Set 'Embeddings Provider' to 'azureopenai' or 'openai'.
                Set 'API Key' to the key for that provider. The property is sensitive.
                For azureopenai, set 'Azure OpenAI Endpoint' (for example https://cemea-demo.openai.azure.com/),
                'Deployment', and 'API Version'.
                For openai, set 'Model'.
                Set 'HTTP Host' to the Cloudera Semantic Search OpenSearch URL.
                For Knox, set 'HTTP Host' to the cdp-proxy-token URL and set 'Knox Token'.
                Username and Password are for basic auth and are not sent when Knox Token is set.
                """,
)
class PutCssVector(FlowFileTransform):
    class Java:
        implements = ["org.apache.nifi.python.processor.FlowFileTransform"]

    class ProcessorDetails:
        version = "1.2.11"
        description = (
            "Creates embeddings with OpenAI or Azure OpenAI and publishes the JSONL "
            "documents to OpenSearch. Use the HTTP Host of Cloudera Semantic Search. "
            "Each line needs a string 'text' field and a 'metadata' object. "
            "Source: https://github.com/frothkoetter/nifi-css-embeddings (1.2.6) "
            "with ProcessorDetails.dependencies so a flat python/extensions sync installs them."
        )
        # Same pins as PutCssVector/requirements.txt in nifi-css-embeddings.
        # azure-core provides azure.core.credentials.AzureKeyCredential.
        dependencies = [
            "openai==1.58.1",
            "azure-core==1.32.0",
            "langchain==0.1.11",
            "opensearch-py==2.4.2",
        ]
        tags = [
            "css",
            "cloudera",
            "semantic search",
            "opensearch",
            "vector",
            "vectordb",
            "embeddings",
            "azure",
            "openai",
            "text",
        ]

    # Engine types. Display value, OpenSearch engine name.
    NMSLIB = ("nmslib (Non-Metric Space Library)", "nmslib")
    FAISS = ("faiss (Facebook AI Similarity Search)", "faiss")
    LUCENE = ("lucene", "lucene")

    ENGINE_VALUES = dict([NMSLIB, FAISS, LUCENE])

    INNERPRODUCT = ("Inner product", "innerproduct")

    NMSLIB_SPACE_TYPE_VALUES = dict([L2, L1, LINF, COSINESIMIL, INNERPRODUCT])
    FAISS_SPACE_TYPE_VALUES = dict([L2, INNERPRODUCT])
    LUCENE_SPACE_TYPE_VALUES = dict([L2, COSINESIMIL])

    DEFAULT_INDEX_MAPPING = "Default index mapping"
    CUSTOM_INDEX_MAPPING = "Custom index mapping"

    EMBEDDINGS_PROVIDER = PropertyDescriptor(
        name="Embeddings Provider",
        description="Which service creates embeddings. 'openai' uses the public OpenAI API. 'azureopenai' uses Azure OpenAI.",
        allowable_values=["openai", "azureopenai"],
        default_value="azureopenai",
        required=True,
    )
    API_KEY = PropertyDescriptor(
        name="API Key",
        description="API key for the selected embeddings provider. Sensitive. It is never hardcoded or written to logs by this processor.",
        required=True,
        sensitive=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    MODEL = PropertyDescriptor(
        name="Model",
        description="OpenAI embeddings model. Used when Embeddings Provider is openai.",
        default_value="text-embedding-3-large",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        dependencies=[PropertyDependency(EMBEDDINGS_PROVIDER, "openai")],
    )
    AZURE_OPENAI_ENDPOINT = PropertyDescriptor(
        name="Azure OpenAI Endpoint",
        description="Azure OpenAI resource endpoint, for example https://cemea-demo.openai.azure.com/",
        required=True,
        validators=[StandardValidators.URL_VALIDATOR],
        dependencies=[PropertyDependency(EMBEDDINGS_PROVIDER, "azureopenai")],
    )
    DEPLOYMENT = PropertyDescriptor(
        name="Deployment",
        description="Azure OpenAI embeddings deployment name. Sent as the embeddings model when Embeddings Provider is azureopenai.",
        default_value="cemea-hol-text-embedding-3-large",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        dependencies=[PropertyDependency(EMBEDDINGS_PROVIDER, "azureopenai")],
    )
    API_VERSION = PropertyDescriptor(
        name="API Version",
        description="Azure OpenAI api_version query parameter. Embedding Size is sent as dimensions. API version 2023-05-15 ignores dimensions. 2024-02-01 still supports dimensions. The default is 2024-12-01-preview.",
        default_value="2024-12-01-preview",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        dependencies=[PropertyDependency(EMBEDDINGS_PROVIDER, "azureopenai")],
    )
    HTTP_HOST = PropertyDescriptor(
        name="HTTP Host",
        description="URL where OpenSearch is hosted. Point this at Cloudera Semantic Search. The path is kept. For Knox token auth set this to https://triton-css-gateway.se-sandb.a465-9q4k.cloudera.site/triton-css/cdp-proxy-token/opensearch/ and set Knox Token.",
        default_value="http://localhost:9200",
        required=True,
        validators=[StandardValidators.URL_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
    )
    USERNAME = PropertyDescriptor(
        name="Username",
        description="The username to use for authenticating to OpenSearch server",
        required=False,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    PASSWORD = PropertyDescriptor(
        name="Password",
        description="The password to use for authenticating to OpenSearch server",
        required=False,
        sensitive=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    KNOX_TOKEN = PropertyDescriptor(
        name="Knox Token",
        description="Sensitive Knox JWT. When set, OpenSearch requests use Authorization Bearer and Username and Password are not sent. Use the HTTP Host cdp-proxy-token URL https://triton-css-gateway.se-sandb.a465-9q4k.cloudera.site/triton-css/cdp-proxy-token/opensearch/ .",
        required=False,
        sensitive=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
    )
    INDEX_NAME = PropertyDescriptor(
        name="Index Name",
        description="The name of the OpenSearch index.",
        sensitive=False,
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
    )
    DOC_ID_FIELD_NAME = PropertyDescriptor(
        name="Document ID Field Name",
        description="Name of a metadata field that is unique per document, such as a post id. "
                    "Leave empty for the simulator: the id is filename, line number, and a hash of the record. "
                    "scenario_id is shared by many posts and will overwrite them.",
        required=False,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
    )
    VECTOR_FIELD = PropertyDescriptor(
        name="Vector Field Name",
        description="The name of field in the document where the embeddings are stored. This field need to be a 'knn_vector' typed field.",
        default_value="vector_field",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
    )
    EMBEDDING_SIZE = PropertyDescriptor(
        name="Embedding Size",
        description="Dimension of the knn_vector field when OpenSearchVectorSearch creates an index. "
                    "The embeddings request uses this size, and the index mapping sets knn_vector.dimension to that length.",
        default_value="768",
        required=True,
        validators=[StandardValidators.POSITIVE_INTEGER_VALIDATOR],
    )
    TEXT_FIELD = PropertyDescriptor(
        name="Text Field Name",
        description="The name of field in the document where the text is stored.",
        default_value="text",
        required=True,
        validators=[StandardValidators.NON_EMPTY_VALIDATOR],
        expression_language_scope=ExpressionLanguageScope.FLOWFILE_ATTRIBUTES,
    )
    NEW_INDEX_STRATEGY = PropertyDescriptor(
        name="New Index Strategy",
        description="Specifies the Mapping strategy to use for new index creation. The default template values are the following: "
                    "{engine: nmslib, space_type: l2, ef_search: 512, ef_construction: 512, m: 16}. "
                    "Cloudera Semantic Search often requires the lucene engine; choose Custom index mapping and Engine lucene when creating an index.",
        allowable_values=["Default index mapping", "Custom index mapping"],
        default_value="Default index mapping",
        required=False,
    )
    ENGINE = PropertyDescriptor(
        name="Engine",
        description="The approximate k-NN library to use for indexing and search.",
        allowable_values=[
            "nmslib (Non-Metric Space Library)",
            "faiss (Facebook AI Similarity Search)",
            "lucene",
        ],
        default_value="nmslib (Non-Metric Space Library)",
        required=False,
        dependencies=[PropertyDependency(NEW_INDEX_STRATEGY, "Custom index mapping")],
    )
    NMSLIB_SPACE_TYPE = PropertyDescriptor(
        name="NMSLIB Space Type",
        description="The vector space used to calculate the distance between vectors.",
        allowable_values=[
            "L2 (Euclidean distance)",
            "L1 (Manhattan distance)",
            "L-infinity (chessboard) distance",
            "Cosine similarity",
            "Inner product",
        ],
        default_value="L2 (Euclidean distance)",
        required=False,
        dependencies=[
            PropertyDependency(NEW_INDEX_STRATEGY, "Custom index mapping"),
            PropertyDependency(ENGINE, "nmslib (Non-Metric Space Library)"),
        ],
    )
    FAISS_SPACE_TYPE = PropertyDescriptor(
        name="FAISS Space Type",
        description="The vector space used to calculate the distance between vectors.",
        allowable_values=[
            "L2 (Euclidean distance)",
            "Inner product",
        ],
        default_value="L2 (Euclidean distance)",
        required=False,
        dependencies=[
            PropertyDependency(NEW_INDEX_STRATEGY, "Custom index mapping"),
            PropertyDependency(ENGINE, "faiss (Facebook AI Similarity Search)"),
        ],
    )
    LUCENE_SPACE_TYPE = PropertyDescriptor(
        name="Lucene Space Type",
        description="The vector space used to calculate the distance between vectors.",
        allowable_values=[
            "L2 (Euclidean distance)",
            "Cosine similarity",
        ],
        default_value="L2 (Euclidean distance)",
        required=False,
        dependencies=[
            PropertyDependency(NEW_INDEX_STRATEGY, "Custom index mapping"),
            PropertyDependency(ENGINE, "lucene"),
        ],
    )
    EF_SEARCH = PropertyDescriptor(
        name="EF Search",
        description="The size of the dynamic list used during k-NN searches. Higher values lead to more accurate but slower searches.",
        default_value="512",
        required=False,
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
        dependencies=[PropertyDependency(NEW_INDEX_STRATEGY, "Custom index mapping")],
    )
    EF_CONSTRUCTION = PropertyDescriptor(
        name="EF Construction",
        description="The size of the dynamic list used during k-NN graph creation. Higher values lead to a more accurate graph but slower indexing speed.",
        default_value="512",
        required=False,
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
        dependencies=[PropertyDependency(NEW_INDEX_STRATEGY, "Custom index mapping")],
    )
    M = PropertyDescriptor(
        name="M",
        description="The number of bidirectional links that the plugin creates for each new element. Increasing and "
                    "decreasing this value can have a large impact on memory consumption. Keep this value between 2 and 100.",
        default_value="16",
        required=False,
        validators=[StandardValidators.POSITIVE_INTEGER_VALIDATOR],
        dependencies=[PropertyDependency(NEW_INDEX_STRATEGY, "Custom index mapping")],
    )

    properties = [
        EMBEDDINGS_PROVIDER,
        API_KEY,
        MODEL,
        AZURE_OPENAI_ENDPOINT,
        DEPLOYMENT,
        API_VERSION,
        HTTP_HOST,
        USERNAME,
        PASSWORD,
        KNOX_TOKEN,
        INDEX_NAME,
        DOC_ID_FIELD_NAME,
        VECTOR_FIELD,
        EMBEDDING_SIZE,
        TEXT_FIELD,
        NEW_INDEX_STRATEGY,
        ENGINE,
        NMSLIB_SPACE_TYPE,
        FAISS_SPACE_TYPE,
        LUCENE_SPACE_TYPE,
        EF_SEARCH,
        EF_CONSTRUCTION,
        M,
    ]

    embeddings = None

    def __init__(self, **kwargs):
        pass

    def getPropertyDescriptors(self):
        return self.properties

    def onScheduled(self, context):
        self.embeddings = create_embedding_service(context)

    def transform(self, context, flowfile):
        secrets = (
            context.getProperty(self.API_KEY).getValue(),
            context.getProperty(self.PASSWORD).getValue(),
            context.getProperty(self.KNOX_TOKEN).getValue(),
        )
        try:
            return self._transform(context, flowfile)
        except Exception as exc:
            raise RuntimeError(_redact(str(exc), secrets)) from None

    def _transform(self, context, flowfile):
        secrets = (
            context.getProperty(self.API_KEY).getValue(),
            context.getProperty(self.PASSWORD).getValue(),
            context.getProperty(self.KNOX_TOKEN).getValue(),
        )
        if self.embeddings is None:
            raise RuntimeError("Processor is not scheduled")

        file_name = flowfile.getAttribute("filename")
        http_host = context.getProperty(self.HTTP_HOST).evaluateAttributeExpressions(flowfile).getValue()
        index_name = context.getProperty(self.INDEX_NAME).evaluateAttributeExpressions(flowfile).getValue()
        id_field_name = context.getProperty(self.DOC_ID_FIELD_NAME).evaluateAttributeExpressions(flowfile).getValue()
        vector_field = context.getProperty(self.VECTOR_FIELD).evaluateAttributeExpressions(flowfile).getValue()
        text_field = context.getProperty(self.TEXT_FIELD).evaluateAttributeExpressions(flowfile).getValue()
        new_index_strategy = context.getProperty(self.NEW_INDEX_STRATEGY).evaluateAttributeExpressions().getValue()

        params = {"vector_field": vector_field, "text_field": text_field}
        params.update(create_authentication_params(context))

        if new_index_strategy == self.CUSTOM_INDEX_MAPPING:
            engine = context.getProperty(self.ENGINE).evaluateAttributeExpressions().getValue()
            params["engine"] = self.ENGINE_VALUES.get(engine)

            if engine == self.NMSLIB[0]:
                space_type = context.getProperty(self.NMSLIB_SPACE_TYPE).evaluateAttributeExpressions().getValue()
                params["space_type"] = self.NMSLIB_SPACE_TYPE_VALUES.get(space_type)
            if engine == self.FAISS[0]:
                space_type = context.getProperty(self.FAISS_SPACE_TYPE).evaluateAttributeExpressions().getValue()
                params["space_type"] = self.FAISS_SPACE_TYPE_VALUES.get(space_type)
            if engine == self.LUCENE[0]:
                space_type = context.getProperty(self.LUCENE_SPACE_TYPE).evaluateAttributeExpressions().getValue()
                params["space_type"] = self.LUCENE_SPACE_TYPE_VALUES.get(space_type)

            params["ef_search"] = context.getProperty(self.EF_SEARCH).evaluateAttributeExpressions().asInteger()
            params["ef_construction"] = context.getProperty(self.EF_CONSTRUCTION).evaluateAttributeExpressions().asInteger()
            m = context.getProperty(self.M).evaluateAttributeExpressions().asInteger()
            if m < 2 or m > 100:
                raise ValueError("M must be an integer from 2 to 100")
            params["m"] = m

        json_lines = flowfile.getContentsAsBytes().decode()
        try:
            parsed_documents = parse_documents(json_lines, id_field_name, file_name)
        except ValueError as exc:
            raise RuntimeError(_redact(str(exc), secrets)) from None
        if not parsed_documents["texts"]:
            return FlowFileTransformResult(relationship="success")

        try:
            vectors = self.embeddings.embed_documents(parsed_documents["texts"])
        except Exception as exc:
            raise RuntimeError(_redact(str(exc), secrets)) from None

        knox_token = context.getProperty(self.KNOX_TOKEN).getValue()
        if isinstance(knox_token, str):
            knox_token = knox_token.strip()
        if knox_token:
            try:
                write_knox_bulk(
                    http_host,
                    knox_token,
                    index_name,
                    text_field,
                    vector_field,
                    parsed_documents["texts"],
                    vectors,
                    parsed_documents["metadatas"],
                    parsed_documents["ids"],
                    knn_index_body(
                        len(vectors[0]) if vectors else _embedding_size(context),
                        vector_field,
                        params.get("engine") or "nmslib",
                        params.get("space_type") or "l2",
                        params.get("ef_search") or 512,
                        params.get("ef_construction") or 512,
                        params.get("m") or 16,
                    ),
                )
            except Exception as exc:
                detail = _redact(_failure_text(exc), secrets)
                raise RuntimeError(
                    f"opensearch {_public_url(http_host)} index {index_name}: {detail}"
                ) from None
            finally:
                self.embeddings.clear_cache()
            return FlowFileTransformResult(relationship="success")

        from langchain.vectorstores import OpenSearchVectorSearch

        try:
            vectorstore = OpenSearchVectorSearch(
                opensearch_url=http_host,
                index_name=index_name,
                embedding_function=self.embeddings,
                **params,
            )
            bulk_client = getattr(vectorstore, "client", None)
            if bulk_client is not None and hasattr(bulk_client, "bulk"):
                _send_bulk_ndjson(bulk_client)
            vectorstore.add_texts(
                texts=parsed_documents["texts"],
                metadatas=parsed_documents["metadatas"],
                ids=parsed_documents["ids"],
                bulk_size=len(parsed_documents["texts"]),
                **params,
            )
        except Exception as exc:
            message = str(exc)
            if message.startswith("embeddings "):
                raise RuntimeError(_redact(message, secrets)) from None
            detail = _redact(_failure_text(exc), secrets)
            raise RuntimeError(
                f"opensearch {_public_url(http_host)} index {index_name}: {detail}"
            ) from None
        finally:
            self.embeddings.clear_cache()
        return FlowFileTransformResult(relationship="success")


def _redact(message, secrets):
    if isinstance(secrets, str):
        secrets = (secrets,)
    for secret in secrets or ():
        if secret:
            message = message.replace(secret, "***")
    return message


def _failure_text(exc):
    detail = str(exc).strip()
    if detail:
        return f"{type(exc).__name__}: {detail}"
    return type(exc).__name__


def _endpoint_host(endpoint):
    parts = urlsplit(endpoint or "")
    return parts.hostname or endpoint


def _public_url(url):
    """HTTP Host without userinfo or query, so credentials are not copied into the bulletin."""
    if not url:
        return ""
    parts = urlsplit(url)
    if not parts.hostname:
        return url
    host = parts.hostname
    if parts.port:
        host = f"{host}:{parts.port}"
    return urlunsplit((parts.scheme, host, parts.path, "", ""))
