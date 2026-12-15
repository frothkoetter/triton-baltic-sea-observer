"""
NiFi Python: Azure OpenAI or OpenAI embeddings + OpenSearch _bulk index.

Drop-in after ChunkDocument / NatoRagChunkExtract (opensearch_jsonl NDJSON).
Replaces stock PutOpenSearchVector when using Azure API keys.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

_EXTENSIONS_DIR = Path(__file__).resolve().parent
if _EXTENSIONS_DIR.as_posix() not in sys.path:
    sys.path.insert(0, _EXTENSIONS_DIR.as_posix())

from nifiapi.flowfiletransform import FlowFileTransform, FlowFileTransformResult
from nifiapi.properties import PropertyDescriptor, StandardValidators

from triton_embed_opensearch import ingest_flowfile_cloud


class EmbedPutOpenSearchVector(FlowFileTransform):
    class Java:
        implements = ["org.apache.nifi.python.processor.FlowFileTransform"]

    class ProcessorDetails:
        version = "1.1.0"
        description = (
            "Cloud embeddings only (Azure OpenAI or public OpenAI) + OpenSearch bulk. "
            "For on-cluster open-source embeddings use LocalEmbedPutOpenSearchVector."
        )
        dependencies = ["openai"]
        tags = ["triton", "rag", "opensearch", "azure", "embeddings"]

    EMBEDDING_API_TYPE = PropertyDescriptor(
        name="Embedding API Type",
        description="openai = api.openai.com; azure = Azure OpenAI deployment.",
        allowable_values=["openai", "azure"],
        default_value="azure",
        required=True,
    )
    AZURE_OPENAI_API_KEY = PropertyDescriptor(
        name="Azure OpenAI API Key",
        description="Azure key (#{nato.rag.azure.openai.api.key}). Used when API Type = azure.",
        required=False,
        sensitive=True,
    )
    OPENAI_API_KEY = PropertyDescriptor(
        name="OpenAI API Key",
        description="Public api.openai.com key (#{nato.rag.openai.api.key}). Used when API Type = openai.",
        required=False,
        sensitive=True,
    )
    OPENAI_MODEL = PropertyDescriptor(
        name="OpenAI Model",
        description="Public OpenAI embedding model (openai type only).",
        default_value="text-embedding-3-large",
        required=True,
    )
    AZURE_ENDPOINT = PropertyDescriptor(
        name="Azure OpenAI Endpoint",
        description="e.g. https://cemea-demo.openai.azure.com/",
        required=False,
    )
    AZURE_DEPLOYMENT = PropertyDescriptor(
        name="Azure Deployment Name",
        description="Embedding deployment name (azure type).",
        required=False,
    )
    AZURE_API_VERSION = PropertyDescriptor(
        name="Azure API Version",
        description="Azure OpenAI API version.",
        default_value="2024-02-01",
        required=False,
    )
    VECTOR_DIMENSION = PropertyDescriptor(
        name="Vector Dimension",
        description="Validate embedding size (3072 for text-embedding-3-large). 0 = skip.",
        default_value="3072",
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
        required=True,
    )
    HTTP_HOST = PropertyDescriptor(
        name="HTTP Host",
        description="OpenSearch base URL, e.g. https://triton-css-master0...:9200",
        required=True,
    )
    INDEX_NAME = PropertyDescriptor(
        name="Index Name",
        description="Target index (must exist with matching knn_vector dimension).",
        default_value="triton_ttyd_nato_rag",
        required=True,
    )
    TEXT_FIELD = PropertyDescriptor(
        name="Text Field Name",
        default_value="text",
        required=True,
    )
    VECTOR_FIELD = PropertyDescriptor(
        name="Vector Field Name",
        default_value="vector_embedding",
        required=True,
    )
    USERNAME = PropertyDescriptor(
        name="Username",
        description="OpenSearch basic auth (Knox cdp-proxy-api or internal user).",
        required=False,
    )
    PASSWORD = PropertyDescriptor(
        name="Password",
        description="OpenSearch password.",
        required=False,
        sensitive=True,
    )
    INSECURE_TLS = PropertyDescriptor(
        name="Insecure TLS",
        description="Skip TLS verify (dev only).",
        allowable_values=["true", "false"],
        default_value="false",
        required=True,
    )
    RANGER_ROLE = PropertyDescriptor(
        name="Ranger Role",
        description="Optional comma-separated ranger_role values for DLS.",
        required=False,
    )
    MAX_CHUNKS = PropertyDescriptor(
        name="Max Chunks Per FlowFile",
        description="0 = no limit; use 1 for per-chunk flowfiles from ChunkDocument.",
        default_value="0",
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
        required=True,
    )

    property_descriptors = [
        EMBEDDING_API_TYPE,
        AZURE_OPENAI_API_KEY,
        OPENAI_API_KEY,
        OPENAI_MODEL,
        AZURE_ENDPOINT,
        AZURE_DEPLOYMENT,
        AZURE_API_VERSION,
        VECTOR_DIMENSION,
        HTTP_HOST,
        INDEX_NAME,
        TEXT_FIELD,
        VECTOR_FIELD,
        USERNAME,
        PASSWORD,
        INSECURE_TLS,
        RANGER_ROLE,
        MAX_CHUNKS,
    ]

    def __init__(self, **kwargs):
        kwargs.pop("jvm", None)
        super().__init__(**kwargs)

    def transform(self, context, flowfile):
        api_type = context.getProperty(self.EMBEDDING_API_TYPE).getValue()
        azure_key = context.getProperty(self.AZURE_OPENAI_API_KEY).getValue() or ""
        openai_key = context.getProperty(self.OPENAI_API_KEY).getValue() or ""
        model = context.getProperty(self.OPENAI_MODEL).getValue()
        azure_ep = context.getProperty(self.AZURE_ENDPOINT).getValue() or ""
        azure_dep = context.getProperty(self.AZURE_DEPLOYMENT).getValue() or ""
        azure_ver = context.getProperty(self.AZURE_API_VERSION).getValue() or "2024-02-01"
        dim = int(context.getProperty(self.VECTOR_DIMENSION).getValue() or "0")
        host = context.getProperty(self.HTTP_HOST).getValue()
        index = context.getProperty(self.INDEX_NAME).getValue()
        text_f = context.getProperty(self.TEXT_FIELD).getValue()
        vec_f = context.getProperty(self.VECTOR_FIELD).getValue()
        user = context.getProperty(self.USERNAME).getValue() or ""
        password = context.getProperty(self.PASSWORD).getValue() or ""
        insecure = (
            context.getProperty(self.INSECURE_TLS).getValue() or "false"
        ).lower() == "true"
        ranger_raw = (context.getProperty(self.RANGER_ROLE).getValue() or "").strip()
        ranger = (
            [r.strip() for r in ranger_raw.split(",") if r.strip()] if ranger_raw else None
        )
        max_chunks = int(context.getProperty(self.MAX_CHUNKS).getValue() or "0")

        if api_type == "azure" and not azure_ep:
            return FlowFileTransformResult(
                relationship="failure",
                attributes={"rag.error": "Azure OpenAI Endpoint required for azure type"},
            )
        if api_type == "azure" and not azure_key:
            return FlowFileTransformResult(
                relationship="failure",
                attributes={"rag.error": "Azure OpenAI API Key required for azure type"},
            )
        if api_type == "openai" and not openai_key:
            return FlowFileTransformResult(
                relationship="failure",
                attributes={"rag.error": "OpenAI API Key required for openai type"},
            )

        try:
            result = ingest_flowfile_cloud(
                flowfile.getContentsAsBytes(),
                index=index,
                text_field=text_f,
                vector_field=vec_f,
                api_type=api_type,
                azure_api_key=azure_key,
                openai_api_key=openai_key,
                model=model,
                azure_endpoint=azure_ep,
                azure_deployment=azure_dep,
                azure_api_version=azure_ver,
                expected_dim=dim,
                host=host,
                username=user,
                password=password,
                insecure_tls=insecure,
                ranger_role=ranger,
                max_chunks_per_flowfile=max_chunks,
            )
        except Exception as exc:
            return FlowFileTransformResult(
                relationship="failure",
                attributes={
                    "rag.error": str(exc)[:2000],
                    **dict(flowfile.getAttributes()),
                },
            )

        if result.get("errors") or int(result.get("http_status", 500)) >= 400:
            err = json.dumps(result.get("opensearch", {}), ensure_ascii=False)[:2000]
            return FlowFileTransformResult(
                relationship="failure",
                attributes={
                    "rag.error": err,
                    "rag.chunk.count": str(result.get("chunk_count", 0)),
                },
            )

        attrs = dict(flowfile.getAttributes())
        attrs["rag.chunk.count"] = str(result["chunk_count"])
        attrs["rag.opensearch.status"] = str(result["http_status"])
        return FlowFileTransformResult(
            relationship="success",
            attributes=attrs,
            contents=json.dumps(
                {"indexed": result["chunk_count"], "index": index},
                ensure_ascii=False,
            ).encode("utf-8"),
        )