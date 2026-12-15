"""
NiFi Python: local HuggingFace / sentence-transformers embeddings + OpenSearch bulk.

No external embedding API — runs open-source models in the NiFi Python extension venv.
Use index mapping with dimension 768 (e.g. triton_ttyd_nato_rag_index.json / MiniLM).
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

from triton_embed_opensearch import ingest_flowfile_local


class LocalEmbedPutOpenSearchVector(FlowFileTransform):
    class Java:
        implements = ["org.apache.nifi.python.processor.FlowFileTransform"]

    class ProcessorDetails:
        version = "1.0.0"
        description = (
            "On-cluster HuggingFace sentence-transformers embeddings (no external API) "
            "+ bulk-index into OpenSearch / Cloudera Semantic Search."
        )
        dependencies = ["sentence-transformers"]
        tags = ["triton", "rag", "opensearch", "huggingface", "local", "embeddings"]

    HF_MODEL = PropertyDescriptor(
        name="HuggingFace Model Name",
        description="e.g. sentence-transformers/all-MiniLM-L6-v2 (#{nato.rag.embedding.model}).",
        default_value="sentence-transformers/all-MiniLM-L6-v2",
        required=True,
    )
    HF_API_TOKEN = PropertyDescriptor(
        name="HuggingFace API Token",
        description="Optional; required for private/gated models (#{nato.rag.embedding.huggingface.api.key}).",
        required=False,
        sensitive=True,
    )
    VECTOR_DIMENSION = PropertyDescriptor(
        name="Vector Dimension",
        description="768 for all-MiniLM-L6-v2; must match index knn_vector.dimension.",
        default_value="768",
        validators=[StandardValidators.POSITIVE_INTEGER_VALIDATOR],
        required=True,
    )
    HTTP_HOST = PropertyDescriptor(
        name="HTTP Host",
        description="OpenSearch base URL.",
        required=True,
    )
    INDEX_NAME = PropertyDescriptor(
        name="Index Name",
        description="Target index (768-d mapping for local models).",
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
        required=False,
    )
    PASSWORD = PropertyDescriptor(
        name="Password",
        required=False,
        sensitive=True,
    )
    INSECURE_TLS = PropertyDescriptor(
        name="Insecure TLS",
        allowable_values=["true", "false"],
        default_value="false",
        required=True,
    )
    RANGER_ROLE = PropertyDescriptor(
        name="Ranger Role",
        required=False,
    )
    MAX_CHUNKS = PropertyDescriptor(
        name="Max Chunks Per FlowFile",
        default_value="0",
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
        required=True,
    )

    property_descriptors = [
        HF_MODEL,
        HF_API_TOKEN,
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
        model = context.getProperty(self.HF_MODEL).getValue()
        hf_token = context.getProperty(self.HF_API_TOKEN).getValue() or ""
        dim = int(context.getProperty(self.VECTOR_DIMENSION).getValue())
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

        try:
            result = ingest_flowfile_local(
                flowfile.getContentsAsBytes(),
                index=index,
                text_field=text_f,
                vector_field=vec_f,
                model_name=model,
                hf_token=hf_token,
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
                attributes={"rag.error": str(exc)[:2000]},
            )

        if result.get("errors") or int(result.get("http_status", 500)) >= 400:
            err = json.dumps(result.get("opensearch", {}), ensure_ascii=False)[:2000]
            return FlowFileTransformResult(
                relationship="failure",
                attributes={"rag.error": err},
            )

        attrs = dict(flowfile.getAttributes())
        attrs["rag.chunk.count"] = str(result["chunk_count"])
        attrs["rag.embedding.backend"] = "local-huggingface"
        return FlowFileTransformResult(
            relationship="success",
            attributes=attrs,
            contents=json.dumps(
                {"indexed": result["chunk_count"], "index": index, "model": model},
                ensure_ascii=False,
            ).encode("utf-8"),
        )