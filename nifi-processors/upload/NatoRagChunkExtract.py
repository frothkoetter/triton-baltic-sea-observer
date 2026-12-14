import json
import sys
from pathlib import Path

_EXTENSIONS_DIR = Path(__file__).resolve().parent
if _EXTENSIONS_DIR.as_posix() not in sys.path:
    sys.path.insert(0, _EXTENSIONS_DIR.as_posix())

from nifiapi.flowfiletransform import FlowFileTransform, FlowFileTransformResult
from nifiapi.properties import PropertyDescriptor, StandardValidators

from nato_rag_engine import (
    chunks_from_glossary_json,
    chunks_from_jc3iedm_index,
    chunks_from_pdf,
    chunk_plain_text,
    ndjson_lines,
    sha256_bytes,
)


class NatoRagChunkExtract(FlowFileTransform):
    """
    NiFi: PDF/Text/JSON → NDJSON RAG chunks (embeddings via downstream InvokeHTTP).
    """

    class Java:
        implements = ["org.apache.nifi.python.processor.FlowFileTransform"]

    class ProcessorDetails:
        version = "1.1.0"
        description = (
            "Extract NATO/STANAG source documents into RAG chunks for TTYD. "
            "Output NDJSON (one chunk per line). Pair with InvokeHTTP embedding "
            "and PutDatabaseRecord (pgvector) or Qdrant upsert."
        )
        dependencies = ["pypdf"]

    CHUNK_MAX_TOKENS = PropertyDescriptor(
        name="Chunk Max Tokens",
        description="Target chunk size (word estimate).",
        default_value="600",
        validators=[StandardValidators.POSITIVE_INTEGER_VALIDATOR],
        required=True,
    )
    CHUNK_OVERLAP_RATIO = PropertyDescriptor(
        name="Chunk Overlap Ratio",
        description="Fraction of max tokens kept at chunk boundaries (0–0.3).",
        default_value="0.12",
        required=True,
    )
    PDF_MAX_PAGES = PropertyDescriptor(
        name="PDF Max Pages",
        description="0 = all pages.",
        default_value="0",
        validators=[StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR],
        required=True,
    )
    SOURCE_ID = PropertyDescriptor(
        name="Source ID Override",
        description="If set, overrides flowfile attribute rag.source_id.",
        required=False,
    )
    OUTPUT_FORMAT = PropertyDescriptor(
        name="Output Format",
        description="triton_ndjson = full chunk objects; opensearch_jsonl = PutOpenSearchVector ({text, metadata}).",
        allowable_values=["triton_ndjson", "opensearch_jsonl"],
        default_value="opensearch_jsonl",
        required=True,
    )

    property_descriptors = [
        CHUNK_MAX_TOKENS,
        CHUNK_OVERLAP_RATIO,
        PDF_MAX_PAGES,
        SOURCE_ID,
        OUTPUT_FORMAT,
    ]

    def __init__(self, **kwargs):
        kwargs.pop("jvm", None)
        super().__init__(**kwargs)

    def transform(self, context, flowfile):
        attrs = dict(flowfile.getAttributes())
        source_id = (
            context.getProperty(self.SOURCE_ID).getValue()
            or attrs.get("rag.source_id")
            or attrs.get("filename")
            or "UNKNOWN"
        )
        max_tokens = int(context.getProperty(self.CHUNK_MAX_TOKENS).getValue())
        overlap = float(context.getProperty(self.CHUNK_OVERLAP_RATIO).getValue())
        max_pages = int(context.getProperty(self.PDF_MAX_PAGES).getValue())

        extra = {
            "classification_max": attrs.get(
                "rag.classification_max", "NATO_UNCLASSIFIED_TRAINING"
            ),
            "region_tags": [
                t.strip()
                for t in (attrs.get("rag.region_tags") or "").split(",")
                if t.strip()
            ],
            "kdm_classes": [
                t.strip()
                for t in (attrs.get("rag.kdm_classes") or "").split(",")
                if t.strip()
            ],
            "business_rule_ids": [
                t.strip()
                for t in (attrs.get("rag.business_rule_ids") or "").split(",")
                if t.strip()
            ],
            "source_sha256": attrs.get("rag.sha256"),
        }

        body = flowfile.getContentsAsBytes()
        mime = (attrs.get("rag.mime") or attrs.get("mime.type") or "").lower()
        name = (attrs.get("filename") or "").lower()

        if not extra["source_sha256"] and body:
            extra["source_sha256"] = sha256_bytes(body)

        if mime.endswith("pdf") or name.endswith(".pdf"):
            chunks = chunks_from_pdf(
                body,
                source_id=source_id,
                max_tokens=max_tokens,
                overlap_ratio=overlap,
                max_pages=max_pages,
                extra=extra,
            )
        elif name.endswith("glossary.json") or source_id.startswith("AAP"):
            chunks = chunks_from_glossary_json(body, source_id=source_id)
            for c in chunks:
                c.update({k: v for k, v in extra.items() if v and k != "source_sha256"})
        else:
            try:
                parsed = json.loads(body.decode("utf-8"))
                if isinstance(parsed, dict) and parsed.get("schema", "").startswith(
                    "triton-jc3iedm-index"
                ):
                    chunks = chunks_from_jc3iedm_index(body, source_id=source_id)
                    for c in chunks:
                        c.update(
                            {k: v for k, v in extra.items() if v and k != "source_sha256"}
                        )
                elif isinstance(parsed, dict) and (
                    parsed.get("business_rules") or parsed.get("nato_public_sources")
                ):
                    chunks = []
                    for rule in parsed.get("business_rules") or []:
                        text = f"{rule.get('rule_id')}: {rule.get('paraphrase', '')}"
                        chunks.extend(
                            chunk_plain_text(
                                text,
                                source_id=rule.get("rule_id", source_id),
                                max_tokens=max_tokens,
                                overlap_ratio=overlap,
                                extra={
                                    **extra,
                                    "business_rule_ids": [rule.get("rule_id")],
                                },
                            )
                        )
                else:
                    raise ValueError("not business rules json")
            except (json.JSONDecodeError, ValueError, UnicodeDecodeError):
                text = body.decode("utf-8", errors="replace")
                chunks = chunk_plain_text(
                    text,
                    source_id=source_id,
                    max_tokens=max_tokens,
                    overlap_ratio=overlap,
                    extra=extra,
                )

        out_attrs = {
            **attrs,
            "rag.source_id": source_id,
            "rag.chunk.count": str(len(chunks)),
            "mime.type": "application/x-ndjson",
        }
        out_fmt = context.getProperty(self.OUTPUT_FORMAT).getValue()
        return FlowFileTransformResult(
            "success",
            attributes=out_attrs,
            contents=ndjson_lines(chunks, opensearch_format=out_fmt == "opensearch_jsonl"),
        )