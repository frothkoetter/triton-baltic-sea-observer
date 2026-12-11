"""
Pure helpers for NATO RAG chunking (NiFi NatoRagChunkExtract + unit tests).
PDF extraction uses pypdf when available.
"""
from __future__ import annotations

import hashlib
import json
import re
from typing import Any, Iterator


def estimate_tokens(text: str) -> int:
    return max(1, len(text.split()))


def chunk_plain_text(
    text: str,
    *,
    source_id: str,
    max_tokens: int = 600,
    overlap_ratio: float = 0.12,
    page_start: int | None = None,
    page_end: int | None = None,
    extra: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    paragraphs = [p.strip() for p in re.split(r"\n\s*\n+", text) if p.strip()]
    if not paragraphs:
        return []

    overlap_tokens = max(0, int(max_tokens * overlap_ratio))
    chunks: list[dict[str, Any]] = []
    buf: list[str] = []
    buf_tokens = 0
    seq = 0

    def flush() -> None:
        nonlocal buf, buf_tokens, seq
        if not buf:
            return
        body = "\n\n".join(buf)
        chunk_id = f"{source_id}:seq:{seq}"
        row: dict[str, Any] = {
            "chunk_id": chunk_id,
            "source_id": source_id,
            "text": body,
            "page_start": page_start,
            "page_end": page_end,
            "classification_max": "NATO_UNCLASSIFIED_TRAINING",
            "region_tags": [],
            "kdm_classes": [],
            "business_rule_ids": [],
        }
        if extra:
            for k, v in extra.items():
                if k not in row or v is not None:
                    row[k] = v
        chunks.append(row)
        seq += 1
        if overlap_tokens and buf:
            tail = body.split()
            keep = tail[-overlap_tokens:] if len(tail) > overlap_tokens else tail
            buf = [" ".join(keep)] if keep else []
            buf_tokens = estimate_tokens(buf[0]) if buf else 0
        else:
            buf = []
            buf_tokens = 0

    for para in paragraphs:
        pt = estimate_tokens(para)
        if pt > max_tokens:
            flush()
            words = para.split()
            step = max(1, max_tokens - overlap_tokens)
            for i in range(0, len(words), step):
                slice_words = words[i : i + max_tokens]
                chunks.append(
                    _one_chunk(
                        source_id,
                        " ".join(slice_words),
                        seq,
                        page_start,
                        page_end,
                        extra,
                    )
                )
                seq += 1
            continue
        if buf_tokens + pt > max_tokens and buf:
            flush()
        buf.append(para)
        buf_tokens += pt
    flush()
    return chunks


def _one_chunk(
    source_id: str,
    text: str,
    seq: int,
    page_start: int | None,
    page_end: int | None,
    extra: dict[str, Any] | None,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "chunk_id": f"{source_id}:seq:{seq}",
        "source_id": source_id,
        "text": text,
        "page_start": page_start,
        "page_end": page_end,
        "classification_max": "NATO_UNCLASSIFIED_TRAINING",
        "region_tags": [],
        "kdm_classes": [],
        "business_rule_ids": [],
    }
    if extra:
        row.update({k: v for k, v in extra.items() if v is not None})
    return row


def extract_pdf_pages(data: bytes, max_pages: int = 0) -> list[tuple[int, str]]:
    try:
        from pypdf import PdfReader
    except ImportError as e:
        raise RuntimeError("pypdf required for PDF ingest") from e
    import io

    reader = PdfReader(io.BytesIO(data))
    pages: list[tuple[int, str]] = []
    limit = len(reader.pages) if max_pages <= 0 else min(len(reader.pages), max_pages)
    for i in range(limit):
        text = reader.pages[i].extract_text() or ""
        pages.append((i + 1, text))
    return pages


def chunks_from_pdf(
    data: bytes,
    *,
    source_id: str,
    max_tokens: int = 600,
    overlap_ratio: float = 0.12,
    max_pages: int = 0,
    extra: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for page_num, page_text in extract_pdf_pages(data, max_pages=max_pages):
        if not page_text.strip():
            continue
        page_extra = dict(extra or {})
        out.extend(
            chunk_plain_text(
                page_text,
                source_id=source_id,
                max_tokens=max_tokens,
                overlap_ratio=overlap_ratio,
                page_start=page_num,
                page_end=page_num,
                extra=page_extra,
            )
        )
    for i, ch in enumerate(out):
        ch["chunk_id"] = f"{source_id}:page:{ch.get('page_start')}:seq:{i}"
    return out


def _iter_glossary_terms(payload: dict[str, Any]) -> list[dict[str, Any]]:
    if payload.get("terms"):
        return [t for t in payload["terms"] if isinstance(t, dict)]
    out: list[dict[str, Any]] = []
    for cat in payload.get("categories") or []:
        if not isinstance(cat, dict):
            continue
        for t in cat.get("terms") or []:
            if isinstance(t, dict):
                out.append(t)
    if payload.get("entries"):
        out.extend(t for t in payload["entries"] if isinstance(t, dict))
    return out


def chunks_from_glossary_json(data: bytes, source_id: str = "AAP-06") -> list[dict[str, Any]]:
    payload = json.loads(data.decode("utf-8"))
    terms = _iter_glossary_terms(payload)
    rows: list[dict[str, Any]] = []
    for i, t in enumerate(terms):
        term = t.get("term") or t.get("label") or t.get("id") or ""
        definition = t.get("definition") or t.get("description") or ""
        kdm_list = t.get("kdm_classes") or []
        kdm = t.get("mapsToKdmClass") or t.get("kdm_class")
        if kdm and kdm not in kdm_list:
            kdm_list = list(kdm_list) + [kdm]
        text = f"{term}: {definition}".strip()
        if not text or text == ":":
            continue
        rows.append(
            {
                "chunk_id": f"{source_id}:term:{t.get('id', i)}",
                "source_id": source_id,
                "text": text,
                "page_start": None,
                "page_end": None,
                "classification_max": "NATO_UNCLASSIFIED_TRAINING",
                "region_tags": [],
                "kdm_classes": list(kdm_list),
                "business_rule_ids": list(t.get("rulebook_refs") or []),
            }
        )
    return rows


def chunks_from_jc3iedm_index(
    data: bytes, source_id: str = "JC3IEDM:index"
) -> list[dict[str, Any]]:
    payload = json.loads(data.decode("utf-8"))
    classes = payload.get("classes") or []
    rows: list[dict[str, Any]] = []
    for c in classes:
        if not isinstance(c, dict):
            continue
        label = c.get("label") or c.get("id") or ""
        comment = c.get("comment") or ""
        parent = c.get("parent_id")
        text = f"{label}"
        if parent:
            text += f" (parent: {parent})"
        if comment:
            text += f": {comment}"
        rows.append(
            {
                "chunk_id": f"{source_id}:class:{c.get('id', label)}",
                "source_id": source_id,
                "text": text,
                "page_start": None,
                "page_end": None,
                "classification_max": "NATO_UNCLASSIFIED_TRAINING",
                "region_tags": [],
                "kdm_classes": [label] if label else [],
                "business_rule_ids": [],
            }
        )
    return rows


def chunk_to_opensearch_record(chunk: dict[str, Any]) -> dict[str, Any]:
    """Format for Cloudera NiFi PutOpenSearchVector (text + metadata with string values)."""
    meta: dict[str, str] = {
        "chunk_id": str(chunk.get("chunk_id") or ""),
        "source_id": str(chunk.get("source_id") or ""),
        "classification_max": str(
            chunk.get("classification_max") or "NATO_UNCLASSIFIED_TRAINING"
        ),
    }
    if chunk.get("page_start") is not None:
        meta["page_start"] = str(chunk["page_start"])
    if chunk.get("page_end") is not None:
        meta["page_end"] = str(chunk["page_end"])
    if chunk.get("source_sha256"):
        meta["source_sha256"] = str(chunk["source_sha256"])
    if chunk.get("region_tags"):
        meta["region_tags"] = ",".join(str(t) for t in chunk["region_tags"])
    if chunk.get("kdm_classes"):
        meta["kdm_classes"] = ",".join(str(t) for t in chunk["kdm_classes"])
    if chunk.get("business_rule_ids"):
        meta["business_rule_ids"] = ",".join(str(t) for t in chunk["business_rule_ids"])
    return {"text": chunk.get("text") or "", "metadata": meta}


def ndjson_lines(
    chunks: Iterator[dict[str, Any]] | list[dict[str, Any]],
    *,
    opensearch_format: bool = False,
) -> bytes:
    rows = chunks if isinstance(chunks, list) else list(chunks)
    if opensearch_format:
        rows = [chunk_to_opensearch_record(c) for c in rows]
    lines = [json.dumps(c, ensure_ascii=False) for c in rows]
    return ("\n".join(lines) + "\n").encode("utf-8")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()