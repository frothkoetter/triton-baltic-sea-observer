#!/usr/bin/env python3
"""Ingest SITREP PDFs from CDP S3 → OpenSearch (768-d embeddings).

Sanitized fork of css-siterep-ingest: secrets and endpoints via environment only.
For unified SOCMINT/STANAG warehouse text use ops_text_ingest.py instead.

CML: requires cml.data_v1 on the runtime. Local dev: skip or mock S3.

Env:
  CDP_S3_CONNECTION_NAME, S3_BUCKET, S3_PREFIX
  EMBEDDING_PROVIDER=local|azure
  OPENSEARCH_* (see opensearch_client.py)
  OPENSEARCH_INDEX — defaults siterep-embeddings (separate from triton_ops_text)
"""
from __future__ import annotations

import _path  # noqa: F401

import os
import time
from typing import Any

import pymupdf

from embeddings import build_embedding_backend
from opensearch_client import bulk_index, build_opensearch_client

try:
    import cml.data_v1 as cmldata
except ImportError:
    cmldata = None  # type: ignore[assignment]


CONNECTION_NAME = os.environ.get("CDP_S3_CONNECTION_NAME", "S3 Object Store")
BUCKET_NAME = os.environ.get("S3_BUCKET", "")
PREFIX = os.environ.get("S3_PREFIX", "")
INDEX_NAME = os.environ.get("OPENSEARCH_INDEX", "siterep-embeddings")
VECTOR_FIELD = os.environ.get("OPENSEARCH_VECTOR_FIELD", "vector_embedding")


def _s3_client():
    if cmldata is None:
        raise RuntimeError("cml.data_v1 not available — run on Cloudera AI or set alternate ingest")
    conn = cmldata.get_connection(CONNECTION_NAME)
    return conn.get_base_connection()


def list_pdf_keys(bucket: str, prefix: str = "") -> list[str]:
    keys: list[str] = []
    s3 = _s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].lower().endswith(".pdf"):
                keys.append(obj["Key"])
    return keys


def extract_and_chunk_s3_pdf(
    bucket: str,
    key: str,
    chunk_size: int = 500,
    overlap: int = 50,
) -> tuple[list[dict[str, Any]], int]:
    s3 = _s3_client()
    response = s3.get_object(Bucket=bucket, Key=key)
    pdf_bytes = response["Body"].read()

    doc = pymupdf.open(stream=pdf_bytes, filetype="pdf")
    full_text = "\n".join(page.get_text("text") for page in doc)
    doc.close()

    words = full_text.split()
    chunks: list[dict[str, Any]] = []
    start = 0
    partition_id = 1
    while start < len(words):
        chunk_words = words[start : start + chunk_size]
        chunk_text = " ".join(chunk_words)
        chunks.append({
            "partition_id": partition_id,
            "text": chunk_text,
            "partition_sectionID": " ".join(chunk_words[:8]),
        })
        start += chunk_size - overlap
        partition_id += 1
    return chunks, len(pdf_bytes)


def ingest_s3_pdfs(batch_size: int = 50) -> None:
    if not BUCKET_NAME:
        raise ValueError("Set S3_BUCKET")

    embedder = build_embedding_backend()
    client = build_opensearch_client()
    pipeline_start = time.perf_counter()

    pdf_keys = list_pdf_keys(BUCKET_NAME, PREFIX)
    print(f"Found {len(pdf_keys)} PDF(s) in s3://{BUCKET_NAME}/{PREFIX}")
    print(f"Embeddings: {embedder.describe()}")

    for idx, key in enumerate(pdf_keys, 1):
        filename = os.path.basename(key)
        chunks, file_bytes = extract_and_chunk_s3_pdf(BUCKET_NAME, key)
        if not chunks:
            print(f"[{idx}] SKIP {filename} (no text)")
            continue

        actions = []
        for i in range(0, len(chunks), batch_size):
            batch = chunks[i : i + batch_size]
            texts = [c["text"] for c in batch]
            vectors = embedder.embed_documents(texts)
            for chunk, vec in zip(batch, vectors):
                actions.append({
                    "_index": INDEX_NAME,
                    "_id": f"{filename}_{chunk['partition_id']}",
                    "_source": {
                        VECTOR_FIELD: vec,
                        "text": chunk["text"],
                        "metadata": {
                            "partition_id": chunk["partition_id"],
                            "partition_sectionID": chunk["partition_sectionID"],
                            "s3_key": key,
                        },
                    },
                })

        ok, errors = bulk_index(client, INDEX_NAME, actions)
        print(f"[{idx}] {filename}: {ok} chunks, {file_bytes / 1024:.1f} KB, errs={len(errors)}")

    print(f"Done in {time.perf_counter() - pipeline_start:.1f}s")


if __name__ == "__main__":
    ingest_s3_pdfs()