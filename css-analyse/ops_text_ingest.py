#!/usr/bin/env python3
"""Ingest defense.marine_messages + social_media_messages → OpenSearch triton_ops_text.

Environment (minimum for warehouse + CSS on CDP):

  TRINO_HOST, TRINO_USER, TRINO_PASSWORD (optional)
  OPENSEARCH_HOST + OPENSEARCH_AUTH=kerberos   # or OPENSEARCH_URL + USER/PASSWORD
  EMBEDDING_PROVIDER=local                     # default; azure needs AZURE_OPENAI_*

Run:
  python ops_text_ingest.py --create-index
  python ops_text_ingest.py --dry-run
  python ops_text_ingest.py --full-backfill --recreate-index
  python ops_text_ingest.py --incremental   # after backfill: new rows only (upsert by _id)
"""
from __future__ import annotations

import _path  # noqa: F401

import argparse
import hashlib
import os
import sys
import time
from typing import Any

from embeddings import build_embedding_backend
from kerberos_ticket import ensure_opensearch_kerberos_ticket
from opensearch_client import (
    bulk_index,
    build_opensearch_client,
    ensure_index,
    sync_opensearch_env_aliases,
)
from ops_text_incremental import format_trino_timestamp, incremental_since_timestamp
from security_labeling import label_document
from doc_ids import DOC_ID_SCHEMA_VERSION
from trino_fetch import (
    fetch_socmint_rows,
    fetch_surveillance_rows,
    iter_ops_documents,
    print_ingest_scope,
    trino_connect,
)


def _stable_os_id(source_type: str, document_id: str) -> str:
    raw = f"{source_type}:{document_id}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:32]


def build_actions(
    docs: list[dict[str, Any]],
    vectors: list[list[float]],
    index: str,
) -> list[dict]:
    actions = []
    for doc, vec in zip(docs, vectors):
        labels = label_document(
            doc["text"],
            source_type=doc.get("source_type"),
            report_class=doc.get("report_class"),
        )
        src = {
            **doc,
            "vector_embedding": vec,
            "security_level": labels.security_level,
            "released_to": labels.released_to,
            "ranger_role": labels.ranger_role,
        }
        actions.append({
            "_index": index,
            "_id": _stable_os_id(doc["source_type"], doc["document_id"]),
            "_source": src,
        })
    return actions


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="SOCMINT + STANAG text → OpenSearch")
    parser.add_argument(
        "--create-index",
        action="store_true",
        help="Create index from opensearch/triton_ops_text_index.json",
    )
    parser.add_argument("--recreate-index", action="store_true", help="Delete and recreate index")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch + label + embed locally but do not write OpenSearch",
    )
    parser.add_argument(
        "--embed-batch-size",
        type=int,
        default=int(os.environ.get("EMBED_BATCH_SIZE", "32")),
    )
    parser.add_argument(
        "--ingest-chunk-size",
        type=int,
        default=int(os.environ.get("OPS_TEXT_INGEST_CHUNK_SIZE", "500")),
        help="Embed + bulk this many docs per pass (progress survives session cuts)",
    )
    parser.add_argument(
        "--allow-duplicate-ids",
        action="store_true",
        help="Bulk even when document_id collisions detected (not recommended)",
    )
    parser.add_argument(
        "--full-backfill",
        action="store_true",
        help="No time window and no row LIMIT (OPS_TEXT_*=0); may take hours for ~50k+ rows",
    )
    parser.add_argument(
        "--incremental",
        action="store_true",
        help="Index only rows newer than max(message_timestamp) in OpenSearch (upsert, no recreate)",
    )
    args = parser.parse_args(argv)

    if args.incremental and (args.full_backfill or args.recreate_index):
        print("ERROR: --incremental cannot be combined with --full-backfill or --recreate-index", file=sys.stderr)
        return 2

    if args.full_backfill:
        os.environ["OPS_TEXT_LOOKBACK_HOURS"] = "0"
        os.environ["OPS_TEXT_SOCMINT_LIMIT"] = "0"
        os.environ["OPS_TEXT_SURVEILLANCE_LIMIT"] = "0"

    print(f"document_id schema version: {DOC_ID_SCHEMA_VERSION}")

    from trino_env import prepare_trino_env

    prepare_trino_env()
    sync_opensearch_env_aliases()
    ensure_opensearch_kerberos_ticket()

    index = os.environ.get("OPENSEARCH_INDEX", "triton_ops_text")
    os_client = None

    if args.incremental:
        os.environ["OPS_TEXT_LOOKBACK_HOURS"] = "0"
        os.environ["OPS_TEXT_SOCMINT_LIMIT"] = "0"
        os.environ["OPS_TEXT_SURVEILLANCE_LIMIT"] = "0"
        if args.dry_run:
            print("ERROR: --incremental requires OpenSearch watermark; omit --dry-run", file=sys.stderr)
            return 2
        os_client = build_opensearch_client()
        since_dt = incremental_since_timestamp(os_client, index)
        if since_dt is None:
            print(
                "ERROR: --incremental needs a non-empty index with message_timestamp. "
                "Run --full-backfill --recreate-index first.",
                file=sys.stderr,
            )
            return 1
        os.environ["OPS_TEXT_INCREMENTAL_SINCE"] = format_trino_timestamp(since_dt)
        print(
            f"Incremental: fetching rows with ts > {os.environ['OPS_TEXT_INCREMENTAL_SINCE']} UTC "
            f"(overlap {os.environ.get('OPS_TEXT_INCREMENTAL_OVERLAP_MINUTES', '5')} min)"
        )

    t0 = time.perf_counter()
    conn = trino_connect()
    print_ingest_scope(conn)
    surveillance = fetch_surveillance_rows(conn)
    socmint = fetch_socmint_rows(conn)
    conn.close()

    docs = list(iter_ops_documents(surveillance, socmint))
    os_ids = [_stable_os_id(d["source_type"], d["document_id"]) for d in docs]
    unique = len(set(os_ids))
    print(
        f"Trino: {len(surveillance)} surveillance, {len(socmint)} socmint → "
        f"{len(docs)} documents to index ({unique} unique OpenSearch ids)"
    )
    if unique < len(docs):
        msg = (
            f"ERROR: {len(docs) - unique} rows share an OpenSearch id — "
            f"only {unique} would remain live after bulk. "
            f"Upgrade css-analyse or pass --allow-duplicate-ids to override."
        )
        print(msg, file=sys.stderr)
        if not args.allow_duplicate_ids:
            return 1
    if not docs:
        print("Nothing to index." + (" (incremental: already up to date)" if args.incremental else ""))
        return 0

    embedder = build_embedding_backend()
    print(f"Embeddings: {embedder.describe()}")

    if args.dry_run:
        sample = docs[:5]
        vecs = embedder.embed_documents([d["text"] for d in sample])
        for d, v in zip(sample, vecs):
            lab = label_document(
                d["text"],
                source_type=d.get("source_type"),
                report_class=d.get("report_class"),
            )
            print(
                f"  [{d['source_type']}] level={lab.security_level} "
                f"released_to={lab.released_to} dim={len(v)} id={d['document_id'][:60]}"
            )
        print("Dry-run complete (no OpenSearch write).")
        return 0

    if os_client is None:
        os_client = build_opensearch_client()
    if args.create_index or args.recreate_index:
        index = ensure_index(os_client, recreate=args.recreate_index)
        print(f"Index ready: {index}")

    def _bulk_refresh_for_chunk(chunk_idx: int, num_chunks: int) -> str | bool:
        raw = (os.environ.get("OPENSEARCH_BULK_REFRESH") or "").strip().lower()
        if raw in ("0", "false", "no", "off"):
            return False
        if raw in ("1", "true", "yes", "wait_for"):
            return "wait_for"
        # Unset: refresh only after the last chunk (faster backfill).
        if chunk_idx + 1 >= num_chunks:
            return "wait_for"
        return False

    chunk_size = max(1, args.ingest_chunk_size)
    embed_bs = max(1, args.embed_batch_size)
    num_chunks = (len(docs) + chunk_size - 1) // chunk_size
    total_ok = 0
    all_errors: list = []
    embed_sec = 0.0
    os_sec = 0.0

    print(f"Ingest pipeline: {len(docs)} docs in {num_chunks} chunk(s) of {chunk_size}")

    for ci in range(num_chunks):
        start = ci * chunk_size
        chunk_docs = docs[start : start + chunk_size]
        texts = [d["text"] for d in chunk_docs]
        t_embed = time.perf_counter()
        vectors: list[list[float]] = []
        for i in range(0, len(texts), embed_bs):
            vectors.extend(embedder.embed_documents(texts[i : i + embed_bs]))
        embed_sec += time.perf_counter() - t_embed

        actions = build_actions(chunk_docs, vectors, index)
        t_os = time.perf_counter()
        refresh = _bulk_refresh_for_chunk(ci, num_chunks)
        ok, errors = bulk_index(os_client, index, actions, refresh=refresh)
        os_sec += time.perf_counter() - t_os
        total_ok += ok
        if errors:
            all_errors.extend(errors)
        pct = min(100, int((ci + 1) * 100 / num_chunks))
        print(
            f"  chunk {ci + 1}/{num_chunks} ({pct}%): indexed {ok} "
            f"(cumulative {total_ok}, chunk_errs={len(errors)})"
        )
        if errors:
            print("    first chunk error:", errors[0], file=sys.stderr)

    if total_ok > 0 and (os.environ.get("OPENSEARCH_BULK_REFRESH") or "").strip().lower() in (
        "0",
        "false",
        "no",
        "off",
    ):
        try:
            os_client.indices.refresh(index=index)
            print(f"Refreshed index {index}")
        except Exception as exc:  # noqa: BLE001
            print(f"WARNING: index refresh failed: {exc}", file=sys.stderr)

    total = time.perf_counter() - t0
    print(
        f"Indexed {total_ok} docs (errors={len(all_errors)}) in {total:.1f}s "
        f"(embed={embed_sec:.1f}s, opensearch={os_sec:.1f}s)"
    )
    if all_errors:
        print("First bulk error:", all_errors[0], file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())