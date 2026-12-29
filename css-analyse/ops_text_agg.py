#!/usr/bin/env python3
"""Aggregate counts on triton_ops_text (same OPENSEARCH_* env as ops_text_ingest.py)."""
from __future__ import annotations

import argparse
import json
import os
import sys

import _path  # noqa: F401
from opensearch_client import build_opensearch_client

SECURITY_LEVEL_HINT = {
    1: "NATO_UNCLASSIFIED_TRAINING (default sim text)",
    2: "RESTRICTED / CUI markers",
    3: "CONFIDENTIAL",
    4: "SECRET",
    5: "TOP SECRET",
    6: "TS/SCI / COSMIC",
}


def agg_by_security_level(client, index: str) -> dict:
    body = {
        "size": 0,
        "aggs": {
            "by_security_level": {
                "terms": {"field": "security_level", "size": 20, "order": {"_key": "asc"}},
                "aggs": {
                    "by_source_type": {
                        "terms": {"field": "source_type", "size": 10},
                    }
                },
            }
        },
    }
    return client.search(index=index, body=body)


def print_table(resp: dict) -> None:
    total = resp.get("hits", {}).get("total", {})
    if isinstance(total, dict):
        doc_total = total.get("value", 0)
    else:
        doc_total = int(total)
    print(f"Index documents (search hit total): {doc_total}\n")
    print(f"{'level':>5}  {'count':>8}  hint")
    print("-" * 60)
    buckets = resp["aggregations"]["by_security_level"]["buckets"]
    for b in buckets:
        level = int(b["key"])
        hint = SECURITY_LEVEL_HINT.get(level, "")
        print(f"{level:5d}  {b['doc_count']:8d}  {hint}")
        for sub in b.get("by_source_type", {}).get("buckets", []):
            print(f"        └ {sub['key']}: {sub['doc_count']}")
    if not buckets:
        print("(no buckets — index empty or field missing)")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Count docs by security_level")
    parser.add_argument("--json", action="store_true", help="Print raw aggregation JSON")
    args = parser.parse_args(argv)

    index = os.environ.get("OPENSEARCH_INDEX", "triton_ops_text")
    client = build_opensearch_client()
    resp = agg_by_security_level(client, index)
    if args.json:
        print(json.dumps(resp, indent=2, default=str))
    else:
        print_table(resp)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())