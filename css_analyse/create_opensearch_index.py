#!/usr/bin/env python3
"""Apply opensearch/triton_ops_text_index.json to Cloudera Semantic Search."""
from __future__ import annotations

import _path  # noqa: F401

import argparse

from opensearch_client import build_opensearch_client, ensure_index


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--recreate", action="store_true")
    args = parser.parse_args()
    client = build_opensearch_client()
    name = ensure_index(client, recreate=args.recreate)
    print(f"Index {name!r} is ready.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())