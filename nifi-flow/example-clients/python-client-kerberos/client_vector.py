#!/usr/bin/env python3
"""k-NN smoke via opensearch-py + Kerberos — Lucene HNSW (CSS).

Uses env OPENSEARCH_VECTOR_INDEX (default triton_rag_kerb_smoke) and DIM=3072
(override with OPENSEARCH_VECTOR_DIM for smaller dev indices).

Prereq: kinit + same env as client.py
"""
from __future__ import annotations

import json
import os
import random

from client import build_client

INDEX = os.environ.get("OPENSEARCH_VECTOR_INDEX", "triton_rag_kerb_smoke")
DIM = int(os.environ.get("OPENSEARCH_VECTOR_DIM", "3072"))


def _unit_vector() -> list[float]:
    v = [random.random() for _ in range(DIM)]
    n = sum(x * x for x in v) ** 0.5 or 1.0
    return [x / n for x in v]


def main() -> int:
    client = build_client()
    if client.indices.exists(index=INDEX):
        client.indices.delete(index=INDEX)
    body = {
        "settings": {"index": {"knn": True}},
        "mappings": {
            "properties": {
                "text": {"type": "text"},
                "vector_embedding": {
                    "type": "knn_vector",
                    "dimension": DIM,
                    "space_type": "cosinesimil",
                    "method": {
                        "name": "hnsw",
                        "engine": "lucene",
                        "parameters": {"ef_construction": 128, "m": 16},
                    },
                },
                "ranger_role": {"type": "keyword"},
            }
        },
    }
    client.indices.create(index=INDEX, body=body)
    vec = _unit_vector()
    doc = {
        "text": "OPSEC AIS maritime Baltic NATO smoke test",
        "vector_embedding": vec,
    }
    dls = os.environ.get("OPENSEARCH_DLS_ROLE", "").strip()
    if dls:
        doc["ranger_role"] = [r.strip() for r in dls.split(",") if r.strip()]
    # opensearch-py 3.x prefers `document=`; keep `body=` fallback
    try:
        client.index(index=INDEX, id="smoke-1", document=doc, refresh="wait_for")
    except TypeError:
        client.index(index=INDEX, id="smoke-1", body=doc, refresh=True)
    got = client.get(index=INDEX, id="smoke-1")
    src = got.get("_source", {})
    stored = src.get("vector_embedding") or []
    count = client.count(index=INDEX)["count"]
    roles = src.get("ranger_role", "<none>")
    print(f"indexed 1 doc, dim {DIM}, _count={count}, ranger_role={roles}, vector_len={len(stored)}")
    query = {
        "size": 3,
        "query": {"knn": {"vector_embedding": {"vector": vec, "k": 3}}},
        "_source": ["text", "ranger_role"],
    }
    resp = client.search(index=INDEX, body=query)
    total = resp.get("hits", {}).get("total", {})
    print(f"k-NN total: {total}")
    hits = resp["hits"]["hits"]
    if not hits:
        print("k-NN returned 0 hits — try match_all (DLS may hide docs with ranger_role you lack):")
        ma = client.search(index=INDEX, body={"size": 1, "query": {"match_all": {}}})
        print(json.dumps(ma["hits"], indent=2)[:1500])
    else:
        print(json.dumps(hits, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())