#!/usr/bin/env python3
"""Step 2: ingest sample NATO RAG chunks + k-NN search on an existing index (Kerberos).

Does not delete or recreate the index — use after create-triton_ttyd_nato_rag (3072-d).

  export OPENSEARCH_VECTOR_INDEX=triton_ttyd_nato_rag
  # Azure (text-embedding-3-large, 3072):
  export AZURE_OPENAI_ENDPOINT='https://....openai.azure.com/'
  export AZURE_OPENAI_API_KEY='...'
  export AZURE_OPENAI_DEPLOYMENT='cemea-hol-text-embedding-3-large'
  export AZURE_OPENAI_API_VERSION='2024-02-01'
  pip install openai   # if not already
  python3 ingest_smoke.py

  # Plumber-only (random 3072-d vectors, slow):
  python3 ingest_smoke.py --random-vectors
"""
from __future__ import annotations

import argparse
import json
import os
import random

from client import build_client

DIM = 3072
DEFAULT_INDEX = "triton_ttyd_nato_rag"
SAMPLE_DOCS = [
    ("smoke-1", "OPSEC requires protecting AIS track data from adversary collection."),
    ("smoke-2", "NATO maritime standardization supports allied interoperability in the Baltic."),
    ("smoke-3", "Weather routing and sea state affect SAR and constabulary operations."),
]
QUERY_TEXT = "OPSEC AIS protection"


def azure_embeddings(texts: list[str]) -> list[list[float]]:
    from openai import AzureOpenAI

    client = AzureOpenAI(
        api_version=os.environ["AZURE_OPENAI_API_VERSION"],
        azure_endpoint=os.environ["AZURE_OPENAI_ENDPOINT"].rstrip("/"),
        api_key=os.environ["AZURE_OPENAI_API_KEY"],
    )
    deployment = os.environ["AZURE_OPENAI_DEPLOYMENT"]
    out: list[list[float]] = []
    for t in texts:
        resp = client.embeddings.create(input=[t], model=deployment)
        vec = resp.data[0].embedding
        if len(vec) != DIM:
            raise SystemExit(f"Expected dim {DIM}, got {len(vec)}")
        out.append(vec)
    return out


def random_unit_vectors(n: int) -> list[list[float]]:
    vecs: list[list[float]] = []
    for _ in range(n):
        v = [random.random() for _ in range(DIM)]
        norm = sum(x * x for x in v) ** 0.5 or 1.0
        vecs.append([x / norm for x in v])
    return vecs


def _index_doc(client, index: str, doc_id: str, doc: dict) -> None:
    try:
        client.index(index=index, id=doc_id, document=doc, refresh="wait_for")
    except TypeError:
        client.index(index=index, id=doc_id, body=doc, refresh=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Ingest + k-NN on existing CSS index (Kerberos)")
    parser.add_argument(
        "--index",
        default=os.environ.get("OPENSEARCH_VECTOR_INDEX", DEFAULT_INDEX),
    )
    parser.add_argument("--random-vectors", action="store_true")
    parser.add_argument("--query", default=QUERY_TEXT)
    args = parser.parse_args()

    client = build_client()
    if not client.indices.exists(index=args.index):
        raise SystemExit(f"Index {args.index!r} missing — create it first (step 1).")

    texts = [t for _, t in SAMPLE_DOCS]
    if args.random_vectors:
        print("Embedding: random unit vectors (no Azure)")
        vectors = random_unit_vectors(len(texts))
    else:
        for k in (
            "AZURE_OPENAI_ENDPOINT",
            "AZURE_OPENAI_API_KEY",
            "AZURE_OPENAI_DEPLOYMENT",
            "AZURE_OPENAI_API_VERSION",
        ):
            if not os.environ.get(k):
                raise SystemExit(f"Missing {k} (or pass --random-vectors)")
        print("Embedding: Azure OpenAI …")
        vectors = azure_embeddings(texts)
        print(f"  {len(vectors)} vectors, dim={len(vectors[0])}")

    dls = os.environ.get("OPENSEARCH_DLS_ROLE", "").strip()
    for (doc_id, text), vec in zip(SAMPLE_DOCS, vectors, strict=True):
        doc = {
            "text": text,
            "vector_embedding": vec,
            "chunk_id": doc_id,
            "source_id": "kerberos_smoke",
        }
        if dls:
            doc["ranger_role"] = [r.strip() for r in dls.split(",") if r.strip()]
        _index_doc(client, args.index, doc_id, doc)
        print(f"indexed {doc_id}")

    count = client.count(index=args.index)["count"]
    print(f"_count={count}")

    if args.random_vectors:
        qvec = random_unit_vectors(1)[0]
    else:
        qvec = azure_embeddings([args.query])[0]

    query = {
        "size": 3,
        "query": {"knn": {"vector_embedding": {"vector": qvec, "k": 3}}},
        "_source": ["text", "chunk_id", "source_id"],
    }
    resp = client.search(index=args.index, body=query)
    total = resp.get("hits", {}).get("total", {})
    print(f"k-NN query: {args.query!r} total={total}")
    hits = resp["hits"]["hits"]
    if not hits:
        print("0 hits — check DLS (omit OPENSEARCH_DLS_ROLE) or index mapping")
        return 1
    for h in hits:
        src = h.get("_source", {})
        print(f"  score={h.get('_score')} id={h.get('_id')} text={src.get('text', '')[:72]}…")
    print("Step 2 OK.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())