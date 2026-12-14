#!/usr/bin/env python3
"""Smoke test: create Lucene k-NN index, index sample vectors, run k-NN search on CSS/OpenSearch.

Secrets via environment only (never argv). Run from a host that can reach the CSS gateway (VPN/sandbox).

  # PAM / basic (Knox cdp-proxy-api):
  export OPENSEARCH_URL='https://.../triton-css/cdp-proxy-api/opensearch'
  export OPENSEARCH_USER='...'
  export OPENSEARCH_PASSWORD='...'

  # JWT (Knox cdp-proxy-token) — Data Hub → Token Generation:
  export OPENSEARCH_URL='https://.../triton-css/cdp-proxy-token/opensearch'
  export OPENSEARCH_JWT_TOKEN='eyJ...'
  export KNOX_CA_CERT=path/to/letsencrypt-stg-root-x1.pem
  # optional: KNOX_PARTIAL_CHAIN=1 with gateway-client-trust.pem only
  # Azure embeddings (3072-dim, matches triton_ttyd_nato_rag_index_openai_3072.json):
  export AZURE_OPENAI_ENDPOINT='https://cemea-demo.openai.azure.com/'
  export AZURE_OPENAI_API_KEY='...'
  export AZURE_OPENAI_DEPLOYMENT='cemea-hol-text-embedding-3-large'
  export AZURE_OPENAI_API_VERSION='2024-02-01'

  python3 opensearch_rag_smoke_test.py

  # Plumber-only (no Azure): use random unit vectors
  python3 opensearch_rag_smoke_test.py --random-vectors
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from base64 import b64encode

import requests


DIM = 3072
DEFAULT_INDEX = "triton_ttyd_nato_rag_smoke"
SAMPLE_DOCS = [
    ("smoke-1", "OPSEC requires protecting AIS track data from adversary collection."),
    ("smoke-2", "NATO maritime standardization supports allied interoperability in the Baltic."),
    ("smoke-3", "Weather routing and sea state affect SAR and constabulary operations."),
]


def _auth_headers() -> dict[str, str]:
    jwt = os.environ.get("OPENSEARCH_JWT_TOKEN", "").strip()
    if jwt:
        return {"Authorization": f"Bearer {jwt}"}
    user = os.environ.get("OPENSEARCH_USER", "").strip()
    password = os.environ.get("OPENSEARCH_PASSWORD", "").strip()
    if user and password:
        token = b64encode(f"{user}:{password}".encode()).decode("ascii")
        return {"Authorization": f"Basic {token}"}
    raise SystemExit("Set OPENSEARCH_JWT_TOKEN or OPENSEARCH_USER + OPENSEARCH_PASSWORD")


class _PartialChainAdapter(HTTPAdapter):
    def init_poolmanager(self, *args, **kwargs):
        ca = os.environ.get("KNOX_CA_CERT") or os.environ.get("OPENSEARCH_CA_CERT")
        ctx = ssl.create_default_context(cafile=ca) if ca else ssl.create_default_context()
        if hasattr(ssl, "VERIFY_X509_PARTIAL_CHAIN"):
            ctx.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN
        kwargs["ssl_context"] = ctx
        return super().init_poolmanager(*args, **kwargs)


def _http_session() -> requests.Session:
    session = requests.Session()
    ca = os.environ.get("KNOX_CA_CERT") or os.environ.get("OPENSEARCH_CA_CERT")
    if ca:
        session.verify = ca
    if os.environ.get("KNOX_PARTIAL_CHAIN", "").strip().lower() in {"1", "true", "yes"}:
        session.mount("https://", _PartialChainAdapter())
    elif ca is None and os.environ.get("OPENSEARCH_INSECURE", "").strip() == "1":
        session.verify = False
    return session


_SESSION: requests.Session | None = None


def os_request(
    base: str,
    method: str,
    path: str,
    *,
    body: dict | bytes | None = None,
    content_type: str = "application/json",
) -> tuple[int, str]:
    global _SESSION
    if _SESSION is None:
        _SESSION = _http_session()
    base = base.rstrip("/")
    url = f"{base}/{path.lstrip('/')}"
    headers = _auth_headers()
    data: bytes | str | None = None
    if body is not None:
        if isinstance(body, dict):
            data = json.dumps(body)
            headers["Content-Type"] = content_type
        else:
            data = body
            headers["Content-Type"] = content_type
    try:
        resp = _SESSION.request(method, url, headers=headers, data=data, timeout=120)
        return resp.status_code, resp.text
    except requests.RequestException as e:
        raise SystemExit(f"OpenSearch request failed: {e}") from e


def index_body() -> dict:
    return {
        "settings": {"index": {"knn": True, "number_of_shards": 1, "number_of_replicas": 0}},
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
                "chunk_id": {"type": "keyword"},
                "source_id": {"type": "keyword"},
            }
        },
    }


def azure_embeddings(texts: list[str]) -> list[list[float]]:
    from openai import AzureOpenAI

    client = AzureOpenAI(
        api_version=os.environ["AZURE_OPENAI_API_VERSION"],
        azure_endpoint=os.environ["AZURE_OPENAI_ENDPOINT"],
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
    import random

    vecs: list[list[float]] = []
    for _ in range(n):
        v = [random.random() for _ in range(DIM)]
        norm = sum(x * x for x in v) ** 0.5 or 1.0
        vecs.append([x / norm for x in v])
    return vecs


def main() -> int:
    parser = argparse.ArgumentParser(description="CSS/OpenSearch RAG ingest + k-NN smoke test")
    parser.add_argument("--index", default=os.environ.get("OPENSEARCH_INDEX", DEFAULT_INDEX))
    parser.add_argument("--recreate", action="store_true", help="Delete index if it exists")
    parser.add_argument("--random-vectors", action="store_true", help="Skip Azure; index random vectors")
    args = parser.parse_args()

    base = os.environ.get("OPENSEARCH_URL", "").strip()
    if not base:
        print("Set OPENSEARCH_URL", file=sys.stderr)
        return 2
    _auth_headers()  # validate creds early

    print("1) Cluster ping …")
    code, body = os_request(base, "GET", "")
    print(f"   GET / → HTTP {code}")
    if code >= 400:
        print(body[:2000])
        return 1

    if args.recreate:
        print(f"2) DELETE {args.index} (ignore 404) …")
        code, _ = os_request(base, "DELETE", args.index)
        print(f"   HTTP {code}")

    print(f"3) PUT index {args.index} …")
    code, body = os_request(
        base, "PUT", args.index, body=index_body()
    )
    print(f"   HTTP {code}")
    if code not in (200, 201):
        print(body[:2000])
        return 1

    texts = [t for _, t in SAMPLE_DOCS]
    if args.random_vectors:
        print("4) Using random unit vectors (no Azure)")
        vectors = random_unit_vectors(len(texts))
    else:
        for k in (
            "AZURE_OPENAI_ENDPOINT",
            "AZURE_OPENAI_API_KEY",
            "AZURE_OPENAI_DEPLOYMENT",
            "AZURE_OPENAI_API_VERSION",
        ):
            if not os.environ.get(k):
                print(f"Missing {k} (or pass --random-vectors)", file=sys.stderr)
                return 2
        print("4) Azure embeddings …")
        vectors = azure_embeddings(texts)
        print(f"   {len(vectors)} vectors, dim={len(vectors[0])}")

    lines: list[str] = []
    for (doc_id, text), vec in zip(SAMPLE_DOCS, vectors, strict=True):
        action = {"index": {"_index": args.index, "_id": doc_id}}
        doc = {
            "text": text,
            "vector_embedding": vec,
            "chunk_id": doc_id,
            "source_id": "smoke",
        }
        lines.append(json.dumps(action))
        lines.append(json.dumps(doc))
    bulk = "\n".join(lines) + "\n"

    print("5) Bulk index …")
    code, body = os_request(
        base,
        "POST",
        "_bulk?refresh=true",
        body=bulk.encode("utf-8"),
        content_type="application/x-ndjson",
    )
    print(f"   HTTP {code}")
    if code >= 400:
        print(body[:2000])
        return 1
    if '"errors":true' in body.replace(" ", ""):
        print("   bulk reported errors:")
        print(body[:2000])
        return 1

    code, body = os_request(base, "GET", f"{args.index}/_count")
    print(f"6) _count → HTTP {code} {body.strip()}")

    query_text = "OPSEC AIS protection"
    if args.random_vectors:
        qvec = random_unit_vectors(1)[0]
    else:
        qvec = azure_embeddings([query_text])[0]

    search = {
        "size": 3,
        "query": {"knn": {"vector_embedding": {"vector": qvec, "k": 3}}},
        "_source": ["text", "chunk_id", "source_id"],
    }
    print(f"7) k-NN search (query text: {query_text!r}) …")
    code, body = os_request(
        base, "POST", f"{args.index}/_search", body=search
    )
    print(f"   HTTP {code}")
    if code >= 400:
        print(body[:2000])
        return 1
    parsed = json.loads(body)
    hits = parsed.get("hits", {}).get("hits", [])
    for i, h in enumerate(hits, 1):
        src = h.get("_source", {})
        print(f"   hit {i}: score={h.get('_score')} id={h.get('_id')} text={src.get('text', '')[:80]}…")
    print("Smoke test OK.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())