#!/usr/bin/env python3
"""Stdio JSON bridge: embed texts via css-analyse/embeddings.py (768-d local mpnet default)."""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

_REPO_ROOT = Path(
    os.environ.get("TRITON_REPO_ROOT", str(Path(__file__).resolve().parents[2]))
).resolve()
_CSS_ANALYSE = _REPO_ROOT / "css-analyse"
if str(_CSS_ANALYSE) not in sys.path:
    sys.path.insert(0, str(_CSS_ANALYSE))

from embeddings import build_embedding_backend  # noqa: E402

_BACKEND = None


def _backend():
    global _BACKEND
    if _BACKEND is None:
        _BACKEND = build_embedding_backend()
    return _BACKEND


def cmd_describe() -> dict:
    b = _backend()
    return {"ok": True, "backend": b.describe(), "dimension": b.dimension}


def cmd_embed(payload: dict) -> dict:
    texts = payload.get("texts")
    if texts is None and payload.get("text"):
        texts = [str(payload["text"])]
    if not texts or not isinstance(texts, list):
        return {"ok": False, "error": "texts or text required"}
    cleaned = [str(t) for t in texts]
    b = _backend()
    vectors = b.embed_documents(cleaned)
    return {
        "ok": True,
        "backend": b.describe(),
        "dimension": b.dimension,
        "vectors": vectors,
    }


def cmd_serve() -> int:
    """Line-delimited JSON: one request per line in, one response per line out (model loaded once)."""
    _backend()  # load once at worker start
    for raw in sys.stdin:
        line = raw.strip()
        if not line:
            continue
        req_id = None
        try:
            payload = json.loads(line)
            req_id = payload.get("id")
            out = cmd_embed(payload)
        except Exception as exc:  # pragma: no cover
            out = {"ok": False, "error": str(exc)}
        if req_id is not None:
            out["id"] = req_id
        print(json.dumps(out), flush=True)
    return 0


def main() -> int:
    mode = (sys.argv[1] if len(sys.argv) > 1 else "embed").strip().lower()
    try:
        if mode == "describe":
            out = cmd_describe()
        elif mode == "embed":
            raw = sys.stdin.read()
            payload = json.loads(raw) if raw.strip() else {}
            out = cmd_embed(payload)
        elif mode == "serve":
            return cmd_serve()
        else:
            out = {"ok": False, "error": f"unknown mode {mode!r}"}
    except Exception as exc:  # pragma: no cover
        out = {"ok": False, "error": str(exc)}
    print(json.dumps(out))
    return 0 if out.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())