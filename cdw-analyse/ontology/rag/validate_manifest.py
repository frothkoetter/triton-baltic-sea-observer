#!/usr/bin/env python3
"""Lint sources.manifest.json for NatoDoctrineRAG."""
from __future__ import annotations

import json
import sys
from pathlib import Path

MANIFEST = Path(__file__).resolve().parent / "sources.manifest.json"
REQUIRED_SOURCE_KEYS = {"source_id", "tier", "fetch"}


def main() -> int:
    data = json.loads(MANIFEST.read_text(encoding="utf-8"))
    errors: list[str] = []
    sources = data.get("sources")
    if not isinstance(sources, list) or not sources:
        errors.append("sources must be a non-empty array")
        report(errors)
        return 1

    seen: set[str] = set()
    for i, src in enumerate(sources):
        if not isinstance(src, dict):
            errors.append(f"sources[{i}] not an object")
            continue
        missing = REQUIRED_SOURCE_KEYS - src.keys()
        if missing:
            errors.append(f"{src.get('source_id', i)}: missing {sorted(missing)}")
        sid = src.get("source_id")
        if sid in seen:
            errors.append(f"duplicate source_id: {sid}")
        seen.add(sid)
        fetch = src.get("fetch") or {}
        if not fetch.get("url") and not fetch.get("repo_path") and not fetch.get(
            "s3_object_key"
        ):
            errors.append(f"{sid}: fetch needs url, repo_path, or s3_object_key")
        mode = fetch.get("fetch_mode")
        if mode and mode not in ("http", "s3_preferred", "s3_required", "repo"):
            errors.append(f"{sid}: invalid fetch_mode {mode}")

    report(errors)
    return 1 if errors else 0


def report(errors: list[str]) -> None:
    if errors:
        for e in errors:
            print(f"ERROR: {e}", file=sys.stderr)
    else:
        print(f"OK: {MANIFEST.name} ({len(json.loads(MANIFEST.read_text())['sources'])} sources)")


if __name__ == "__main__":
    raise SystemExit(main())