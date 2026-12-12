#!/usr/bin/env python3
"""HTTP reachability check for NATO/public URLs in sources.manifest + baltic_business_rules."""
from __future__ import annotations

import json
import ssl
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
MANIFEST = Path(__file__).resolve().parent / "sources.manifest.json"
BUSINESS_RULES = ROOT / "cai-workbench/next-best-action/data/baltic_business_rules.json"
UA = "TritonBalticDocValidator/1.0 (+training showcase)"


def collect_urls() -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    for s in manifest.get("sources") or []:
        url = (s.get("fetch") or {}).get("url")
        if url:
            out.append((s["source_id"], url))
    if BUSINESS_RULES.is_file():
        br = json.loads(BUSINESS_RULES.read_text(encoding="utf-8"))
        for s in br.get("nato_public_sources") or []:
            url = s.get("public_url")
            if url and (s.get("source_id"), url) not in out:
                out.append((s.get("source_id", "?"), url))
    return out


def probe(label: str, url: str, ctx: ssl.SSLContext) -> dict:
    t0 = time.time()
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=40) as resp:
            body = resp.read(8192)
            return {
                "id": label,
                "url": url,
                "ok": 200 <= resp.status < 400,
                "status": resp.status,
                "content_type": resp.headers.get("Content-Type", ""),
                "bytes_sample": len(body),
                "pdf_magic": body[:4] == b"%PDF",
                "ms": round((time.time() - t0) * 1000),
            }
    except urllib.error.HTTPError as e:
        return {
            "id": label,
            "url": url,
            "ok": False,
            "status": e.code,
            "error": str(e.reason),
            "ms": round((time.time() - t0) * 1000),
        }
    except Exception as e:
        return {
            "id": label,
            "url": url,
            "ok": False,
            "status": "ERR",
            "error": str(e)[:200],
            "ms": round((time.time() - t0) * 1000),
        }


def main() -> int:
    ctx = ssl.create_default_context()
    rows = [probe(l, u, ctx) for l, u in collect_urls()]
    fails = 0
    for r in rows:
        flag = "OK" if r.get("ok") else "FAIL"
        if not r.get("ok"):
            fails += 1
        extra = ""
        if r.get("pdf_magic"):
            extra = " PDF"
        elif "pdf" in r.get("url", "").lower() and r.get("ok"):
            extra = " (no %PDF in first 8k — may be HTML gateway)"
        print(
            f"{flag}\t{r['id']}\t{r.get('status')}\t{r.get('ms')}ms\t"
            f"{r.get('content_type', r.get('error', ''))[:50]}{extra}"
        )
    print(f"\n{len(rows) - fails}/{len(rows)} reachable from this environment")
    if fails:
        print(
            "Note: shipping.nato.int / nso.nato.int often return 403 outside NATO/CDP egress; "
            "stage PDFs in S3 for NiFi. archives.nato.int may return HTML shell, not PDF bytes.",
            file=sys.stderr,
        )
    return 1 if fails else 0


if __name__ == "__main__":
    raise SystemExit(main())