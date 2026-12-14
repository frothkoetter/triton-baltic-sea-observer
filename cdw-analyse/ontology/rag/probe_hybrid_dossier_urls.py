#!/usr/bin/env python3
"""Probe the 138-url maritime hybrid wargaming dossier (Dec 2026)."""
from __future__ import annotations

import json
import ssl
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

UA_BROWSER = "Mozilla/5.0 (Windows NT 10.0; rv:128.0) Gecko/20100101 Firefox/128.0"
UA_PROBE = "TritonHybridDossierProbe/1.0 (+URL audit)"
CATALOG = Path(__file__).resolve().parent / "hybrid_dossier_urls.json"
OUT = Path(__file__).resolve().parent / "hybrid_dossier_probe_results.json"
REPORT = Path(__file__).resolve().parents[3] / "docs" / "MARITIME_HYBRID_WARGAMING_URL_AUDIT.md"


def load_catalog() -> list[dict]:
    data = json.loads(CATALOG.read_text(encoding="utf-8"))
    return data["entries"]


def probe_one(entry: dict) -> dict:
    url = entry["url"]
    t0 = time.time()
    head = b""
    result: dict = {"nr": entry["nr"], "url": url, "claimed": entry.get("format", "")}
    for attempt, ua in enumerate((UA_PROBE, UA_BROWSER)):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": ua})
            ctx = ssl.create_default_context()
            with urllib.request.urlopen(req, context=ctx, timeout=40) as r:
                head = r.read(65536)
                cl = r.headers.get("Content-Length")
                ct = r.headers.get("Content-Type", "")
                result.update(
                    {
                        "ok": 200 <= r.status < 400,
                        "status": r.status,
                        "content_type": ct,
                        "content_length": int(cl) if cl and str(cl).isdigit() else None,
                        "bytes_read": len(head),
                        "pdf_magic": head[:4] == b"%PDF",
                        "html": head[:15].lower().find(b"<html") >= 0
                        or "text/html" in ct.lower(),
                        "ua": "browser" if attempt else "probe",
                        "ms": round((time.time() - t0) * 1000),
                    }
                )
                return result
        except urllib.error.HTTPError as e:
            result.update(
                {
                    "ok": False,
                    "status": e.code,
                    "error": str(e.reason)[:120],
                    "ua": "browser" if attempt else "probe",
                    "ms": round((time.time() - t0) * 1000),
                }
            )
            if e.code in (403, 429) and attempt == 0:
                continue
            return result
        except Exception as e:
            result.update(
                {
                    "ok": False,
                    "error": str(e)[:160],
                    "ua": "browser" if attempt else "probe",
                    "ms": round((time.time() - t0) * 1000),
                }
            )
            if attempt == 0:
                continue
            return result
    return result


def classify(r: dict, claimed: str) -> str:
    if r.get("pdf_magic"):
        return "direct_pdf"
    if r.get("ok") and r.get("html"):
        return "html_page"
    if r.get("ok") and "pdf" in (r.get("content_type") or "").lower():
        return "direct_pdf"
    if r.get("ok"):
        ct = (r.get("content_type") or "").lower()
        if "json" in ct:
            return "json_api"
        return "other_ok"
    code = r.get("status")
    if code in (403, 401):
        return "blocked"
    if code == 404:
        return "not_found"
    if code == 429:
        return "rate_limited"
    return "error"


def write_report(results: list[dict], entries: list[dict]) -> None:
    by_class: dict[str, list[dict]] = {}
    for r in results:
        ent = next(e for e in entries if e["nr"] == r["nr"])
        c = classify(r, ent.get("format", ""))
        r["access_class"] = c
        by_class.setdefault(c, []).append(r)

    lines = [
        "# Prüfbericht: Maritime Hybrid-Wargaming-Dossier (138 URLs)",
        "",
        f"**Geprüft:** {time.strftime('%Y-%m-%d %H:%M')} UTC (Cloud-Agent)  ",
        f"**Rohdaten:** [`hybrid_dossier_probe_results.json`](../cdw-analyse/ontology/rag/hybrid_dossier_probe_results.json)  ",
        f"**Katalog:** [`hybrid_dossier_urls.json`](../cdw-analyse/ontology/rag/hybrid_dossier_urls.json)  ",
        "",
        "## Kurzfassung",
        "",
    ]
    total = len(results)
    pdf_ok = len(by_class.get("direct_pdf", []))
    html_ok = len(by_class.get("html_page", []))
    blocked = len(by_class.get("blocked", [])) + len(by_class.get("rate_limited", []))
    missing = len(by_class.get("not_found", [])) + len(by_class.get("error", []))
    lines.append(f"| Metrik | Anzahl |")
    lines.append(f"|--------|--------|")
    lines.append(f"| Einträge gesamt | **{total}** |")
    lines.append(f"| **Direkt-PDF** abrufbar (Magic `%PDF` oder Content-Type) | **{pdf_ok}** |")
    lines.append(f"| HTML/Web (200, kein PDF) | **{html_ok}** |")
    lines.append(f"| Blockiert / Rate-Limit (403/429) | **{blocked}** |")
    lines.append(f"| 404 / Netzwerkfehler | **{missing}** |")
    lines.append("")
    lines.append(
        "**Hinweis:** „Direkt-PDF“ bedeutet HTTP-Download ohne Login; "
        "Scribd/ResearchGate können trotz 200 einen Login-Gate nach dem ersten Byte haben. "
        "HyDRA-Kartensätze sind laut Dossier nicht öffentlich als Druckmaterial."
    )
    lines.append("")
    lines.append("## Rollenspiel / TTX / Wargaming-Handbücher (Nr. 1–28)")
    lines.append("")
    lines.append("| Nr | Klasse | Status | PDF | Institution |")
    lines.append("|----|--------|--------|-----|-------------|")
    meta = {e["nr"]: e for e in entries}
    for r in sorted(results, key=lambda x: x["nr"]):
        if r["nr"] > 28:
            continue
        e = meta[r["nr"]]
        lines.append(
            f"| {r['nr']} | {r['access_class']} | {r.get('status', r.get('error', ''))} | "
            f"{'ja' if r.get('pdf_magic') else 'nein'} | {e.get('institution', '')[:40]} |"
        )
    lines.append("")
    lines.append("## Alle URLs – Zugriffsklasse")
    lines.append("")
    lines.append("| Nr | access_class | claimed | institution |")
    lines.append("|----|--------------|---------|-------------|")
    for r in sorted(results, key=lambda x: x["nr"]):
        e = meta[r["nr"]]
        lines.append(
            f"| {r['nr']} | {r['access_class']} | {e.get('format', '')} | {e.get('institution', '')[:35]} |"
        )
    lines.append("")
    lines.append("## Nicht als Direkt-Download verifiziert (Handlung)")
    lines.append("")
    for r in sorted(results, key=lambda x: x["nr"]):
        if r["access_class"] == "direct_pdf":
            continue
        e = meta[r["nr"]]
        lines.append(
            f"- **Nr. {r['nr']}** ({r['access_class']}): {e.get('institution', '')} — "
            f"`{r['url'][:90]}…`" if len(r["url"]) > 90 else f"- **Nr. {r['nr']}** ({r['access_class']}): {e.get('institution', '')} — `{r['url']}`"
        )
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    entries = load_catalog()
    results: list[dict] = []
    with ThreadPoolExecutor(max_workers=12) as ex:
        futs = {ex.submit(probe_one, e): e for e in entries}
        for fut in as_completed(futs):
            results.append(fut.result())
    results.sort(key=lambda x: x["nr"])
    payload = {
        "probed_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "count": len(results),
        "results": results,
    }
    OUT.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    write_report(results, entries)
    print(f"Wrote {OUT} and {REPORT}", file=sys.stderr)
    pdf = sum(1 for r in results if classify(r, "") == "direct_pdf")
    print(f"direct_pdf={pdf}/{len(results)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())