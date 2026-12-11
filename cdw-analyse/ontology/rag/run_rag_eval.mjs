#!/usr/bin/env node
/**
 * Run ttyd-rag-citations eval against GET /api/agents/ttyd/rag/search
 */
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const EVAL_FILE = path.join(__dirname, "evals", "ttyd-rag-citations.json");

function parseArgs() {
  const base =
    process.argv.find((a) => a.startsWith("--base="))?.slice(7) ||
    process.env.TTYD_API_BASE ||
    "http://localhost:3001";
  return { base: base.replace(/\/$/, "") };
}

async function search(base, q) {
  const url = `${base}/api/agents/ttyd/rag/search?q=${encodeURIComponent(q)}&limit=8`;
  const res = await fetch(url);
  const body = await res.json();
  if (!res.ok) throw new Error(body.error || res.statusText);
  return body;
}

async function main() {
  const { base } = parseArgs();
  const spec = JSON.parse(fs.readFileSync(EVAL_FILE, "utf8"));
  let failed = 0;

  for (const c of spec.cases) {
    const q = c.query_en || c.query_de;
    const out = await search(base, q);
    const hits = out.hits ?? [];
    const ids = new Set(hits.map((h) => h.source_id));
    const expected = c.expected_source_ids ?? [];
    const matchAny = c.match_any_source !== false;
    const ok =
      hits.length >= (c.min_hits ?? 1) &&
      (matchAny
        ? expected.some((e) => [...ids].some((id) => id === e || id?.startsWith(e)))
        : expected.every((e) => ids.has(e)));

    if (!ok) {
      failed += 1;
      console.error(`FAIL ${c.id}: hits=${hits.length} sources=${[...ids].join(",")} expected=${expected.join("|")}`);
    } else {
      console.log(`PASS ${c.id} (${out.retrieval_mode ?? "?"})`);
    }
  }

  if (failed) {
    process.exitCode = 1;
    console.error(`${failed} failed / ${spec.cases.length} cases`);
  } else {
    console.log(`All ${spec.cases.length} cases passed (${base})`);
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});