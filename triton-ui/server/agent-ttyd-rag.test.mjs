import test from "node:test";
import assert from "node:assert/strict";

import { ragCorpusStats, searchTtydRag } from "./agent-ttyd-rag.js";

test("rag search returns hits for NCAGS/OPSEC vocabulary", async () => {
  const out = await searchTtydRag("OPSEC AIS maritime EMCON NCAGS", { limit: 5 });
  assert.equal(out.ok, true);
  assert.ok(out.hits.length >= 1);
  assert.ok(out.hits.some((h) => h.source_id?.includes("BR-OPSEC") || h.text.toLowerCase().includes("ais")));
});

test("rag corpus stats exposes local chunk count", () => {
  const stats = ragCorpusStats();
  assert.ok(stats.local_chunk_count > 10);
});