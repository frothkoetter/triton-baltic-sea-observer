import test from "node:test";
import assert from "node:assert/strict";
import { sanitizeForJson } from "./json-safe.js";
import { runTtydAsk } from "./agent-ttyd-pipeline.js";

test("sanitizeForJson converts BigInt in nested rows", () => {
  const out = sanitizeForJson({ rows: [{ n: BigInt(99) }] });
  assert.equal(typeof out.rows[0].n, "number");
  assert.equal(out.rows[0].n, 99);
});

test("ttyd ask serializes outlier golden with BigInt warehouse rows", async () => {
  const mock = async () => ({
    ok: true,
    rows: [{ label: "Rendezvous", n: BigInt(12) }],
    columns: ["label", "n"],
    source: "trino",
  });
  const out = await runTtydAsk({ text: "Vessel outlier Verteilung", queryWarehouse: mock });
  assert.doesNotThrow(() => JSON.stringify(out));
  assert.equal(out.agents?.sql_executor?.row_count, 1);
});