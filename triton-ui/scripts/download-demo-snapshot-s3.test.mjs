import assert from "node:assert/strict";
import test from "node:test";
import { filterRowsByRecency, parseTimestampMs, rowTimestampMs } from "./download-demo-snapshot-s3.mjs";

test("rowTimestampMs prefers ingested_at", () => {
  const ref = Date.parse("2026-12-09T12:00:00Z");
  const rows = [
    { hadoop_file_url: "s3://b/k1.las", ingested_at: "2026-12-09T11:30:00Z" },
    { hadoop_file_url: "s3://b/k2.las", ingested_at: "2026-12-09T08:00:00Z" },
  ];
  const filtered = filterRowsByRecency(rows, ref, 2);
  assert.equal(filtered.length, 1);
  assert.equal(filtered[0].hadoop_file_url, "s3://b/k1.las");
});

test("filterRowsByRecency sitrep timestamp", () => {
  const ref = parseTimestampMs("2026-12-09T14:00:00+01:00");
  const rows = [{ pdf: "a.pdf", timestamp: "2026-12-09T13:30:00+01:00" }];
  assert.equal(filterRowsByRecency(rows, ref, 2).length, 1);
  assert.equal(filterRowsByRecency(rows, ref, 0.25).length, 0);
});

test("rowTimestampMs returns null for empty row", () => {
  assert.equal(rowTimestampMs({}), null);
});