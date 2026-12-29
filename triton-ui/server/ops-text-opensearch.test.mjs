import test from "node:test";
import assert from "node:assert/strict";
import { mapOpsDocToSocmintRow } from "./ops-text-opensearch.js";

test("mapOpsDocToSocmintRow maps CSS ingest shape to SOCMINT row", () => {
  const row = mapOpsDocToSocmintRow(
    {
      source_type: "socmint",
      document_id: "socmint-abc",
      text: "Ship sighted near Bornholm",
      message_timestamp: "2025-12-01T12:00:00Z",
      latitude: 55.1,
      longitude: 15.2,
      user_username: "naval_watch",
      platform: "x",
      trust_tag: "SENSOR_CORROBORATED",
      disinformation_flag: false,
      security_level: 1,
    },
    "socmint-abc"
  );
  assert.equal(row.tweet, "Ship sighted near Bornholm");
  assert.equal(row.user_username, "naval_watch");
  assert.equal(row.ts, "2025-12-01T12:00:00Z");
  assert.equal(row.security_level, 1);
});

test("mapOpsDocToSocmintRow rejects missing geo", () => {
  assert.equal(mapOpsDocToSocmintRow({ text: "x" }, "id"), null);
});