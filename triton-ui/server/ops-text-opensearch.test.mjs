import test from "node:test";
import assert from "node:assert/strict";
import { mapOpsDocToSocmintRow } from "./ops-text-opensearch.js";
import {
  knoxAuthMode,
  knoxBearerToken,
  buildKnoxAuthHeaders,
} from "./ops-text-opensearch.auth.js";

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

test("buildKnoxAuthHeaders bearer strips Bearer prefix", () => {
  const prev = { ...process.env };
  process.env.OPENSEARCH_KNOX_URL =
    "https://gw/triton-css/cdp-proxy-token/opensearch/";
  process.env.OPENSEARCH_KNOX_TOKEN = "Bearer abc.def";
  process.env.OPENSEARCH_KNOX_AUTH = "bearer";
  delete process.env.OPENSEARCH_KNOX_USER;
  delete process.env.OPENSEARCH_KNOX_PASSWORD;
  try {
    assert.equal(knoxAuthMode(), "bearer");
    assert.equal(knoxBearerToken(), "abc.def");
    assert.equal(buildKnoxAuthHeaders().Authorization, "Bearer abc.def");
  } finally {
    for (const [k, v] of Object.entries(prev)) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
  }
});

test("knoxAuthMode prefers basic on cdp-proxy-api", () => {
  const prev = { ...process.env };
  process.env.OPENSEARCH_KNOX_URL =
    "https://gw/triton-css/cdp-proxy-api/opensearch/";
  process.env.OPENSEARCH_KNOX_USER = "u";
  process.env.OPENSEARCH_KNOX_PASSWORD = "p";
  delete process.env.OPENSEARCH_KNOX_TOKEN;
  process.env.OPENSEARCH_KNOX_AUTH = "auto";
  try {
    assert.equal(knoxAuthMode(), "basic");
    assert.match(buildKnoxAuthHeaders().Authorization, /^Basic /);
  } finally {
    for (const [k, v] of Object.entries(prev)) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
  }
});