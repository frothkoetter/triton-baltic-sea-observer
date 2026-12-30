import test from "node:test";
import assert from "node:assert/strict";
import {
  buildSocmintKnnSearchBody,
  buildSocmintIndexFilters,
  computeSocmintKnnK,
  mapOpsDocToSocmintRow,
} from "./ops-text-opensearch.js";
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

test("buildSocmintKnnSearchBody wraps 768 knn with socmint filters", () => {
  const vec = Array.from({ length: 768 }, (_, i) => i / 768);
  const body = buildSocmintKnnSearchBody({
    vector: vec,
    size: 20,
    trustTag: "SENSOR_CORROBORATED",
    platform: "x",
  });
  assert.equal(body.size, 20);
  assert.equal(body.query.bool.filter.length, 3);
  assert.equal(buildSocmintIndexFilters({}).length, 1);
  assert.equal(body.query.bool.must[0].knn.vector_embedding.vector.length, 768);
  assert.ok(body.query.bool.must[0].knn.vector_embedding.k >= 20);
});

test("computeSocmintKnnK honors OPENSEARCH_KNN_DLS_K_FACTOR", () => {
  const prev = process.env.OPENSEARCH_KNN_DLS_K_FACTOR;
  try {
    assert.equal(computeSocmintKnnK(20, 0), 20);
    process.env.OPENSEARCH_KNN_DLS_K_FACTOR = "3";
    assert.equal(computeSocmintKnnK(20, 0), 60);
    assert.equal(computeSocmintKnnK(20, 10), 90);
  } finally {
    if (prev === undefined) delete process.env.OPENSEARCH_KNN_DLS_K_FACTOR;
    else process.env.OPENSEARCH_KNN_DLS_K_FACTOR = prev;
  }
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