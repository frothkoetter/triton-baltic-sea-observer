import assert from "node:assert/strict";
import http from "node:http";
import test from "node:test";
import { loadCurrentWeatherMap } from "./nba-weather.js";

function startMockServer() {
  return new Promise((resolve) => {
    const server = http.createServer((req, res) => {
      if (req.url?.startsWith("/v1/dwd-icon/map")) {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            source: "mock",
            valid_time: "2026-11-15T22:00:00Z",
            cells: [{ lat: 55, lon: 17, cloud_cover_total_pct: 81, wind_speed_10m_ms: 8.5 }],
          })
        );
        return;
      }
      res.writeHead(404);
      res.end();
    });
    server.listen(0, "127.0.0.1", () => {
      const port = server.address().port;
      resolve({ server, baseUrl: `http://127.0.0.1:${port}` });
    });
  });
}

test("loadCurrentWeatherMap uses live DWD base URL", async () => {
  const { server, baseUrl } = await startMockServer();
  const prev = process.env.NBA_DWD_ICON_BASE_URL;
  process.env.NBA_DWD_ICON_BASE_URL = baseUrl;
  try {
    const result = await loadCurrentWeatherMap(55, 17);
    assert.equal(result.ok, true);
    assert.equal(result.source, "dwd-icon-live");
    assert.equal(result.map.cells[0].cloud_cover_total_pct, 81);
  } finally {
    if (prev === undefined) delete process.env.NBA_DWD_ICON_BASE_URL;
    else process.env.NBA_DWD_ICON_BASE_URL = prev;
    await new Promise((r) => server.close(r));
  }
});

test("loadCurrentWeatherMap defaults to theater fallback without URL", async () => {
  const prev = process.env.NBA_DWD_ICON_BASE_URL;
  delete process.env.NBA_DWD_ICON_BASE_URL;
  try {
    const result = await loadCurrentWeatherMap(55, 17);
    assert.equal(result.ok, true);
    assert.equal(result.source, "theater-fallback");
    assert.ok(Array.isArray(result.map.cells));
    assert.ok(result.map.cells.length >= 200);
    assert.ok(result.map.coastal_filter?.applied);
    assert.ok(result.map.coastal_filter.cell_count < result.map.coastal_filter.cell_count_before);
    assert.ok(result.map.bbox?.east >= 25);
  } finally {
    if (prev !== undefined) process.env.NBA_DWD_ICON_BASE_URL = prev;
  }
});