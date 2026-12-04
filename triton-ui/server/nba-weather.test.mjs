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
  const prevSkip = process.env.NBA_WEATHER_MAP_SKIP_ARTIFACTS;
  process.env.NBA_DWD_ICON_BASE_URL = baseUrl;
  process.env.NBA_WEATHER_MAP_SKIP_ARTIFACTS = "1";
  try {
    const result = await loadCurrentWeatherMap(55, 17);
    assert.equal(result.ok, true);
    assert.equal(result.source, "dwd-icon-live");
    assert.equal(result.map.cells[0].cloud_cover_total_pct, 81);
  } finally {
    if (prev === undefined) delete process.env.NBA_DWD_ICON_BASE_URL;
    else process.env.NBA_DWD_ICON_BASE_URL = prev;
    if (prevSkip === undefined) delete process.env.NBA_WEATHER_MAP_SKIP_ARTIFACTS;
    else process.env.NBA_WEATHER_MAP_SKIP_ARTIFACTS = prevSkip;
    await new Promise((r) => server.close(r));
  }
});

test("loadCurrentWeatherMap theater fallback without URL", async () => {
  const prevUrl = process.env.NBA_DWD_ICON_BASE_URL;
  const prevSkip = process.env.NBA_WEATHER_MAP_SKIP_ARTIFACTS;
  delete process.env.NBA_DWD_ICON_BASE_URL;
  process.env.NBA_WEATHER_MAP_SKIP_ARTIFACTS = "1";
  try {
    const result = await loadCurrentWeatherMap(55, 17);
    assert.equal(result.ok, true);
    assert.equal(result.source, "theater-fallback");
    assert.ok(Array.isArray(result.map.cells));
    assert.ok(result.map.cells.length >= 100);
    assert.ok(result.map.bbox?.east >= 25);
  } finally {
    if (prevUrl === undefined) delete process.env.NBA_DWD_ICON_BASE_URL;
    else process.env.NBA_DWD_ICON_BASE_URL = prevUrl;
    if (prevSkip === undefined) delete process.env.NBA_WEATHER_MAP_SKIP_ARTIFACTS;
    else process.env.NBA_WEATHER_MAP_SKIP_ARTIFACTS = prevSkip;
  }
});