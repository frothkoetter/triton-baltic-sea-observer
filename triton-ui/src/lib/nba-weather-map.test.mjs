import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";

test("stretched theater stats yield distinct tile colors on fixture band", async () => {
  const { computeWeatherMapStats, weatherCellFillStyle } = await import("./nba-weather-map.ts");
  const fixturePath = path.join(
    process.cwd(),
    "..",
    "cai-workbench/next-best-action/data/env_fixtures/baltic_weather_map_theater.json"
  );
  const map = JSON.parse(fs.readFileSync(fixturePath, "utf8"));
  const cells = map.cells;
  const stats = computeWeatherMapStats(cells);
  assert.ok(stats.cloud.max > stats.cloud.min, "cloud span for stretch");

  const colors = new Set();
  for (const cell of cells) {
    colors.add(weatherCellFillStyle(cell, stats).fillColor);
  }
  const combos = new Set(
    cells.map((c) =>
      [
        c.cloud_cover_total_pct ?? c.cloud_cover_pct,
        c.wind_speed_10m_ms,
        c.visibility_m,
        c.precipitation_mm_h,
      ].join("|")
    )
  );
  assert.ok(
    colors.size >= combos.size,
    `fills (${colors.size}) should cover data combos (${combos.size})`
  );
  assert.ok(colors.size > 15, `expected more than cloud-only banding, got ${colors.size} colors`);
});

test("weatherCellFillStyle opacity scales with weather intensity", async () => {
  const { cloudCoverPct, computeWeatherMapStats, weatherCellFillStyle } = await import(
    "./nba-weather-map.ts"
  );
  const stats = computeWeatherMapStats([
    { lat: 0, lon: 0, cloud_cover_total_pct: 10, wind_speed_10m_ms: 4 },
    { lat: 1, lon: 0, cloud_cover_total_pct: 90, wind_speed_10m_ms: 14, precipitation_mm_h: 0.5 },
  ]);
  const calm = weatherCellFillStyle(
    { lat: 0, lon: 0, cloud_cover_total_pct: 10, wind_speed_10m_ms: 4, visibility_m: 20_000 },
    stats
  );
  const rough = weatherCellFillStyle(
    {
      lat: 1,
      lon: 0,
      cloud_cover_total_pct: 90,
      wind_speed_10m_ms: 14,
      precipitation_mm_h: 0.5,
      visibility_m: 3000,
    },
    stats
  );
  assert.notEqual(calm.fillColor, rough.fillColor);
  assert.ok(rough.fillOpacity > calm.fillOpacity);
  assert.equal(cloudCoverPct({ cloud_cover_pct: 55 }), 55);
});