import assert from "node:assert/strict";
import test from "node:test";
import {
  loadCurrentWeatherMap,
  resetWeatherMapCache,
  weatherMapCacheTtlSec,
} from "./nba-weather.js";

test("weather map caches successful theater fallback", async () => {
  const prevTtl = process.env.NBA_WEATHER_MAP_CACHE_TTL_SEC;
  const prevBase = process.env.NBA_DWD_ICON_BASE_URL;
  process.env.NBA_WEATHER_MAP_CACHE_TTL_SEC = "900";
  delete process.env.NBA_DWD_ICON_BASE_URL;
  resetWeatherMapCache();

  const a = await loadCurrentWeatherMap(55.0, 17.0);
  const b = await loadCurrentWeatherMap(55.0, 17.0);
  assert.equal(a.ok, true);
  assert.equal(a.cached, false);
  assert.equal(b.cached, true);
  assert.equal(b.map, a.map);

  const c = await loadCurrentWeatherMap(55.0, 17.0, { bypassCache: true });
  assert.equal(c.cached, false);

  if (prevTtl !== undefined) process.env.NBA_WEATHER_MAP_CACHE_TTL_SEC = prevTtl;
  else delete process.env.NBA_WEATHER_MAP_CACHE_TTL_SEC;
  if (prevBase !== undefined) process.env.NBA_DWD_ICON_BASE_URL = prevBase;
  resetWeatherMapCache();
});

test("weatherMapCacheTtlSec default 900", () => {
  assert.equal(weatherMapCacheTtlSec(), 900);
});