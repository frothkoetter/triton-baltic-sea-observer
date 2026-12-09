import { filterWeatherMap } from "./coastal-tile-filter.js";
import { loadTheaterWeatherMap } from "./nba-weather-fixtures.js";

/** @type {{ key: string; fetchedAt: number; payload: object } | null} */
let weatherCache = null;

export function weatherMapCacheTtlSec() {
  const n = Number(process.env.NBA_WEATHER_MAP_CACHE_TTL_SEC || 900);
  return Number.isFinite(n) && n >= 0 ? n : 900;
}

export function resetWeatherMapCache() {
  weatherCache = null;
}

function cacheKey(lat, lon) {
  const latR = Math.round(lat * 10) / 10;
  const lonR = Math.round(lon * 10) / 10;
  return `${latR},${lonR}`;
}

function withCacheMeta(payload, { cached, fetchedAt }) {
  return {
    ...payload,
    cached: Boolean(cached),
    fetched_at: new Date(fetchedAt).toISOString(),
    cache_ttl_sec: weatherMapCacheTtlSec(),
  };
}

async function fetchLiveWeatherMap(lat, lon) {
  const base = String(process.env.NBA_DWD_ICON_BASE_URL ?? "").trim().replace(/\/$/, "");
  const timeoutMs = Number(process.env.NBA_ENV_HTTP_TIMEOUT_MS || 8000);
  if (!base) return null;

  const iso = new Date().toISOString().replace(/\.\d{3}Z$/, "Z");
  const radius = Number(process.env.NBA_WEATHER_MAP_RADIUS_KM || 85);
  const url = `${base}/v1/dwd-icon/map?lat=${lat}&lon=${lon}&time=${encodeURIComponent(iso)}&radius_km=${radius}`;
  try {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    const res = await fetch(url, {
      headers: { Accept: "application/json" },
      signal: controller.signal,
    });
    clearTimeout(timer);
    if (res.ok) {
      const map = filterWeatherMap(await res.json());
      return { ok: true, source: "dwd-icon-live", map };
    }
  } catch {
    /* fall through */
  }
  return null;
}

async function fetchWeatherMapUncached(lat = 55.0, lon = 17.0) {
  const live = await fetchLiveWeatherMap(lat, lon);
  if (live) return live;

  const theater = loadTheaterWeatherMap();
  if (theater) {
    return {
      ok: true,
      source: "theater-fallback",
      map: filterWeatherMap({ ...theater, reference_point: { lat, lon } }),
    };
  }

  return { ok: false, source: "missing", error: "Theater weather fixture not found" };
}

/**
 * DWD ICON map for Lagebild / API. Live gateway hits are cached (default 15 min).
 */
export async function loadCurrentWeatherMap(lat = 55.0, lon = 17.0, options = {}) {
  const bypassCache = Boolean(options.bypassCache);
  const ttlMs = weatherMapCacheTtlSec() * 1000;
  const key = cacheKey(lat, lon);
  const now = Date.now();

  if (!bypassCache && ttlMs > 0 && weatherCache?.key === key && now - weatherCache.fetchedAt < ttlMs) {
    return withCacheMeta(weatherCache.payload, { cached: true, fetchedAt: weatherCache.fetchedAt });
  }

  const payload = await fetchWeatherMapUncached(lat, lon);
  if (payload.ok && ttlMs > 0) {
    weatherCache = { key, fetchedAt: now, payload };
  }
  return withCacheMeta(payload, { cached: false, fetchedAt: now });
}

export function weatherMapClientRefreshSec() {
  const n = Number(
    process.env.NBA_WEATHER_MAP_CLIENT_REFRESH_SEC ?? process.env.NBA_WEATHER_MAP_CACHE_TTL_SEC ?? 900,
  );
  return Number.isFinite(n) && n > 0 ? n : 900;
}