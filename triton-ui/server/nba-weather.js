import { filterWeatherMap } from "./coastal-tile-filter.js";
import { loadTheaterWeatherMap } from "./nba-weather-fixtures.js";

export async function loadCurrentWeatherMap(lat = 55.0, lon = 17.0) {
  const base = String(process.env.NBA_DWD_ICON_BASE_URL ?? "").trim().replace(/\/$/, "");
  const timeoutMs = Number(process.env.NBA_ENV_HTTP_TIMEOUT_MS || 8000);
  if (base) {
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
  }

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