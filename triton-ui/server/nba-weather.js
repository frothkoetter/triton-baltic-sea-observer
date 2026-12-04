import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import weatherMapSample from "./data/nba-weather-map-sample.json" with { type: "json" };

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, "../..");

function artifactsRoot() {
  if (process.env.NBA_ARTIFACTS_DIR) {
    return path.resolve(process.env.NBA_ARTIFACTS_DIR);
  }
  return path.join(REPO_ROOT, "cai-workbench/next-best-action/artifacts/nba");
}

const THEATER_FIXTURE_PATH = path.join(
  REPO_ROOT,
  "cai-workbench/next-best-action/data/env_fixtures/baltic_weather_map_theater.json"
);

function loadTheaterFallbackMap() {
  if (!fs.existsSync(THEATER_FIXTURE_PATH)) return null;
  try {
    return JSON.parse(fs.readFileSync(THEATER_FIXTURE_PATH, "utf8"));
  } catch {
    return null;
  }
}

function newestWeatherMapInArtifacts() {
  const root = artifactsRoot();
  if (!fs.existsSync(root)) return null;
  const dirs = fs
    .readdirSync(root, { withFileTypes: true })
    .filter((d) => d.isDirectory())
    .map((d) => d.name);
  let best = null;
  let bestMtime = 0;
  for (const id of dirs) {
    const file = path.join(root, id, "weather_map.json");
    if (!fs.existsSync(file)) continue;
    const st = fs.statSync(file);
    if (st.mtimeMs > bestMtime) {
      bestMtime = st.mtimeMs;
      best = file;
    }
  }
  if (!best) return null;
  try {
    return JSON.parse(fs.readFileSync(best, "utf8"));
  } catch {
    return null;
  }
}

export async function loadCurrentWeatherMap(lat = 55.0, lon = 17.0) {
  const skipArtifacts = String(process.env.NBA_WEATHER_MAP_SKIP_ARTIFACTS ?? "")
    .trim()
    .toLowerCase();
  const useArtifacts = !["1", "true", "yes", "on"].includes(skipArtifacts);

  if (useArtifacts) {
    const fromArtifacts = newestWeatherMapInArtifacts();
    if (fromArtifacts) {
      return { ok: true, source: "artifacts-latest", map: fromArtifacts };
    }
  }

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
        const map = await res.json();
        return { ok: true, source: "dwd-icon-live", map };
      }
    } catch {
      /* fall through */
    }
  }

  const theater = loadTheaterFallbackMap();
  if (theater) {
    return {
      ok: true,
      source: "theater-fallback",
      map: { ...theater, reference_point: { lat, lon } },
    };
  }

  return {
    ok: true,
    source: "sample-adlergrund",
    map: { ...weatherMapSample, reference_point: { lat, lon } },
  };
}