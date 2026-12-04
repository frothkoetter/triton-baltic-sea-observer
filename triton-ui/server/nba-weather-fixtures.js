import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");

const THEATER_FIXTURE_PATH = path.join(
  REPO_ROOT,
  "cai-workbench/next-best-action/data/env_fixtures/baltic_weather_map_theater.json"
);

/** Default Lagebild / NBA UI weather grid (~1525 cells, ⅓° Baltic theater). */
export function loadTheaterWeatherMap() {
  if (!fs.existsSync(THEATER_FIXTURE_PATH)) return null;
  try {
    return JSON.parse(fs.readFileSync(THEATER_FIXTURE_PATH, "utf8"));
  } catch {
    return null;
  }
}