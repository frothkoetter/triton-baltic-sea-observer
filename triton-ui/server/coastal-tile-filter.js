/**
 * Keep Bing zoom-11 quadkey tiles on water or coastal belt; drop inland cells.
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { quadkeyBounds } from "./bing-quadkey.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, "../..");

const BALTIC_LON = [9.0, 32.0];
const BALTIC_LAT = [53.2, 66.2];
const COAST_BAND_KM = Number(process.env.SOCMINT_COAST_BAND_KM || 22);

/** Rough inland boxes (centroid inside → drop unless on coast band). */
const INLAND_EXCLUSION = [
  { west: 14.0, east: 31.0, south: 60.8, north: 66.2 },
  { west: 9.0, east: 17.5, south: 57.4, north: 66.0 },
  { west: 9.0, east: 12.9, south: 53.2, north: 54.9 },
  { west: 21.5, east: 32.0, south: 53.2, north: 55.9 },
  { west: 26.0, east: 32.0, south: 55.9, north: 58.6 },
];

let seaRings = null;
let coastSegments = null;

function dataPath(name) {
  if (process.env.TRITON_BALTIC_GEOJSON_DIR) {
    return path.join(process.env.TRITON_BALTIC_GEOJSON_DIR, name);
  }
  if (name === "baltic_sea_maritime.geojson") {
    return path.join(__dirname, "data", name);
  }
  return path.join(
    REPO_ROOT,
    "cai-workbench/situation-awareness/data",
    name
  );
}

function inBalticExtent(lon, lat) {
  return (
    lon >= BALTIC_LON[0] &&
    lon <= BALTIC_LON[1] &&
    lat >= BALTIC_LAT[0] &&
    lat <= BALTIC_LAT[1]
  );
}

function segmentInBaltic(a, b) {
  const midLon = (a[0] + b[0]) / 2;
  const midLat = (a[1] + b[1]) / 2;
  return (
    inBalticExtent(a[0], a[1]) ||
    inBalticExtent(b[0], b[1]) ||
    inBalticExtent(midLon, midLat)
  );
}

function loadGeo() {
  if (seaRings && coastSegments) return;

  const seaRaw = JSON.parse(
    fs.readFileSync(dataPath("baltic_sea_maritime.geojson"), "utf8")
  );
  seaRings = [];
  for (const f of seaRaw.features || []) {
    const g = f.geometry;
    if (g?.type === "Polygon") seaRings.push(g.coordinates[0]);
    else if (g?.type === "MultiPolygon") {
      for (const poly of g.coordinates) seaRings.push(poly[0]);
    }
  }

  const coastRaw = JSON.parse(
    fs.readFileSync(dataPath("baltic_coast_simplified.geojson"), "utf8")
  );
  coastSegments = [];
  for (const f of coastRaw.features || []) {
    const g = f.geometry;
    if (!g) continue;
    const add = (p0, p1) => {
      if (segmentInBaltic(p0, p1)) coastSegments.push([p0, p1]);
    };
    if (g.type === "LineString") {
      const pts = g.coordinates;
      for (let i = 1; i < pts.length; i++) add(pts[i - 1], pts[i]);
    } else if (g.type === "MultiLineString") {
      for (const line of g.coordinates) {
        for (let i = 1; i < line.length; i++) add(line[i - 1], line[i]);
      }
    }
  }
}

function pointInRing(lon, lat, ring) {
  let inside = false;
  for (let i = 0, j = ring.length - 1; i < ring.length; j = i++) {
    const [xi, yi] = ring[i];
    const [xj, yj] = ring[j];
    const intersect =
      yi > lat !== yj > lat &&
      lon < ((xj - xi) * (lat - yi)) / (yj - yi + 0.0) + xi;
    if (intersect) inside = !inside;
  }
  return inside;
}

function pointInSea(lon, lat) {
  loadGeo();
  return seaRings.some((ring) => pointInRing(lon, lat, ring));
}

function inInlandBox(lon, lat) {
  return INLAND_EXCLUSION.some(
    (b) =>
      lon >= b.west &&
      lon <= b.east &&
      lat >= b.south &&
      lat <= b.north
  );
}

function haversineKm(lon1, lat1, lon2, lat2) {
  const R = 6371;
  const dLat = ((lat2 - lat1) * Math.PI) / 180;
  const dLon = ((lon2 - lon1) * Math.PI) / 180;
  const a =
    Math.sin(dLat / 2) ** 2 +
    Math.cos((lat1 * Math.PI) / 180) *
      Math.cos((lat2 * Math.PI) / 180) *
      Math.sin(dLon / 2) ** 2;
  return 2 * R * Math.asin(Math.sqrt(a));
}

function distPointSegmentKm(lon, lat, a, b) {
  const [lon1, lat1] = a;
  const [lon2, lat2] = b;
  const dx = lon2 - lon1;
  const dy = lat2 - lat1;
  if (dx === 0 && dy === 0) {
    return haversineKm(lon, lat, lon1, lat1);
  }
  let t =
    ((lon - lon1) * dx + (lat - lat1) * dy) / (dx * dx + dy * dy);
  t = Math.max(0, Math.min(1, t));
  const lonP = lon1 + t * dx;
  const latP = lat1 + t * dy;
  return haversineKm(lon, lat, lonP, latP);
}

function distanceToCoastKm(lon, lat) {
  loadGeo();
  let best = Infinity;
  for (const [a, b] of coastSegments) {
    const d = distPointSegmentKm(lon, lat, a, b);
    if (d < best) best = d;
  }
  return best;
}

function samplePointsForQuadkey(quadkey) {
  const b = quadkeyBounds(quadkey);
  const midLat = (b.north + b.south) / 2;
  const midLon = (b.east + b.west) / 2;
  return [
    [midLon, midLat],
    [b.west, b.south],
    [b.east, b.south],
    [b.west, b.north],
    [b.east, b.north],
  ];
}

/** @param {[number, number][]} points [lon, lat] samples (center first) */
function evaluateMaritimePoints(points) {
  if (!points?.length) return false;
  const [cLon, cLat] = points[0];
  if (!inBalticExtent(cLon, cLat)) return false;

  const nearCoast = points.some(
    ([lon, lat]) => distanceToCoastKm(lon, lat) <= COAST_BAND_KM
  );
  if (inInlandBox(cLon, cLat)) return nearCoast;

  const onSea = points.some(([lon, lat]) => pointInSea(lon, lat));
  if (onSea) return true;
  if (nearCoast) return true;

  return false;
}

/** @param {string} quadkey */
export function isMaritimeCoastalQuadkey(quadkey) {
  const qk = String(quadkey || "").trim();
  if (!qk) return false;
  try {
    loadGeo();
    return evaluateMaritimePoints(samplePointsForQuadkey(qk));
  } catch {
    return false;
  }
}

/**
 * DWD ICON / theater grid cell (lat/lon center + resolution).
 * @param {number} lat
 * @param {number} lon
 * @param {number} [resolutionDeg]
 */
export function isMaritimeCoastalWeatherCell(lat, lon, resolutionDeg = 1 / 3) {
  try {
    loadGeo();
    const latN = Number(lat);
    const lonN = Number(lon);
    if (!Number.isFinite(latN) || !Number.isFinite(lonN)) return false;
    const res = Number(resolutionDeg);
    const half = (Number.isFinite(res) && res > 0 ? res : 1 / 3) / 2;
    const points = [
      [lonN, latN],
      [lonN - half, latN - half],
      [lonN + half, latN - half],
      [lonN - half, latN + half],
      [lonN + half, latN + half],
    ];
    return evaluateMaritimePoints(points);
  } catch {
    return false;
  }
}

/** Keep coastal band + open Baltic cells; drop pure inland theater grid. */
export function filterWeatherMap(map) {
  if (!map || typeof map !== "object" || !Array.isArray(map.cells)) {
    return map;
  }
  const res = Number(map.resolution_deg);
  const resolutionDeg = Number.isFinite(res) && res > 0 ? res : 1 / 3;
  const before = map.cells.length;
  const cells = map.cells.filter((c) =>
    isMaritimeCoastalWeatherCell(c.lat, c.lon, resolutionDeg)
  );
  return {
    ...map,
    cells,
    coastal_filter: {
      applied: true,
      coast_band_km: COAST_BAND_KM,
      cell_count_before: before,
      cell_count: cells.length,
    },
  };
}

export function filterCoastalTileRows(rows, quadkeyField = "quadkey") {
  if (!Array.isArray(rows)) return [];
  return rows.filter((row) => {
    const qk = row?.[quadkeyField] ?? row?.Quadkey;
    return isMaritimeCoastalQuadkey(String(qk ?? ""));
  });
}