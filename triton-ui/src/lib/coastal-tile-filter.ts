/**
 * Client-side coastal tile filter (mirrors server/coastal-tile-filter.js).
 * GeoJSON loaded from /api/socmint/coast-geo when needed; prefer server-filtered feed.
 */

import { quadkeyBounds } from "./bing-quadkey";

const BALTIC_LON = [9.0, 32.0] as const;
const BALTIC_LAT = [53.2, 66.2] as const;
const COAST_BAND_KM = 18;

type Ring = [number, number][];
type Segment = [[number, number], [number, number]];

let landRings: Ring[] | null = null;
let coastSegments: Segment[] | null = null;

function inBalticExtent(lon: number, lat: number) {
  return (
    lon >= BALTIC_LON[0] &&
    lon <= BALTIC_LON[1] &&
    lat >= BALTIC_LAT[0] &&
    lat <= BALTIC_LAT[1]
  );
}

function pointInRing(lon: number, lat: number, ring: Ring) {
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

function haversineKm(lon1: number, lat1: number, lon2: number, lat2: number) {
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

function distPointSegmentKm(
  lon: number,
  lat: number,
  a: [number, number],
  b: [number, number]
) {
  const [lon1, lat1] = a;
  const [lon2, lat2] = b;
  const dx = lon2 - lon1;
  const dy = lat2 - lat1;
  if (dx === 0 && dy === 0) return haversineKm(lon, lat, lon1, lat1);
  let t = ((lon - lon1) * dx + (lat - lat1) * dy) / (dx * dx + dy * dy);
  t = Math.max(0, Math.min(1, t));
  return haversineKm(lon, lat, lon1 + t * dx, lat1 + t * dy);
}

export function initCoastalGeo(
  land: GeoJSON.FeatureCollection,
  coast: GeoJSON.FeatureCollection
) {
  landRings = [];
  for (const f of land.features || []) {
    const g = f.geometry;
    if (!g) continue;
    if (g.type === "Polygon") {
      landRings.push(g.coordinates[0] as Ring);
    } else if (g.type === "MultiPolygon") {
      for (const poly of g.coordinates) {
        landRings.push(poly[0] as Ring);
      }
    }
  }
  coastSegments = [];
  for (const f of coast.features || []) {
    const g = f.geometry;
    if (!g) continue;
    if (g.type === "LineString") {
      const pts = g.coordinates as [number, number][];
      for (let i = 1; i < pts.length; i++) {
        coastSegments.push([pts[i - 1], pts[i]]);
      }
    } else if (g.type === "MultiLineString") {
      for (const line of g.coordinates) {
        const pts = line as [number, number][];
        for (let i = 1; i < pts.length; i++) {
          coastSegments.push([pts[i - 1], pts[i]]);
        }
      }
    }
  }
}

function geoReady() {
  return Boolean(landRings?.length && coastSegments?.length);
}

function pointInLand(lon: number, lat: number) {
  if (!landRings) return false;
  return landRings.some((ring) => pointInRing(lon, lat, ring));
}

function distanceToCoastKm(lon: number, lat: number) {
  if (!coastSegments) return Infinity;
  let best = Infinity;
  for (const [a, b] of coastSegments) {
    best = Math.min(best, distPointSegmentKm(lon, lat, a, b));
  }
  return best;
}

function samplePoints(quadkey: string) {
  const b = quadkeyBounds(quadkey);
  const midLat = (b.north + b.south) / 2;
  const midLon = (b.east + b.west) / 2;
  return [
    [midLon, midLat],
    [b.west, b.south],
    [b.east, b.south],
    [b.west, b.north],
    [b.east, b.north],
  ] as [number, number][];
}

export function isMaritimeCoastalQuadkey(quadkey: string) {
  const qk = quadkey.trim();
  if (!qk || !geoReady()) return true;
  try {
    const points = samplePoints(qk);
    const [cLon, cLat] = points[0];
    if (!inBalticExtent(cLon, cLat)) return false;
    if (points.some(([lon, lat]) => !pointInLand(lon, lat))) return true;
    return points.some(([lon, lat]) => distanceToCoastKm(lon, lat) <= COAST_BAND_KM);
  } catch {
    return false;
  }
}

export function filterCoastalTiles<T extends { quadkey: string }>(rows: T[]): T[] {
  if (!geoReady()) return rows;
  return rows.filter((r) => isMaritimeCoastalQuadkey(r.quadkey));
}