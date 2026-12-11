/** DWD ICON weather map types and styling (NBA + Lagebild overlay). */

export type WeatherMapCell = {
  lat: number;
  lon: number;
  cloud_cover_total_pct?: number;
  cloud_cover_pct?: number;
  wind_speed_10m_ms?: number;
  visibility_m?: number;
  precipitation_mm_h?: number;
};

export type WeatherMapData = {
  source?: string;
  valid_time?: string;
  bbox?: { south: number; north: number; west: number; east: number };
  resolution_deg?: number;
  layers?: string[];
  cells?: WeatherMapCell[];
  theater_summary?: {
    cloud_cover_mean_pct?: number;
    cloud_cover_max_pct?: number;
    wind_speed_10m_p90_ms?: number;
    optical_blocked_fraction?: number;
  };
  incident_sample?: WeatherMapCell;
  fallback_used?: boolean;
};

export function cloudCoverPct(cell: WeatherMapCell): number {
  return Number(cell.cloud_cover_total_pct ?? cell.cloud_cover_pct ?? 0);
}

export function cloudColor(pct: number): string {
  const t = Math.min(100, Math.max(0, pct)) / 100;
  const r = Math.round(40 + t * 120);
  const g = Math.round(90 + t * 60);
  const b = Math.round(140 - t * 40);
  return `rgb(${r},${g},${b})`;
}

type MinMax = { min: number; max: number };

export type WeatherMapStats = {
  cloud: MinMax;
  wind: MinMax;
  vis: MinMax;
  precip: MinMax;
};

function finiteNumbers(values: (number | undefined)[]): number[] {
  return values.filter((v): v is number => v != null && Number.isFinite(v));
}

function minMax(values: number[], fallback = 0): MinMax {
  if (values.length === 0) return { min: fallback, max: fallback };
  return { min: Math.min(...values), max: Math.max(...values) };
}

/** Per-theater min/max so narrow ICON ranges (e.g. 52–91 % cloud) still show contrast. */
export function computeWeatherMapStats(cells: WeatherMapCell[]): WeatherMapStats {
  const cloud = cells.map((c) => cloudCoverPct(c));
  const wind = finiteNumbers(cells.map((c) => c.wind_speed_10m_ms));
  const vis = finiteNumbers(cells.map((c) => c.visibility_m));
  const precip = finiteNumbers(cells.map((c) => c.precipitation_mm_h));
  return {
    cloud: minMax(cloud, 0),
    wind: minMax(wind, 0),
    vis: minMax(vis, 10_000),
    precip: minMax(precip, 0),
  };
}

function stretch(value: number, span: MinMax): number {
  if (!Number.isFinite(value)) return 0.5;
  if (span.max <= span.min) return 0.5;
  return Math.min(1, Math.max(0, (value - span.min) / (span.max - span.min)));
}

export type WeatherCellFillStyle = {
  fillColor: string;
  fillOpacity: number;
};

function weatherCellHsl(
  cloud: number,
  wind: number,
  precip: number,
  visPoor: number
): { h: number; s: number; l: number } {
  // Hue: bright maritime cyan → slate → violet (precip) with wind/teal shift
  let h = 192 + cloud * 38 + precip * 58 + wind * 14 - visPoor * 22;
  if (h < 0) h += 360;
  if (h >= 360) h -= 360;
  const s = Math.min(0.92, 0.48 + cloud * 0.22 + wind * 0.18 + precip * 0.28 + visPoor * 0.12);
  const l = Math.min(0.62, Math.max(0.28, 0.5 - cloud * 0.14 - precip * 0.1 + wind * 0.04 - visPoor * 0.06));
  return { h, s, l };
}

/**
 * Multi-factor fill for map tiles: stretched cloud base + wind, precip, visibility.
 * Used on Lagebild overlay and NBA mini-grid.
 */
export function weatherCellFillStyle(
  cell: WeatherMapCell,
  stats: WeatherMapStats
): WeatherCellFillStyle {
  const cloud = stretch(cloudCoverPct(cell), stats.cloud);
  const wind =
    cell.wind_speed_10m_ms != null ? stretch(cell.wind_speed_10m_ms, stats.wind) : 0;
  const visPoor =
    cell.visibility_m != null ? 1 - stretch(cell.visibility_m, stats.vis) : 0;
  const precip =
    cell.precipitation_mm_h != null ? stretch(cell.precipitation_mm_h, stats.precip) : 0;

  const { h, s, l } = weatherCellHsl(cloud, wind, precip, visPoor);
  const fillColor = `hsl(${h.toFixed(1)} ${(s * 100).toFixed(1)}% ${(l * 100).toFixed(1)}%)`;
  const interest = cloud * 0.28 + wind * 0.26 + precip * 0.3 + visPoor * 0.16;
  const fillOpacity = 0.22 + interest * 0.48;
  return { fillColor, fillOpacity };
}

/** Leaflet bounds [[south, west], [north, east]] for a grid cell center. */
export function weatherCellLeafletBounds(
  lat: number,
  lon: number,
  resolutionDeg = 0.2
): [[number, number], [number, number]] {
  const h = resolutionDeg / 2;
  return [
    [lat - h, lon - h],
    [lat + h, lon + h],
  ];
}