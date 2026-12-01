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