import { useEffect, useState } from "react";

export type WeatherMapCell = {
  lat: number;
  lon: number;
  cloud_cover_total_pct?: number;
  wind_speed_10m_ms?: number;
  visibility_m?: number;
};

export type WeatherMapPayload = {
  source?: string;
  valid_time?: string;
  bbox?: { south: number; north: number; west: number; east: number };
  layers?: string[];
  cells?: WeatherMapCell[];
  theater_summary?: {
    cloud_cover_mean_pct?: number;
    cloud_cover_max_pct?: number;
    wind_speed_10m_p90_ms?: number;
    optical_blocked_fraction?: number;
  };
  incident_sample?: WeatherMapCell;
  weather_scoring?: { applied?: boolean; adjustments?: { coa_id: string; notes: string[] }[] };
  fallback_used?: boolean;
};

function cloudColor(pct: number): string {
  const t = Math.min(100, Math.max(0, pct)) / 100;
  const r = Math.round(40 + t * 120);
  const g = Math.round(90 + t * 60);
  const b = Math.round(140 - t * 40);
  return `rgb(${r},${g},${b})`;
}

export function NbaWeatherMapPanel({ flowUuid }: { flowUuid: string }) {
  const [data, setData] = useState<WeatherMapPayload | null>(null);
  const [source, setSource] = useState("…");

  useEffect(() => {
    let cancelled = false;
    void fetch(`/api/nba/incidents/${encodeURIComponent(flowUuid)}/weather-map`)
      .then((r) => r.json())
      .then((j) => {
        if (cancelled) return;
        if (j.ok && j.map) {
          setData(j.map as WeatherMapPayload);
          setSource(String(j.source ?? "unknown"));
        } else {
          setData(null);
          setSource("missing");
        }
      })
      .catch(() => {
        if (!cancelled) {
          setData(null);
          setSource("error");
        }
      });
    return () => {
      cancelled = true;
    };
  }, [flowUuid]);

  if (!data?.cells?.length) {
    return (
      <section className="nba-weather-map panel-body">
        <h3>Aktuelle Wetterkarte (DWD ICON)</h3>
        <p className="nba-hint">Keine Karte für diesen Lauf ({source}). NBA_WEATHER_MAP_ENABLED=1 erzeugt weather_map.json.</p>
      </section>
    );
  }

  const th = data.theater_summary;
  const cells = data.cells;
  const lats = [...new Set(cells.map((c) => c.lat))].sort((a, b) => b - a);
  const lons = [...new Set(cells.map((c) => c.lon))].sort((a, b) => a - b);

  return (
    <section className="nba-weather-map panel-body">
      <h3>Aktuelle Wetterkarte (DWD ICON)</h3>
      <p className="nba-hint">
        Quelle: {data.source ?? "ICON"} · {data.valid_time ?? "—"} · Daten: {source}
        {data.fallback_used ? " · Fixture-Fallback" : ""}
      </p>
      {th ? (
        <dl className="nba-meta nba-weather-summary">
          <dt>Theater Ø Bewölkung</dt>
          <dd>{th.cloud_cover_mean_pct?.toFixed(0) ?? "—"} %</dd>
          <dt>Wind p90 (10 m)</dt>
          <dd>{th.wind_speed_10m_p90_ms?.toFixed(1) ?? "—"} m/s</dd>
          <dt>Optik blockiert (Raster)</dt>
          <dd>{((th.optical_blocked_fraction ?? 0) * 100).toFixed(0)} %</dd>
        </dl>
      ) : null}
      <div className="nba-weather-grid" role="img" aria-label="ICON Bewölkungsraster Ostsee">
        {lats.map((lat) => (
          <div key={lat} className="nba-weather-row">
            {lons.map((lon) => {
              const cell = cells.find((c) => c.lat === lat && c.lon === lon);
              const cc = cell?.cloud_cover_total_pct ?? 0;
              return (
                <span
                  key={`${lat}-${lon}`}
                  className="nba-weather-cell"
                  style={{ background: cloudColor(cc) }}
                  title={`${lat.toFixed(2)}°N ${lon.toFixed(2)}°E · Wolken ${cc}% · Wind ${cell?.wind_speed_10m_ms ?? "—"} m/s`}
                />
              );
            })}
          </div>
        ))}
      </div>
      <p className="nba-hint">Farbcodierung: Gesamtbewölkung ICON · fließt in COA-Gates und weather_scoring ein.</p>
    </section>
  );
}