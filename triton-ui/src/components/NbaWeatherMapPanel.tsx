import { useEffect, useState } from "react";
import {
  cloudCoverPct,
  computeWeatherMapStats,
  type WeatherMapCell,
  type WeatherMapData,
  weatherCellFillStyle,
} from "../lib/nba-weather-map";

type WeatherMapPayload = WeatherMapData & {
  weather_scoring?: { applied?: boolean; adjustments?: { coa_id: string; notes: string[] }[] };
};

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
  const weatherStats = computeWeatherMapStats(cells);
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
              const cc = cell ? cloudCoverPct(cell) : 0;
              const fill = cell ? weatherCellFillStyle(cell, weatherStats).fillColor : "transparent";
              return (
                <span
                  key={`${lat}-${lon}`}
                  className="nba-weather-cell"
                  style={{ background: fill }}
                  title={cellTooltip(cell, lat, lon, cc)}
                />
              );
            })}
          </div>
        ))}
      </div>
      <p className="nba-hint">
        Farbcodierung: Wolken (relativ im Theater), Wind, Niederschlag, Sicht — ICON-Raster · auch Layer
        im Lagebild.
      </p>
    </section>
  );
}

function cellTooltip(cell: WeatherMapCell | undefined, lat: number, lon: number, cc: number): string {
  if (!cell) return `${lat.toFixed(2)}°N ${lon.toFixed(2)}°E`;
  return `${lat.toFixed(2)}°N ${lon.toFixed(2)}°E · Wolken ${cc}% · Wind ${cell.wind_speed_10m_ms ?? "—"} m/s`;
}