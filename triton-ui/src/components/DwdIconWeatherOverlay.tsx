import { useMemo } from "react";
import { Rectangle, Tooltip } from "react-leaflet";
import {
  cloudCoverPct,
  computeWeatherMapStats,
  type WeatherMapData,
  weatherCellFillStyle,
  weatherCellLeafletBounds,
} from "../lib/nba-weather-map";

type Props = {
  map: WeatherMapData | null;
  opacity?: number;
};

export function DwdIconWeatherOverlay({ map, opacity }: Props) {
  const cells = useMemo(() => {
    if (!map?.cells?.length) return [];
    const res = map.resolution_deg ?? 0.2;
    const stats = computeWeatherMapStats(map.cells);
    return map.cells.map((cell, i) => {
      const style = weatherCellFillStyle(cell, stats);
      return {
        key: `wm-${cell.lat}-${cell.lon}-${i}`,
        bounds: weatherCellLeafletBounds(cell.lat, cell.lon, res),
        cloud: cloudCoverPct(cell),
        wind: cell.wind_speed_10m_ms,
        vis: cell.visibility_m,
        precip: cell.precipitation_mm_h,
        fillColor: style.fillColor,
        fillOpacity: opacity ?? style.fillOpacity,
      };
    });
  }, [map, opacity]);

  if (!cells.length) return null;

  return (
    <>
      {cells.map((c) => (
        <Rectangle
          key={c.key}
          bounds={c.bounds}
          pathOptions={{
            color: "rgba(0,0,0,0.22)",
            weight: 0.5,
            fillColor: c.fillColor,
            fillOpacity: c.fillOpacity,
          }}
        >
          <Tooltip sticky direction="top">
            <span className="mono" style={{ fontSize: 11 }}>
              ICON Wolken {c.cloud.toFixed(0)}%
              {c.wind != null ? (
                <>
                  <br />
                  Wind 10 m: {c.wind.toFixed(1)} m/s
                </>
              ) : null}
              {c.vis != null ? (
                <>
                  <br />
                  Sicht: {(c.vis / 1000).toFixed(1)} km
                </>
              ) : null}
              {c.precip != null && c.precip > 0 ? (
                <>
                  <br />
                  Niederschlag: {c.precip.toFixed(2)} mm/h
                </>
              ) : null}
            </span>
          </Tooltip>
        </Rectangle>
      ))}
    </>
  );
}