import { useMemo } from "react";
import { Rectangle, Tooltip } from "react-leaflet";
import {
  cloudColor,
  cloudCoverPct,
  type WeatherMapData,
  weatherCellLeafletBounds,
} from "../lib/nba-weather-map";

type Props = {
  map: WeatherMapData | null;
  opacity?: number;
};

export function DwdIconWeatherOverlay({ map, opacity = 0.42 }: Props) {
  const cells = useMemo(() => {
    if (!map?.cells?.length) return [];
    const res = map.resolution_deg ?? 0.2;
    return map.cells.map((cell, i) => ({
      key: `wm-${cell.lat}-${cell.lon}-${i}`,
      bounds: weatherCellLeafletBounds(cell.lat, cell.lon, res),
      cloud: cloudCoverPct(cell),
      wind: cell.wind_speed_10m_ms,
      vis: cell.visibility_m,
    }));
  }, [map]);

  if (!cells.length) return null;

  return (
    <>
      {cells.map((c) => (
        <Rectangle
          key={c.key}
          bounds={c.bounds}
          pathOptions={{
            color: "rgba(0,0,0,0.15)",
            weight: 1,
            fillColor: cloudColor(c.cloud),
            fillOpacity: opacity,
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
            </span>
          </Tooltip>
        </Rectangle>
      ))}
    </>
  );
}