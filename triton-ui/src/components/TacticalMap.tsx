import { Fragment, useMemo } from "react";
import L from "leaflet";
import { CircleMarker, MapContainer, Polygon, Polyline, Tooltip } from "react-leaflet";
import type { AisRow } from "../pages/Lagebild";
import {
  buildOstseeInfraMapLines,
  type OstseeInfraRow,
  type OstseePipelineRow,
} from "../lib/ostsee-infra-map";
import { wktToPolygonRings, type LatLng } from "../lib/wkt-geo";
import { BasemapTileLayer } from "./BasemapTileLayer";
import { DwdIconWeatherOverlay } from "./DwdIconWeatherOverlay";
import { GpsJammerGeohashLayer } from "./GpsJammerGeohashLayer";
import { MapInvalidateSize } from "./MapInvalidateSize";
import type { WeatherMapData } from "../lib/nba-weather-map";
import { aisAffiliation } from "../lib/app6-surface-symbols";
import type { LagebildLegendLayers } from "../lib/nato-app6";
import { App6SymbologyLegend } from "./App6SymbologyLegend";
import { resolveUnitClassSidc, sidcForAisShip } from "../lib/app6-milsymbol";
import { App6SurfaceMarker } from "./App6SurfaceMarker";
import type { LidarScan } from "../lib/lidar";
import type { TrackKind } from "../lib/position-tracks";
import { positionTrackId } from "../lib/position-tracks";
import { lidarMarkerColor, scanKey } from "../lib/lidar";
import { LidarScanTooltip } from "./LidarScanTooltip";

export type ObservationArea = {
  area_id: string;
  center_latitude: number;
  center_longitude: number;
  polygon?: string | null;
  country?: string;
  area_type?: string;
  tier?: string;
  source?: string;
};

function areaStyle(area: ObservationArea): { color: string; fillColor: string } {
  const firing = (area.area_type ?? "").toLowerCase().includes("firing");
  return firing
    ? { color: "#E65100", fillColor: "#FF6F00" }
    : { color: "#1565C0", fillColor: "#42A5F5" };
}

export type { OstseeInfraRow, OstseePipelineRow } from "../lib/ostsee-infra-map";

export type FleetPosition = {
  mmsi: string;
  latitude: number;
  longitude: number;
  unit_name?: string;
  unit_class?: string;
  speed?: number;
  course?: number;
  status?: string;
  operational_status?: string;
  home_base?: string;
  vessel_category?: string;
  event_timestamp?: string;
};

export type NbaIncidentMarker = {
  flow_uuid: string;
  latitude: number;
  longitude: number;
  priority?: string;
  theatre?: string;
  alert_type?: string;
  best_coa_id?: string | null;
  status?: string;
};

export type OutlierRow = {
  mmsi: number;
  latitude: number;
  longitude: number;
  event_timestamp?: string;
  outlier_type?: string;
  reason?: string;
  severity_level?: number;
  speed?: number;
  harbour_name?: string;
};

export type GpsJammerMapEvent = {
  geohash: string;
  latitude: number;
  longitude: number;
  event_timestamp?: string;
  adsb_nic?: number | null;
  signal_integrity?: number | null;
  jamming_indicator?: boolean;
  reason?: string;
  harbour_name?: string;
};

type Props = {
  ships: AisRow[];
  areas: ObservationArea[];
  infrastruktur: OstseeInfraRow[];
  pipelines: OstseePipelineRow[];
  outliers: OutlierRow[];
  gpsJammerEvents?: GpsJammerMapEvent[];
  showGpsJammer?: boolean;
  germanFleet: FleetPosition[];
  russianFleet: FleetPosition[];
  nbaIncidents?: NbaIncidentMarker[];
  showNba?: boolean;
  onNbaIncidentClick?: (flowUuid: string) => void;
  showSanctions: boolean;
  showAreas: boolean;
  showInfrastructure: boolean;
  weatherMap?: WeatherMapData | null;
  showWeatherMap?: boolean;
  lidarScans?: LidarScan[];
  showLidar?: boolean;
  onLidarScanClick?: (scan: LidarScan) => void;
  /** Up to two route-bearing objects (AIS, Blue, Red) — opens 24h track panel. */
  onRouteVesselClick?: (pick: { kind: TrackKind; mmsi: string; label: string }) => void;
  routeTrackHighlightIds?: ReadonlySet<string>;
  maxRoutePicks?: number;
  /** APP-6-inspired surface frames for fleets & AIS (training). */
  useApp6VesselSymbols?: boolean;
  /** Compact bottom-right map legend (Lagebild); when set, infra legend is merged here. */
  lagebildLegendLayers?: LagebildLegendLayers;
};

export function TacticalMap({
  ships,
  areas,
  infrastruktur,
  pipelines,
  outliers,
  gpsJammerEvents = [],
  showGpsJammer = false,
  germanFleet,
  russianFleet,
  nbaIncidents = [],
  showNba = false,
  onNbaIncidentClick,
  showSanctions,
  showAreas,
  showInfrastructure,
  weatherMap = null,
  showWeatherMap = false,
  lidarScans = [],
  showLidar = false,
  onLidarScanClick,
  onRouteVesselClick,
  routeTrackHighlightIds,
  maxRoutePicks = 5,
  useApp6VesselSymbols = true,
  lagebildLegendLayers,
}: Props) {
  const center: [number, number] = [55.5, 17.5];
  const routePickable = Boolean(onRouteVesselClick);
  const routePickHint = `Klick — 24h-Route (max. ${maxRoutePicks})`;

  function routeClickHandlers(kind: TrackKind, mmsi: string, label: string): L.LeafletEventHandlerFnMap | undefined {
    if (!onRouteVesselClick) return undefined;
    return {
      click: () => onRouteVesselClick({ kind, mmsi: String(mmsi), label }),
    };
  }

  function routeSelected(kind: TrackKind, mmsi: string): boolean {
    return routeTrackHighlightIds?.has(positionTrackId(kind, mmsi)) ?? false;
  }

  const areaPolygons = useMemo(() => {
    return areas.map((a) => ({
      id: a.area_id,
      center: [a.center_latitude, a.center_longitude] as LatLng,
      rings: a.polygon ? wktToPolygonRings(a.polygon) : [],
    }));
  }, [areas]);

  const infraLines = useMemo(() => {
    if (!showInfrastructure) return [];
    return buildOstseeInfraMapLines(infrastruktur, pipelines);
  }, [infrastruktur, pipelines, showInfrastructure]);

  const wxSummary = weatherMap?.theater_summary;

  return (
    <div className={`map-wrap${routePickable ? " map-wrap--route-pick" : ""}`}>
      {showWeatherMap && wxSummary ? (
        <div className="map-weather-legend" role="status">
          DWD ICON · Kachelfarbe: Wolken (Theater-Spanne), Wind, Niederschlag, Sicht · Ø Wolken{" "}
          {wxSummary.cloud_cover_mean_pct?.toFixed(0) ?? "—"}% · Wind p90{" "}
          {wxSummary.wind_speed_10m_p90_ms?.toFixed(1) ?? "—"} m/s
          {weatherMap?.valid_time ? (
            <span className="mono"> · {weatherMap.valid_time}</span>
          ) : null}
        </div>
      ) : null}
      {lagebildLegendLayers ? (
        <App6SymbologyLegend overlay mini layers={lagebildLegendLayers} />
      ) : (
        <div className="map-app6-badge mono" aria-hidden>
          APP-6
        </div>
      )}
      <MapContainer center={center} zoom={6} style={{ height: "100%", width: "100%" }}>
        <BasemapTileLayer />
        <MapInvalidateSize />

        {showWeatherMap ? <DwdIconWeatherOverlay map={weatherMap} /> : null}

        {showAreas &&
          areaPolygons.map((a) => {
            const meta = areas.find((x) => x.area_id === a.id);
            const style = meta ? areaStyle(meta) : { color: "#E65100", fillColor: "#FF6F00" };
            return a.rings.length > 0 ? (
              <Fragment key={`poly-${a.id}`}>
                <Polygon
                  positions={a.rings}
                  pathOptions={{
                    color: style.color,
                    fillColor: style.fillColor,
                    fillOpacity: 0.14,
                    weight: 2,
                  }}
                >
                  <Tooltip sticky>
                    <span className="mono">
                      <strong>{a.id}</strong>
                      {meta?.area_type ? (
                        <>
                          <br />
                          {meta.country ?? "—"} · {meta.area_type}
                        </>
                      ) : null}
                      <br />
                      EMODnet Tier A
                    </span>
                  </Tooltip>
                </Polygon>
              </Fragment>
            ) : null;
          })}

        {showInfrastructure &&
          infraLines.map((item) =>
            item.lines.map((positions, idx) => (
              <Polyline
                key={`${item.key}-${idx}`}
                positions={positions}
                pathOptions={item.style}
              >
                {idx === 0 && (
                  <Tooltip sticky>
                    <span className="mono">
                      <strong>{item.label}</strong>
                      <br />
                      {item.meta}
                    </span>
                  </Tooltip>
                )}
              </Polyline>
            ))
          )}

        {showAreas &&
          areas.map((a) => {
            const style = areaStyle(a);
            return (
              <CircleMarker
                key={a.area_id}
                center={[a.center_latitude, a.center_longitude]}
                radius={7}
                pathOptions={{
                  color: style.color,
                  fillOpacity: 0.25,
                  weight: 1,
                  fillColor: style.fillColor,
                }}
              >
                <Tooltip>{a.area_id}</Tooltip>
              </CircleMarker>
            );
          })}

        {germanFleet.map((u) => {
          const deSidc = resolveUnitClassSidc(u.unit_class, "friend");
          const deLabel = u.unit_name ?? String(u.mmsi);
          const deHighlighted = routeSelected("deu_fleet", u.mmsi);
          return useApp6VesselSymbols ? (
            <App6SurfaceMarker
              key={`de-${u.mmsi}-${u.event_timestamp}`}
              position={[u.latitude, u.longitude]}
              affiliation="friend"
              course={u.course}
              size={deHighlighted ? 40 : 36}
              sidc={deSidc.sidc}
              symbolType={deSidc.symbol_type}
              uniqueDesignation={deLabel}
              eventHandlers={routeClickHandlers("deu_fleet", u.mmsi, deLabel)}
              tooltip={
                <span className="mono">
                  <strong>APP-6 · Blue · {u.unit_name ?? u.mmsi}</strong>
                  <br />
                  {u.unit_class}
                  {u.operational_status ? ` · ${u.operational_status}` : ""}
                  <br />
                  SIDC {deSidc.sidc}
                  {deSidc.symbol_type ? ` · ${deSidc.symbol_type}` : ""}
                  <br />
                  SOG {Number(u.speed ?? 0).toFixed(1)} kn
                  {routePickable ? (
                    <>
                      <br />
                      <span className="map-route-pick-hint">{routePickHint}</span>
                    </>
                  ) : null}
                </span>
              }
            />
          ) : (
            <CircleMarker
              key={`de-${u.mmsi}-${u.event_timestamp}`}
              center={[u.latitude, u.longitude]}
              radius={deHighlighted ? 12 : 10}
              pathOptions={{
                color: deHighlighted ? "#FFD54F" : "#0D47A1",
                fillColor: "#42A5F5",
                fillOpacity: 0.9,
                weight: deHighlighted ? 3 : 2,
                className: routePickable ? "route-vessel-clickable" : undefined,
              }}
              eventHandlers={routeClickHandlers("deu_fleet", u.mmsi, deLabel)}
            >
              <Tooltip>
                <span className="mono">
                  <strong>Blue · {deLabel}</strong>
                  <br />
                  {u.unit_class}
                  {u.operational_status ? ` · ${u.operational_status}` : ""}
                  <br />
                  SOG {Number(u.speed ?? 0).toFixed(1)} kn
                </span>
              </Tooltip>
            </CircleMarker>
          );
        })}
        {russianFleet.map((u) => {
          const ruSidc = resolveUnitClassSidc(u.unit_class, "hostile");
          const ruLabel = u.unit_name ?? String(u.mmsi);
          const ruHighlighted = routeSelected("rus_fleet", u.mmsi);
          return useApp6VesselSymbols ? (
            <App6SurfaceMarker
              key={`ru-${u.mmsi}-${u.event_timestamp}`}
              position={[u.latitude, u.longitude]}
              affiliation="hostile"
              course={u.course}
              size={ruHighlighted ? 40 : 36}
              sidc={ruSidc.sidc}
              symbolType={ruSidc.symbol_type}
              uniqueDesignation={ruLabel}
              eventHandlers={routeClickHandlers("rus_fleet", u.mmsi, ruLabel)}
              tooltip={
                <span className="mono">
                  <strong>APP-6 · Red · {u.unit_name ?? u.mmsi}</strong>
                  <br />
                  {u.unit_class}
                  {u.home_base ? ` · ${u.home_base}` : ""}
                  <br />
                  SIDC {ruSidc.sidc}
                  {ruSidc.symbol_type ? ` · ${ruSidc.symbol_type}` : ""}
                  <br />
                  SOG {Number(u.speed ?? 0).toFixed(1)} kn
                  {routePickable ? (
                    <>
                      <br />
                      <span className="map-route-pick-hint">{routePickHint}</span>
                    </>
                  ) : null}
                </span>
              }
            />
          ) : (
            <CircleMarker
              key={`ru-${u.mmsi}-${u.event_timestamp}`}
              center={[u.latitude, u.longitude]}
              radius={ruHighlighted ? 12 : 10}
              pathOptions={{
                color: ruHighlighted ? "#FFD54F" : "#4A148C",
                fillColor: "#AB47BC",
                fillOpacity: 0.92,
                weight: ruHighlighted ? 3 : 2,
                className: routePickable ? "route-vessel-clickable" : undefined,
              }}
              eventHandlers={routeClickHandlers("rus_fleet", u.mmsi, ruLabel)}
            >
              <Tooltip>
                <span className="mono">
                  <strong>Red · {ruLabel}</strong>
                  <br />
                  {u.unit_class}
                  {u.home_base ? ` · ${u.home_base}` : ""}
                  <br />
                  SOG {Number(u.speed ?? 0).toFixed(1)} kn
                </span>
              </Tooltip>
            </CircleMarker>
          );
        })}
        {ships.map((s) => {
          const aff = aisAffiliation(s, showSanctions);
          const aisLabel = s.ship_name ?? String(s.mmsi);
          const aisHighlighted = routeSelected("ais", s.mmsi);
          const size = aff === "hostile" ? 24 : 20;
          const sizePick = aisHighlighted ? size + 4 : size;
          if (useApp6VesselSymbols) {
            const sidc = sidcForAisShip(s, showSanctions);
            return (
              <App6SurfaceMarker
                key={`${s.mmsi}-${s.event_timestamp}`}
                position={[s.latitude, s.longitude]}
                affiliation={aff}
                course={s.course}
                size={sizePick}
                sidc={sidc}
                uniqueDesignation={aisLabel}
                eventHandlers={routeClickHandlers("ais", s.mmsi, aisLabel)}
                tooltip={
                  <span className="mono">
                    {aisLabel}
                    <br />
                    {s.vessel_type} · {s.flag}
                    <br />
                    <span className="text-muted">APP-6 · {aff} · {sidc}</span>
                    {routePickable ? (
                      <>
                        <br />
                        <span className="map-route-pick-hint">{routePickHint}</span>
                      </>
                    ) : null}
                  </span>
                }
              />
            );
          }
          const hostile = aff === "hostile";
          const color = hostile ? "#E53935" : "#3DDC84";
          return (
            <CircleMarker
              key={`${s.mmsi}-${s.event_timestamp}`}
              center={[s.latitude, s.longitude]}
              radius={hostile ? (aisHighlighted ? 9 : 7) : aisHighlighted ? 7 : 5}
              pathOptions={{
                color: aisHighlighted ? "#FFD54F" : color,
                fillColor: color,
                fillOpacity: 0.85,
                weight: aisHighlighted ? 2 : 1,
                className: routePickable ? "route-vessel-clickable" : undefined,
              }}
              eventHandlers={routeClickHandlers("ais", s.mmsi, aisLabel)}
            >
              <Tooltip>
                <span className="mono">
                  {s.ship_name ?? s.mmsi}
                  <br />
                  {s.vessel_type} · {s.flag}
                </span>
              </Tooltip>
            </CircleMarker>
          );
        })}
        {showNba &&
          nbaIncidents.map((inc) => {
            const flash = (inc.priority ?? "").toUpperCase() === "FLASH";
            const color = flash ? "#D32F2F" : "#7E57C2";
            return (
              <CircleMarker
                key={`nba-${inc.flow_uuid}`}
                center={[inc.latitude, inc.longitude]}
                radius={11}
                pathOptions={{
                  color: "#1A0A2E",
                  fillColor: color,
                  fillOpacity: 0.95,
                  weight: 2,
                }}
                eventHandlers={{
                  click: () => onNbaIncidentClick?.(inc.flow_uuid),
                }}
              >
                <Tooltip>
                  <span className="mono">
                    <strong>NBA · {inc.theatre ?? inc.alert_type ?? "incident"}</strong>
                    <br />
                    {inc.priority ?? "—"} · COA {inc.best_coa_id ?? "—"}
                    <br />
                    {inc.flow_uuid.slice(0, 8)}…
                  </span>
                </Tooltip>
              </CircleMarker>
            );
          })}
        {showGpsJammer ? <GpsJammerGeohashLayer events={gpsJammerEvents} /> : null}
        {showLidar &&
          lidarScans.map((scan) => {
            const key = scanKey(scan);
            const color = lidarMarkerColor(scan.vessel_type, scan.classification);
            const radius = Math.min(9, 5 + Math.log10((scan.point_count ?? 1000) + 1));
            return (
              <CircleMarker
                key={`lidar-${key}`}
                center={[scan.center_lat, scan.center_lon]}
                radius={radius}
                pathOptions={{
                  color: "#1b2838",
                  fillColor: color,
                  fillOpacity: 0.88,
                  weight: 2,
                  className: onLidarScanClick ? "lidar-marker-clickable" : undefined,
                }}
                eventHandlers={{
                  click: () => onLidarScanClick?.(scan),
                }}
              >
                <Tooltip sticky className="map-lidar-tooltip-leaflet">
                  <LidarScanTooltip scan={scan} />
                  <div className="map-lidar-tooltip__hint">Click — LiDAR view</div>
                </Tooltip>
              </CircleMarker>
            );
          })}
        {outliers.map((o) => {
          const sev = Number(o.severity_level ?? 50);
          const color = sev >= 75 ? "#FF5252" : sev >= 55 ? "#FF9800" : "#FFB74D";
          return (
            <CircleMarker
              key={`outlier-${o.mmsi}-${o.event_timestamp}-${o.outlier_type}`}
              center={[o.latitude, o.longitude]}
              radius={9}
              pathOptions={{
                color: "#212121",
                fillColor: color,
                fillOpacity: 0.92,
                weight: 2,
              }}
            >
              <Tooltip>
                <span className="mono">
                  <strong>{o.outlier_type ?? "Anomaly"}</strong>
                  <br />
                  MMSI {o.mmsi}
                  {o.harbour_name ? ` · ${o.harbour_name}` : ""}
                  <br />
                  {(o.reason ?? "").slice(0, 120)}
                </span>
              </Tooltip>
            </CircleMarker>
          );
        })}
      </MapContainer>
      {!lagebildLegendLayers && (showInfrastructure || showAreas || showGpsJammer) ? (
        <div className="map-legend map-legend-infra" aria-hidden>
          <span className="map-legend-item">
            <i className="map-legend-swatch" style={{ background: "#FF6F00" }} /> Pipeline / Gas
          </span>
          <span className="map-legend-item">
            <i className="map-legend-swatch" style={{ background: "#26C6DA" }} /> Seekabel
          </span>
          {showGpsJammer ? (
            <span className="map-legend-item">
              <i className="map-legend-swatch" style={{ background: "#E040FB" }} /> GPS jammer (geohash)
            </span>
          ) : null}
          <span className="map-legend-item">
            <i
              className="map-legend-swatch map-legend-swatch-area"
              style={{ background: "rgba(255, 213, 79, 0.45)" }}
            />{" "}
            Tier A military / defence zones
          </span>
        </div>
      ) : null}
    </div>
  );
}