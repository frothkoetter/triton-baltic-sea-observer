import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { fetchJson, type NbaIncident } from "../api";
import { RouteTrackTimeline } from "../components/RouteTrackTimeline";
import {
  TacticalMap,
  type FleetPosition,
  type ObservationArea,
  type OstseeInfraRow,
  type OstseePipelineRow,
  type OutlierRow,
} from "../components/TacticalMap";
import { normalizeOstseeInfra, normalizeOstseePipeline } from "../lib/ostsee-infra-map";
import {
  filterAisRows,
  filterFleetUnits,
  filterOutliersByAis,
  filtersActive,
  type LagebildFilters,
} from "../lib/lagebild-filters";
import { setAppHash } from "../lib/app-nav-hash";
import { LAGEBILD_KPI_DEFS } from "../lib/lagebild-kpis";
import { fetchDataQualitySummary } from "../lib/data-quality-api";
import { dqScoreClass, type DataQualitySummary } from "../lib/dq-score";
import { BLUE_FLEET_LABEL, RED_FLEET_LABEL, TRACK_KIND_SHORT } from "../lib/fleet-labels";
import type { LagebildLegendLayers } from "../lib/nato-app6";
import {
  buildTracksQueryString,
  MAX_LAGEBILD_ROUTE_PICKS,
  positionTrackId,
  rowsToTracks,
  type PositionTrack,
  type TrackKind,
} from "../lib/position-tracks";
import { type RouteTrackWindowHours } from "../lib/track-timeline";
import type { WeatherMapData } from "../lib/nba-weather-map";
import type { LidarScan } from "../lib/lidar";
import { openLidarScanFromLagebild } from "../lib/lidar-nav";

export type AisRow = {
  mmsi: number;
  ship_name?: string;
  vessel_type?: string;
  flag?: string;
  latitude: number;
  longitude: number;
  speed?: number;
  course?: number;
  event_timestamp?: string;
  status?: string;
  sanctioned?: boolean;
};

type Kpis = {
  fleetUnits: number;
  personnel: number;
  surveillanceReports: number;
  alerts: number;
  source?: string;
};

type Props = { filters: LagebildFilters };

function normalizeFleet(row: Record<string, unknown>): FleetPosition | null {
  const lat = Number(row.latitude ?? row.Latitude);
  const lon = Number(row.longitude ?? row.Longitude);
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) return null;
  return {
    mmsi: String(row.mmsi ?? row.MMSI ?? ""),
    latitude: lat,
    longitude: lon,
    unit_name: row.unit_name ? String(row.unit_name) : undefined,
    unit_class: row.unit_class ? String(row.unit_class) : undefined,
    speed: Number(row.speed ?? row.Speed ?? NaN),
    course: Number(row.course ?? row.Course ?? NaN),
    status: row.status ? String(row.status) : undefined,
    operational_status: row.operational_status
      ? String(row.operational_status)
      : undefined,
    home_base: row.home_base ? String(row.home_base) : undefined,
    vessel_category: row.vessel_category ? String(row.vessel_category) : undefined,
    event_timestamp: String(row.event_timestamp ?? row.Event_Timestamp ?? ""),
  };
}

function normalizeArea(row: Record<string, unknown>): ObservationArea | null {
  const lat = Number(row.center_latitude ?? row.Center_Latitude);
  const lon = Number(row.center_longitude ?? row.Center_Longitude);
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) return null;
  return {
    area_id: String(row.area_id ?? row.Area_Id ?? ""),
    center_latitude: lat,
    center_longitude: lon,
    polygon: row.polygon != null ? String(row.polygon) : undefined,
    country: row.country != null ? String(row.country) : undefined,
    area_type: row.area_type != null ? String(row.area_type) : undefined,
    tier: row.tier != null ? String(row.tier) : undefined,
    source: row.source != null ? String(row.source) : undefined,
  };
}

function normalizeOutlier(row: Record<string, unknown>): OutlierRow | null {
  const lat = Number(row.latitude ?? row.Latitude);
  const lon = Number(row.longitude ?? row.Longitude);
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) return null;
  return {
    mmsi: Number(row.mmsi ?? row.MMSI ?? row.id ?? row.ID),
    latitude: lat,
    longitude: lon,
    event_timestamp: String(row.event_timestamp ?? row.Event_Timestamp ?? ""),
    outlier_type: String(row.outlier_type ?? row.Outlier_Type ?? "Anomaly"),
    reason: String(row.reason ?? row.Reason ?? row.details ?? ""),
    severity_level: Number(row.severity_level ?? row.Severity_Level ?? 50),
    speed: Number(row.speed ?? row.Speed ?? NaN),
    harbour_name: row.harbour_name ? String(row.harbour_name) : undefined,
  };
}

export function LagebildPage({ filters }: Props) {

  const [ais, setAis] = useState<AisRow[]>([]);
  const [areas, setAreas] = useState<ObservationArea[]>([]);
  const [ostseeInfra, setOstseeInfra] = useState<OstseeInfraRow[]>([]);
  const [ostseePipelines, setOstseePipelines] = useState<OstseePipelineRow[]>([]);
  const [kpis, setKpis] = useState<Kpis | null>(null);
  const [dq, setDq] = useState<DataQualitySummary | null>(null);
  const [source, setSource] = useState("…");
  const [trackSource, setTrackSource] = useState("…");
  const [outliers, setOutliers] = useState<OutlierRow[]>([]);
  const [germanFleet, setGermanFleet] = useState<FleetPosition[]>([]);
  const [russianFleet, setRussianFleet] = useState<FleetPosition[]>([]);
  const [tracks, setTracks] = useState<PositionTrack[]>([]);
  const [tracksLoading, setTracksLoading] = useState(false);
  const [tracksTruncated, setTracksTruncated] = useState(false);
  const [tracksRowCount, setTracksRowCount] = useState<number | null>(null);
  const [tracksError, setTracksError] = useState<string | null>(null);
  const [tracksHoursUsed, setTracksHoursUsed] = useState(24);
  const [routeTrackWindowHours, setRouteTrackWindowHours] = useState<RouteTrackWindowHours>(24);
  const [nbaIncidents, setNbaIncidents] = useState<NbaIncident[]>([]);
  const [nbaSource, setNbaSource] = useState("…");
  const [weatherMap, setWeatherMap] = useState<WeatherMapData | null>(null);
  const [weatherMapSource, setWeatherMapSource] = useState("…");
  const [weatherFetchedAt, setWeatherFetchedAt] = useState<string | null>(null);
  const [weatherCached, setWeatherCached] = useState(false);
  const [weatherRefreshSec, setWeatherRefreshSec] = useState(900);
  const [lidarScans, setLidarScans] = useState<LidarScan[]>([]);
  const [lidarSource, setLidarSource] = useState("…");
  const [layers, setLayers] = useState({
    ais: true,
    areas: false,
    infrastructure: false,
    sanctions: false,
    outliers: false,
    germanFleet: true,
    russianFleet: true,
    nba: false,
    weatherMap: false,
    lidar: false,
  });
  const [routeTrackIds, setRouteTrackIds] = useState<string[]>([]);
  const [mapFullscreen, setMapFullscreen] = useState(false);
  const routePanelRef = useRef<HTMLElement>(null);

  useEffect(() => {
    if (!mapFullscreen) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") setMapFullscreen(false);
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [mapFullscreen]);

  useEffect(() => {
    document.body.classList.toggle("lagebild-map-fs-active", mapFullscreen);
    return () => document.body.classList.remove("lagebild-map-fs-active");
  }, [mapFullscreen]);

  const nbaOnMap = useMemo(
    () =>
      nbaIncidents
        .map((row) => {
          const lat = Number(row.latitude);
          const lon = Number(row.longitude);
          if (!Number.isFinite(lat) || !Number.isFinite(lon)) return null;
          return {
            flow_uuid: row.flow_uuid,
            latitude: lat,
            longitude: lon,
            priority: row.priority,
            theatre: row.theatre,
            alert_type: row.alert_type,
            best_coa_id: row.best_coa_id,
            status: row.status,
          };
        })
        .filter(Boolean) as import("../components/TacticalMap").NbaIncidentMarker[],
    [nbaIncidents]
  );

  function openNbaIncident(flowUuid: string) {
    sessionStorage.setItem("triton_nba_selected_flow", flowUuid);
    window.location.hash = "nba";
    window.dispatchEvent(new HashChangeEvent("hashchange"));
  }

  const formatWeatherFetchedBerlin = useCallback((iso: string) => {
    try {
      return new Intl.DateTimeFormat("de-DE", {
        timeZone: "Europe/Berlin",
        dateStyle: "short",
        timeStyle: "short",
      }).format(new Date(iso));
    } catch {
      return iso;
    }
  }, []);

  const loadWeatherMap = useCallback(async (forceRefresh = false) => {
    const refreshQ = forceRefresh ? "&refresh=1" : "";
    const wRes = await fetchJson<{
      ok?: boolean;
      map?: WeatherMapData;
      source?: string;
      cached?: boolean;
      fetched_at?: string;
      cache_ttl_sec?: number;
    }>(`/api/nba/weather-map/current?lat=55.0&lon=17.0${refreshQ}`);
    setWeatherMap(wRes.map ?? null);
    setWeatherMapSource(wRes.source ?? "unknown");
    setWeatherCached(Boolean(wRes.cached));
    setWeatherFetchedAt(wRes.fetched_at ?? null);
    if (wRes.cache_ttl_sec && wRes.cache_ttl_sec > 0) {
      setWeatherRefreshSec(wRes.cache_ttl_sec);
    }
  }, []);

  useEffect(() => {
    void loadWeatherMap(false);
  }, [loadWeatherMap]);

  useEffect(() => {
    if (!layers.weatherMap) return;
    const ms = weatherRefreshSec * 1000;
    const id = window.setInterval(() => void loadWeatherMap(false), ms);
    return () => window.clearInterval(id);
  }, [layers.weatherMap, loadWeatherMap, weatherRefreshSec]);

  useEffect(() => {
    void (async () => {
      const [aisRes, areaRes, infraRes, outlierRes, fleetRes, kpiRes, nbaRes, dqRes, lidarRes] =
        await Promise.all([
        fetchJson<{ rows?: AisRow[]; source?: string }>("/api/ais"),
        fetchJson<{ rows?: ObservationArea[]; source?: string }>("/api/observation-areas"),
        fetchJson<{
          infrastruktur?: OstseeInfraRow[];
          pipelines?: OstseePipelineRow[];
          source?: string;
        }>("/api/ostsee-infrastructure"),
        fetchJson<{ rows?: OutlierRow[]; source?: string }>("/api/vessel-outliers"),
        fetchJson<{
          german?: Record<string, unknown>[];
          russian?: Record<string, unknown>[];
          source?: string;
        }>("/api/fleet-positions"),
        fetchJson<Kpis & { ok: boolean }>("/api/kpis"),
        fetchJson<{ rows?: NbaIncident[]; source?: string }>("/api/nba/incidents"),
        fetchDataQualitySummary(),
        fetchJson<{ rows?: LidarScan[]; source?: string }>("/api/lidar/scans"),
      ]);
      setDq(dqRes);
      setLidarScans(lidarRes.rows ?? []);
      setLidarSource(lidarRes.source ?? "…");
      setNbaIncidents(nbaRes.rows ?? []);
      setNbaSource(nbaRes.source ?? "…");
      setAis(aisRes.rows ?? []);
      setAreas(
        (areaRes.rows ?? [])
          .map((r) => normalizeArea(r as Record<string, unknown>))
          .filter((r): r is ObservationArea => r != null)
      );
      setOstseeInfra(
        (infraRes.infrastruktur ?? []).map((r) => normalizeOstseeInfra(r as Record<string, unknown>)).filter(Boolean) as OstseeInfraRow[]
      );
      setOstseePipelines(
        (infraRes.pipelines ?? [])
          .map((r) => normalizeOstseePipeline(r as Record<string, unknown>))
          .filter(Boolean) as OstseePipelineRow[]
      );
      setOutliers(
        (outlierRes.rows ?? [])
          .map((r) => normalizeOutlier(r as Record<string, unknown>))
          .filter((r): r is OutlierRow => r != null)
      );
      setGermanFleet(
        (fleetRes.german ?? [])
          .map((r) => normalizeFleet(r))
          .filter((r): r is FleetPosition => r != null)
      );
      setRussianFleet(
        (fleetRes.russian ?? [])
          .map((r) => normalizeFleet(r))
          .filter((r): r is FleetPosition => r != null)
      );
      setKpis(kpiRes);
      setSource(aisRes.source ?? fleetRes.source ?? "unknown");
    })();
  }, []);

  const routeTrackHighlightIds = useMemo(() => new Set(routeTrackIds), [routeTrackIds]);

  const routeTrackFetchKey = `${routeTrackIds.join(",")}|${routeTrackWindowHours}`;

  useEffect(() => {
    if (routeTrackIds.length === 0) {
      setTracks([]);
      setTracksError(null);
      setTracksLoading(false);
      return;
    }
    let cancelled = false;
    setTracksLoading(true);
    setTracksError(null);
    void (async () => {
      try {
        const fallbackHours = [routeTrackWindowHours, 168].filter(
          (h, i, arr) => arr.indexOf(h) === i
        );
        let res: {
          ok?: boolean;
          rows?: Record<string, unknown>[];
          source?: string;
          truncated?: boolean;
          rowCount?: number;
          error?: string;
          fallbackReason?: string;
        } = {};
        let hoursUsed = routeTrackWindowHours;
        let rows: Record<string, unknown>[] = [];
        for (const hours of fallbackHours) {
          const qs = buildTracksQueryString({ hours, trackIds: routeTrackIds });
          res = await fetchJson(`/api/position-tracks?${qs}`);
          rows = res.rows ?? [];
          hoursUsed = hours;
          if (rows.length > 0) break;
        }
        if (cancelled) return;
        if (rows.length === 0 && res.ok === false && res.error) {
          setTracksError(res.error);
          setTracks([]);
        } else if (rows.length === 0) {
          setTracks([]);
          setTracksError(
            res.fallbackReason
              ? `Keine Routenpunkte (${res.fallbackReason})`
              : "Keine Punkte in 7 Tagen — NiFi/Simulator prüfen (event_timestamp)."
          );
        } else {
          setTracks(rowsToTracks(rows));
          setTrackSource(res.source ?? "unknown");
          setTracksTruncated(Boolean(res.truncated));
          setTracksRowCount(typeof res.rowCount === "number" ? res.rowCount : rows.length);
          setTracksHoursUsed(hoursUsed);
          setTracksError(null);
        }
      } catch (e) {
        if (!cancelled) {
          setTracksError(e instanceof Error ? e.message : String(e));
          setTracks([]);
        }
      } finally {
        if (!cancelled) setTracksLoading(false);
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [routeTrackFetchKey]);

  const onRouteVesselClick = useCallback(
    (pick: { kind: TrackKind; mmsi: string; label: string }) => {
      const id = positionTrackId(pick.kind, pick.mmsi);
      const layerOk =
        (pick.kind === "ais" && layers.ais) ||
        (pick.kind === "deu_fleet" && layers.germanFleet) ||
        (pick.kind === "rus_fleet" && layers.russianFleet);
      if (!layerOk) return;

      setRouteTrackIds((prev) => {
        if (prev.includes(id)) return prev.filter((x) => x !== id);
        if (prev.length >= MAX_LAGEBILD_ROUTE_PICKS) return [...prev.slice(1), id];
        return [...prev, id];
      });

      requestAnimationFrame(() => {
        routePanelRef.current?.scrollIntoView({ behavior: "smooth", block: "start" });
      });
    },
    [layers.ais, layers.germanFleet, layers.russianFleet]
  );

  const removeRouteTrack = useCallback((trackId: string) => {
    setRouteTrackIds((prev) => prev.filter((id) => id !== trackId));
  }, []);

  const filteredAis = useMemo(() => filterAisRows(ais, filters), [ais, filters]);

  const filteredOutliers = useMemo(
    () => filterOutliersByAis(outliers, filteredAis, filters),
    [outliers, filteredAis, filters]
  );

  const filteredGerman = useMemo(
    () => filterFleetUnits(germanFleet, filters.germanUnits),
    [germanFleet, filters.germanUnits]
  );

  const filteredRussian = useMemo(
    () => filterFleetUnits(russianFleet, filters.russianUnits),
    [russianFleet, filters.russianUnits]
  );

  const lagebildLegendLayers = useMemo((): LagebildLegendLayers => {
    return {
      ais: layers.ais,
      germanFleet: layers.germanFleet,
      russianFleet: layers.russianFleet,
      sanctions: layers.sanctions,
      areas: layers.areas,
      infrastructure: layers.infrastructure,
      outliers: layers.outliers,
      nba: layers.nba,
      lidar: layers.lidar,
    };
  }, [layers]);

  return (
    <div>
      {filtersActive(filters) && (
        <div className="filter-active-banner" role="status">
          Filter Rail aktiv — Karte, Tabelle und 24h-Tracks (
          {filteredAis.length} AIS · {filteredGerman.length} {TRACK_KIND_SHORT.deu_fleet} ·{" "}
          {filteredRussian.length} {TRACK_KIND_SHORT.rus_fleet})
        </div>
      )}

      <div className="kpi-row" role="group" aria-label="Lagebild Kennzahlen">
        {LAGEBILD_KPI_DEFS.map((def) => {
          const nbaCount = nbaIncidents.length;
          const raw =
            def.key === "nbaIncidents"
              ? nbaCount
              : def.kpiField && kpis
                ? kpis[def.kpiField]
                : null;
          const display = raw == null ? "—" : Number(raw).toLocaleString("de-DE");
          const tooltip =
            def.key === "nbaIncidents"
              ? `${def.detail} Quelle: ${nbaSource}.`
              : def.detail;
          const valueClass = `kpi-value${def.alert ? " status-alert" : ""}`;

          if (def.linkHash) {
            return (
              <button
                key={def.key}
                type="button"
                className="kpi kpi--link"
                title={`${tooltip} — Klick: ${def.linkHash}`}
                onClick={() => setAppHash(def.linkHash!)}
              >
                <div className={valueClass}>{display}</div>
                <div className="kpi-label">{def.title}</div>
                <div className="kpi-hint">{def.hint}</div>
              </button>
            );
          }

          return (
            <div key={def.key} className="kpi" title={tooltip}>
              <div className={valueClass}>{display}</div>
              <div className="kpi-label">{def.title}</div>
              <div className="kpi-hint">{def.hint}</div>
            </div>
          );
        })}
        <button
          type="button"
          className="kpi kpi-dq kpi--link"
          title={
            dq?.profiles?.uc1?.contract_id
              ? `Data contract ${dq.profiles.uc1.contract_id} · CML DQ (${dq.source ?? "—"}) — Klick: analysen/data-quality`
              : "Data-Contract Quality Score (UC1/UC2) — Klick: analysen/data-quality"
          }
          onClick={() => setAppHash("analysen/data-quality")}
        >
          <div className={`kpi-value ${dqScoreClass(dq?.overallScore)}`}>
            {dq?.overallScore != null ? `${Math.round(dq.overallScore)}%` : "—"}
          </div>
          <div className="kpi-label">Data Quality</div>
          <div className="kpi-hint">
            UC1 {dq?.profiles?.uc1?.score != null ? `${dq.profiles.uc1.score}%` : "—"} · UC2{" "}
            {dq?.profiles?.uc2?.score != null ? `${dq.profiles.uc2.score}%` : "—"}
          </div>
        </button>
      </div>
      {kpis?.source ? (
        <p className="kpi-source-line mono" title="Datenquelle der KPI-Abfragen">
          KPI-Daten: {kpis.source}
        </p>
      ) : null}

      <div className="layer-toggles">
        {(
          [
            "ais",
            "germanFleet",
            "russianFleet",
            "outliers",
            "areas",
            "infrastructure",
            "nba",
            "sanctions",
            "weatherMap",
            "lidar",
          ] as const
        ).map((key) => (
          <button
            key={key}
            type="button"
            className={`chip ${layers[key] ? "on" : ""}`}
            onClick={() => setLayers((l) => ({ ...l, [key]: !l[key] }))}
          >
            {key === "ais"
              ? `AIS Live (${filteredAis.length})`
              : key === "germanFleet"
                ? `${BLUE_FLEET_LABEL} (${filteredGerman.length})`
                : key === "russianFleet"
                  ? `${RED_FLEET_LABEL} (${filteredRussian.length})`
                  : key === "outliers"
                    ? `AIS Outliers (${filteredOutliers.length})`
                    : key === "areas"
                        ? `Restricted Areas (${areas.length})`
                        : key === "infrastructure"
                          ? `Pipelines & Cables (${ostseeInfra.length + ostseePipelines.length})`
                          : key === "nba"
                            ? `NBA incidents (${nbaOnMap.length})`
                            : key === "weatherMap"
                              ? `DWD ICON Wetter (${weatherMap?.cells?.length ?? 0})`
                              : key === "lidar"
                                ? `LiDAR (${lidarScans.length})`
                                : "Sanctions overlay"}
          </button>
        ))}
        <span className="mono" style={{ fontSize: 11, color: "var(--text-muted)", alignSelf: "center" }}>
          Data: {source}
          {layers.nba ? ` · NBA: ${nbaSource}` : ""}
          {layers.weatherMap
            ? ` · ICON: ${weatherMapSource}${weatherFetchedAt ? ` · Stand ${formatWeatherFetchedBerlin(weatherFetchedAt)} (Europe/Berlin)${weatherCached ? " · Cache" : ""} · Refresh ${Math.round(weatherRefreshSec / 60)} min` : ""}`
            : ""}
          {layers.lidar ? ` · LiDAR: ${lidarSource}` : ""}
        </span>
      </div>

      <section
        className={`panel lagebild-map-panel${mapFullscreen ? " lagebild-map-panel--fullscreen" : ""}`}
      >
        <div className="panel-title-row">
          <h2 className="panel-title">Lagebild — AIS &amp; Anomalies (visual 123)</h2>
          <button
            type="button"
            className="chip map-fullscreen-btn"
            aria-pressed={mapFullscreen}
            title={mapFullscreen ? "Vollbild beenden (Esc)" : "Karte im Vollbild"}
            onClick={() => setMapFullscreen((v) => !v)}
          >
            {mapFullscreen ? "Vollbild beenden" : "Karte Vollbild"}
          </button>
        </div>
        <TacticalMap
          ships={layers.ais ? filteredAis : []}
          areas={areas}
          infrastruktur={ostseeInfra}
          pipelines={ostseePipelines}
          outliers={layers.outliers ? filteredOutliers : []}
          germanFleet={layers.germanFleet ? filteredGerman : []}
          russianFleet={layers.russianFleet ? filteredRussian : []}
          nbaIncidents={nbaOnMap}
          showNba={layers.nba}
          onNbaIncidentClick={openNbaIncident}
          showSanctions={layers.sanctions}
          showAreas={layers.areas}
          showInfrastructure={layers.infrastructure}
          weatherMap={weatherMap}
          showWeatherMap={layers.weatherMap}
          lidarScans={lidarScans}
          showLidar={layers.lidar}
          onLidarScanClick={openLidarScanFromLagebild}
          onRouteVesselClick={onRouteVesselClick}
          routeTrackHighlightIds={routeTrackHighlightIds}
          maxRoutePicks={MAX_LAGEBILD_ROUTE_PICKS}
          lagebildLegendLayers={lagebildLegendLayers}
        />
        <p className="lagebild-route-pick-hint panel-sub" style={{ margin: "8px 0 0", fontSize: 12 }}>
          Bis zu {MAX_LAGEBILD_ROUTE_PICKS} Objekte auf der Karte anklicken (AIS, {BLUE_FLEET_LABEL},{" "}
          {RED_FLEET_LABEL}) — Route mit Zeitregler und Fenster 24/48/72h unten.
        </p>
      </section>

      <section ref={routePanelRef} className="panel lagebild-route-panel" style={{ marginTop: 8 }}>
        <h2 className="panel-title">Routen · Zeitachse ({routeTrackWindowHours}h)</h2>
        <p className="panel-sub" style={{ margin: "0 0 8px", fontSize: 12, color: "var(--text-muted)" }}>
          {routeTrackIds.length === 0 ? (
            "Noch keine Auswahl — Objekt auf der Lagebild-Karte anklicken."
          ) : tracksLoading ? (
            "Routen werden geladen…"
          ) : tracksError ? (
            <span className="text-muted">{tracksError}</span>
          ) : (
            <>
              {routeTrackIds.length} ausgewählt · Abruf {tracksHoursUsed}h · Anzeige {routeTrackWindowHours}h ·
              source {trackSource}
              {tracksHoursUsed > routeTrackWindowHours ? " (erweiterter Abruf — wenig Daten im Fenster)" : ""}
            </>
          )}
        </p>
        {routeTrackIds.length > 0 && tracksTruncated && !tracksLoading && (
          <p className="route-track-truncate-warn" role="status">
            Trino lieferte nur einen Teil der {routeTrackWindowHours}h-Punkte
            {tracksRowCount != null ? ` (${tracksRowCount.toLocaleString("de-DE")} Zeilen)` : ""}
            — die Brücke stoppt am SQL-
            <code>LIMIT</code> bzw. <code>TRINO_MAX_ROWS</code>.
          </p>
        )}
        {routeTrackIds.length > 0 ? (
          <RouteTrackTimeline
            tracks={tracks}
            selectedIds={routeTrackIds}
            loading={tracksLoading}
            truncated={tracksTruncated}
            windowHours={routeTrackWindowHours}
            onWindowHoursChange={setRouteTrackWindowHours}
            onRemoveTrack={removeRouteTrack}
          />
        ) : null}
      </section>
    </div>
  );
}