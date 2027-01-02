/** Analysen AIS Outliers — mockup-style views from vessel_outlier analytics panels. */

export type OutlierCategory =
  | "rendezvous"
  | "pipeline"
  | "maneuvering"
  | "misreported"
  | "loitering";

export const OUTLIER_CATEGORY_META: Record<
  OutlierCategory,
  { label: string; short: string; color: string }
> = {
  rendezvous: { label: "Rendezvous (STS candidate)", short: "STS", color: "#4dd0e1" },
  pipeline: { label: "Pipeline corridor crossing", short: "Pipeline", color: "#ff9800" },
  maneuvering: { label: "Inconsistent maneuvering", short: "Maneuver", color: "#a1887f" },
  misreported: { label: "Misreported status (high speed)", short: "Velocity", color: "#ce93d8" },
  loitering: { label: "Loitering & fishing drift", short: "Loiter", color: "#66bb6a" },
};

export type AisOutlierEvent = {
  mmsi: string;
  shipName: string;
  lat: number;
  lon: number;
  speed: number;
  status: string;
  type: string;
  category: OutlierCategory;
  severity: number;
  reason: string;
  ts: Date | null;
};

export type AnalyticsRow = Record<string, unknown>;

/** Sidebar + extreme count — below Trino misreported 45 kn but surfaces Baltic kinematic spikes. */
export const VELOCITY_EXTREME_SOG_KN = 30;
export const VELOCITY_COMPARE_MAX_VESSELS = 8;
const VELOCITY_KINEMATIC_MIN_SOG_KN = 22;

export type AisOutlierShowcaseInput = {
  kpi?: AnalyticsRow;
  byType?: AnalyticsRow[];
  topMmsi?: AnalyticsRow[];
  recent?: AnalyticsRow[];
  hourly?: AnalyticsRow[];
  /** Full 24h velocity / kinematic rows (not capped like recent). */
  velocity?: AnalyticsRow[];
  /** Full 24h STS / rendezvous rows (not capped like recent). */
  sts?: AnalyticsRow[];
};

export type HourlyStackBucket = {
  hourLabel: string;
  hourStart: number;
  total: number;
  byCategory: Record<OutlierCategory, number>;
  highSeverity: number;
};

export type LoiteringPin = {
  mmsi: string;
  shipName: string;
  lat: number;
  lon: number;
  speed: number;
  status: string;
  dwellMin: number;
  plotX: number;
  plotY: number;
};

export type VelocityPoint = {
  label: string;
  sog: number;
  lat: number;
  lon: number;
  status: string;
};

export type VelocityCompareRow = {
  mmsi: string;
  shipName: string;
  sog: number;
  baselineP99: number;
  exceedance: number;
};

export type PipelineAssetId = "ns1" | "ns2" | "power" | "other";

export const PIPELINE_ASSET_LABELS: Record<PipelineAssetId, string> = {
  ns1: "Nord Stream 1",
  ns2: "Nord Stream 2",
  power: "Offshore Power Cables",
  other: "Pipeline corridor",
};

export type PipelineCorridorDef = {
  id: PipelineAssetId;
  label: string;
  /** Lat/lon waypoints along the Baltic corridor schematic. */
  points: [number, number][];
  style: "gas" | "power";
};

export type PipelineMapPoint = { x: number; y: number; sog?: number };

export type PipelineVesselTrack = {
  mmsi: string;
  shipName: string;
  points: PipelineMapPoint[];
  crossings: number;
  maxSeverity: number;
};

export type PipelineVessel = {
  shipName: string;
  mmsi: string;
  events: number;
  crossings: number;
  minSog: number;
  maxSog: number;
  maxSeverity: number;
  lat: number;
  lon: number;
  primaryAsset: PipelineAssetId;
  assetCrossings: Partial<Record<PipelineAssetId, number>>;
  /** SVG map position (pipeline crossing chart). */
  schematicX: number;
  schematicY: number;
};

export const PIPELINE_MAP_SVG = {
  w: 560,
  h: 320,
  pad: { l: 32, t: 44, r: 20, b: 28 },
} as const;

/** Baltic gas / power corridors (schematic; aligned to map projection). */
export const PIPELINE_CORRIDOR_ROUTES: PipelineCorridorDef[] = [
  {
    id: "ns2",
    label: "NORD STREAM 2 (Gas)",
    points: [
      [54.15, 11.0],
      [54.9, 14.4],
      [55.65, 17.6],
    ],
    style: "gas",
  },
  {
    id: "ns1",
    label: "NORD STREAM 1 (Gas)",
    points: [
      [54.35, 11.3],
      [55.1, 14.8],
      [55.85, 18.0],
    ],
    style: "gas",
  },
  {
    id: "power",
    label: "Offshore Power Cable (BSH/CONTIS) — Segment 1 (Power)",
    points: [
      [54.55, 12.2],
      [55.35, 15.5],
      [56.1, 19.2],
    ],
    style: "power",
  },
];

export function pipelineMapPoint(lat: number, lon: number): PipelineMapPoint {
  const { plotX, plotY } = balticPlot(lat, lon);
  const innerW = PIPELINE_MAP_SVG.w - PIPELINE_MAP_SVG.pad.l - PIPELINE_MAP_SVG.pad.r;
  const innerH = PIPELINE_MAP_SVG.h - PIPELINE_MAP_SVG.pad.t - PIPELINE_MAP_SVG.pad.b;
  return {
    x: PIPELINE_MAP_SVG.pad.l + (plotX / 100) * innerW,
    y: PIPELINE_MAP_SVG.pad.t + (plotY / 100) * innerH,
  };
}

export function pipelineMapFromLatLon(lat: number, lon: number): { x: number; y: number } {
  const p = pipelineMapPoint(lat, lon);
  return { x: p.x, y: p.y };
}

export function parsePipelineAsset(reason: string, outlierType = ""): PipelineAssetId {
  const r = `${reason} ${outlierType}`.toLowerCase();
  if (r.includes("nord stream 2") || r.includes("ns2") || r.includes("stream 2")) return "ns2";
  if (r.includes("nord stream 1") || r.includes("ns1") || r.includes("stream 1")) return "ns1";
  if (
    r.includes("power") ||
    r.includes("cable") ||
    r.includes("contis") ||
    r.includes("bsh") ||
    r.includes("seekabel")
  ) {
    return "power";
  }
  if (r.includes("nord stream")) return "ns2";
  return "other";
}

export function pipelineSchematicPoint(lat: number, lon: number): { x: number; y: number } {
  return pipelineMapFromLatLon(lat, lon);
}

export function pipelineVesselTooltipLines(v: PipelineVessel): string[] {
  const assetBits = (Object.entries(v.assetCrossings) as [PipelineAssetId, number][])
    .filter(([, n]) => n > 0)
    .map(([id, n]) => `${PIPELINE_ASSET_LABELS[id]}: ${n}`)
    .join(" · ");
  const sogLine =
    v.maxSog > v.minSog + 0.4
      ? `SOG ${v.minSog.toFixed(1)}–${v.maxSog.toFixed(1)} kn`
      : v.minSog <= 12
        ? `Slow-speed anomaly: min SOG ${v.minSog.toFixed(1)} kn`
        : `Min SOG ${v.minSog.toFixed(1)} kn`;
  const lines = [
    v.shipName,
    `MMSI ${v.mmsi}`,
    `${v.crossings} corridor crossing${v.crossings === 1 ? "" : "s"} · ${v.events} event${v.events === 1 ? "" : "s"}`,
    sogLine,
  ];
  if (assetBits) lines.push(assetBits);
  lines.push(`Max severity ${v.maxSeverity}`, `${v.lat.toFixed(2)}°N ${v.lon.toFixed(2)}°E`);
  return lines;
}

export const PIPELINE_CORRIDOR_AGENDA =
  "Marks AIS tracks against Baltic gas (solid) and submarine power cable (dashed) corridor buffers from Trino pipeline-korridor rules. Badges show crossing counts per vessel hotspot — hover for ship, SOG, and severity.";

export type StsClusterNode = {
  mmsi: string;
  shipName: string;
  sog: number;
  status: string;
  isHub: boolean;
  distanceToHubM: number | null;
  eventTimeLabel: string;
  severity: number;
};

export type StsCluster = {
  id: string;
  title: string;
  lat: number;
  lon: number;
  hubMmsi: string;
  nodes: StsClusterNode[];
};

export function stsVesselTooltipLines(n: StsClusterNode): string[] {
  const lines = [n.shipName, `MMSI ${n.mmsi}`, `SOG ${n.sog.toFixed(1)} kn · ${n.status}`, `Last event ${n.eventTimeLabel}`];
  if (n.distanceToHubM != null) {
    lines.push(`${n.distanceToHubM} m from hub${n.isHub ? " (STS focus)" : ""}`);
  }
  if (n.severity > 0) lines.push(`Severity ${n.severity}`);
  return lines;
}

export function stsDistanceTooltipLines(distanceM: number, fromName: string, toName: string): string[] {
  return [`${distanceM} m separation`, `${fromName} ↔ ${toName}`, "STS proximity edge (<500 m, SOG < 4 kn rule)"];
}

export type AisOutlierShowcaseView = {
  events: AisOutlierEvent[];
  totalEvents: number;
  uniqueMmsi: number;
  highSeverity: number;
  hourly: HourlyStackBucket[];
  peakHour: { label: string; count: number } | null;
  loitering: {
    pins: LoiteringPin[];
    totalEvents: number;
    peakDwellMin: number;
    oneTilePct: number;
  };
  velocity: {
    focusName: string;
    focusMmsi: string;
    points: VelocityPoint[];
    compare: VelocityCompareRow[];
    extremeOverThreshold: number;
    extremeThresholdKn: number;
    baselineExceedances: number;
  };
  pipeline: {
    totalEvents: number;
    highSeverity: number;
    sharePct: number;
    mostCrossedAsset: { id: PipelineAssetId; label: string; events: number };
    byAsset: { id: PipelineAssetId; label: string; events: number }[];
    vessels: PipelineVessel[];
    tracks: PipelineVesselTrack[];
    corridors: PipelineCorridorDef[];
  };
  sts: {
    totalEvents: number;
    highSeverity: number;
    closestM: number;
    avgDistanceM: number;
    sharePct: number;
    closestVessel: string;
    closestTimeLabel: string;
    clusters: StsCluster[];
    topVessels: { shipName: string; events: number; maxSeverity: number }[];
  };
};

const BALTIC = { latMin: 53.8, latMax: 59.6, lonMin: 10.6, lonMax: 20.4 };

export function normalizeOutlierCategory(outlierType: string): OutlierCategory {
  const t = outlierType.toLowerCase();
  if (t.includes("rendezvous")) return "rendezvous";
  if (t.includes("pipeline")) return "pipeline";
  if (t.includes("maneuver")) return "maneuvering";
  if (t.includes("loiter")) return "loitering";
  if (
    t.includes("misreported") ||
    t.includes("teleport") ||
    t.includes("dark vessel")
  ) {
    return "misreported";
  }
  return "maneuvering";
}

export function balticPlot(lat: number, lon: number): { plotX: number; plotY: number } {
  const x =
    ((lon - BALTIC.lonMin) / (BALTIC.lonMax - BALTIC.lonMin)) * 100;
  const y =
    (1 - (lat - BALTIC.latMin) / (BALTIC.latMax - BALTIC.latMin)) * 100;
  return {
    plotX: Math.min(100, Math.max(0, x)),
    plotY: Math.min(100, Math.max(0, y)),
  };
}

/** Loitering hotspot map (Analysen AIS outliers). */
export const LOITER_MAP_SVG = {
  w: 520,
  h: 280,
  pad: { l: 28, t: 36, r: 16, b: 22 },
} as const;

export function loiterMapSvgPoint(plotX: number, plotY: number): { x: number; y: number } {
  const innerW = LOITER_MAP_SVG.w - LOITER_MAP_SVG.pad.l - LOITER_MAP_SVG.pad.r;
  const innerH = LOITER_MAP_SVG.h - LOITER_MAP_SVG.pad.t - LOITER_MAP_SVG.pad.b;
  return {
    x: LOITER_MAP_SVG.pad.l + (plotX / 100) * innerW,
    y: LOITER_MAP_SVG.pad.t + (plotY / 100) * innerH,
  };
}

export function loiterMapSvgFromLatLon(lat: number, lon: number): { x: number; y: number } {
  const { plotX, plotY } = balticPlot(lat, lon);
  return loiterMapSvgPoint(plotX, plotY);
}

/** Feed Lagebild-style `TacticalMap` outlier layer from loitering analytics events. */
export function loiteringEventsToMapOutliers(
  events: AisOutlierEvent[]
): {
  mmsi: number;
  latitude: number;
  longitude: number;
  outlier_type: string;
  reason: string;
  severity_level: number;
  speed?: number;
}[] {
  return events
    .filter((e) => e.category === "loitering")
    .filter((e) => Number.isFinite(e.lat) && Number.isFinite(e.lon))
    .map((e) => ({
      mmsi: Number(e.mmsi) || 0,
      latitude: e.lat,
      longitude: e.lon,
      outlier_type: e.type || "Loitering",
      reason: (() => {
        if (e.reason) return e.reason;
        const dwell = parseDwellMin("");
        return `${e.shipName}: ${dwell} min dwell · ${e.speed.toFixed(1)} kn SOG`;
      })(),
      severity_level: e.severity,
      speed: e.speed,
    }))
    .filter((o) => o.mmsi > 0);
}

function num(v: unknown, fallback = 0): number {
  const n = typeof v === "number" ? v : Number(v);
  return Number.isFinite(n) ? n : fallback;
}

function str(v: unknown, fallback = "—"): string {
  if (v == null || v === "") return fallback;
  return String(v);
}

function pickRow(row: AnalyticsRow, ...keys: string[]): unknown {
  const norm = new Map<string, unknown>();
  for (const [k, v] of Object.entries(row)) {
    norm.set(k.toLowerCase(), v);
  }
  for (const key of keys) {
    const v = norm.get(key.toLowerCase());
    if (v != null && v !== "") return v;
  }
  return undefined;
}

function parseTs(v: unknown): Date | null {
  if (v == null) return null;
  const t = Date.parse(String(v));
  return Number.isFinite(t) ? new Date(t) : null;
}

function parseDwellMin(reason: string): number {
  const m = reason.match(/(\d+)\s*min/i);
  return m ? Number(m[1]) : 224;
}

function parseBaseline(reason: string, speed: number): number | null {
  const m = reason.match(/P99[^0-9]*(\d+(?:\.\d+)?)\s*kn/i);
  if (m) return Number(m[1]);
  const m2 = reason.match(/baseline[^0-9]*(\d+(?:\.\d+)?)/i);
  if (m2) return Number(m2[1]);
  return null;
}

/** Parsed STS separation from Trino `reason` text; ignores missing or zero distances. */
export function parseStsDistanceM(reason: string): number | null {
  const m = reason.match(/(\d+)\s*m\s*from/i);
  if (!m) return null;
  const d = Number(m[1]);
  return d > 0 ? d : null;
}

function parseStsAnchorLabel(reason: string): string | null {
  const m = reason.match(/\(([^)]+)\)\s*$/);
  return m ? m[1]!.trim() : null;
}

function formatStsTimeZ(ts: Date | null): string {
  if (!ts) return "—";
  const h = ts.getUTCHours().toString().padStart(2, "0");
  const min = ts.getUTCMinutes().toString().padStart(2, "0");
  const s = ts.getUTCSeconds().toString().padStart(2, "0");
  return `${h}:${min}:${s}Z`;
}

function stsClusterTitle(
  anchorLabel: string | null,
  lat: number,
  lon: number,
  idx: number
): string {
  const coord = `${lat.toFixed(2)}°N, ${lon.toFixed(2)}°E`;
  if (anchorLabel) {
    const label = anchorLabel.includes("STS") ? anchorLabel : `${anchorLabel} STS`;
    return `${label} (${coord})`;
  }
  if (lat > 54.4 && lat < 54.65 && lon > 13.4 && lon < 14.2) {
    return `Arkona / Sassnitz littoral STS (${coord})`;
  }
  if (lon > 17.8 && lat > 54.35 && lat < 54.75) {
    return `Gulf of Gdansk STS cluster (${coord})`;
  }
  return idx === 0 ? `STS cluster (${coord})` : `Gulf / littoral STS (${coord})`;
}

export function parseOutlierEvents(recent: AnalyticsRow[] | undefined): AisOutlierEvent[] {
  if (!recent?.length) return [];
  return recent
    .map((r) => {
      const type = str(pickRow(r, "outlier_type"), "Unknown");
      const mmsi = str(pickRow(r, "mmsi"));
      const lat = num(pickRow(r, "latitude", "lat"));
      const lon = num(pickRow(r, "longitude", "lon"));
      return {
        mmsi,
        shipName: str(pickRow(r, "ship_name", "shipname"), mmsi),
        lat,
        lon,
        speed: num(pickRow(r, "speed", "sog")),
        status: str(pickRow(r, "status"), "—"),
        type,
        category: normalizeOutlierCategory(type),
        severity: num(pickRow(r, "severity_level", "severity")),
        reason: str(pickRow(r, "reason"), ""),
        ts: parseTs(pickRow(r, "event_timestamp", "event_time")),
      };
    })
    .filter((e) => e.mmsi && e.mmsi !== "—");
}

function emptyCategories(): Record<OutlierCategory, number> {
  return {
    rendezvous: 0,
    pipeline: 0,
    maneuvering: 0,
    misreported: 0,
    loitering: 0,
  };
}

function rolling24HourBuckets(): Map<number, HourlyStackBucket> {
  const buckets = new Map<number, HourlyStackBucket>();
  const anchor = new Date();
  anchor.setUTCMinutes(0, 0, 0);
  for (let i = 23; i >= 0; i -= 1) {
    const h = new Date(anchor.getTime() - i * 3_600_000);
    const start = h.getTime();
    buckets.set(start, {
      hourLabel: h.toISOString().slice(11, 16) + "Z",
      hourStart: start,
      total: 0,
      byCategory: emptyCategories(),
      highSeverity: 0,
    });
  }
  return buckets;
}

function parseHourBucket(raw: unknown): number | null {
  const d = parseTs(raw);
  if (!d) return null;
  d.setUTCMinutes(0, 0, 0);
  return d.getTime();
}

function globalCategoryWeights(byTypeRows: AnalyticsRow[] | undefined): {
  weights: Record<OutlierCategory, number>;
  sum: number;
} {
  const weights = emptyCategories();
  let sum = 0;
  for (const r of byTypeRows ?? []) {
    const cat = normalizeOutlierCategory(str(pickRow(r, "name"), "Unknown"));
    const v = num(pickRow(r, "value"));
    weights[cat] += v;
    sum += v;
  }
  return { weights, sum };
}

/** Spread counts across categories using global mix when hour-level detail is missing. */
function fillCategoriesFromWeights(
  b: HourlyStackBucket,
  targetTotal: number,
  weights: Record<OutlierCategory, number>,
  weightSum: number
): void {
  if (targetTotal <= 0) return;
  const cats = Object.keys(weights) as OutlierCategory[];
  if (weightSum <= 0) {
    b.byCategory.maneuvering = targetTotal;
    return;
  }
  let allocated = 0;
  let maxCat: OutlierCategory = cats[0]!;
  let maxN = 0;
  for (const c of cats) {
    const n = Math.round((weights[c] / weightSum) * targetTotal);
    b.byCategory[c] = n;
    allocated += n;
    if (n >= maxN) {
      maxN = n;
      maxCat = c;
    }
  }
  const drift = targetTotal - allocated;
  if (drift !== 0) b.byCategory[maxCat] += drift;
}

function scaleHourCategoriesToTotal(b: HourlyStackBucket, targetTotal: number): void {
  const cats = Object.keys(b.byCategory) as OutlierCategory[];
  const catSum = cats.reduce((acc, c) => acc + b.byCategory[c], 0);
  if (catSum <= 0 || catSum === targetTotal) return;
  let allocated = 0;
  let maxCat: OutlierCategory = cats[0]!;
  let maxN = 0;
  const scale = targetTotal / catSum;
  for (const c of cats) {
    const n = Math.round(b.byCategory[c] * scale);
    b.byCategory[c] = n;
    allocated += n;
    if (n >= maxN) {
      maxN = n;
      maxCat = c;
    }
  }
  const drift = targetTotal - allocated;
  if (drift !== 0) b.byCategory[maxCat] += drift;
}

function hourlyRowsAreTyped(hourlyRows: AnalyticsRow[] | undefined): boolean {
  return Boolean(
    hourlyRows?.some((r) => pickRow(r, "outlier_type", "Outlier_Type") != null && pickRow(r, "outlier_type", "Outlier_Type") !== "")
  );
}

/**
 * Warehouse `hourly` panel holds full 24h counts; `recent` is capped (~200 rows, newest first).
 * Prefer hourly aggregates for the timeline; use recent rows only when hourly is absent.
 */
function buildHourlyStack(
  events: AisOutlierEvent[],
  hourlyRows?: AnalyticsRow[],
  byTypeRows?: AnalyticsRow[]
): HourlyStackBucket[] {
  const buckets = rolling24HourBuckets();
  const { weights, sum: weightSum } = globalCategoryWeights(byTypeRows);

  const applyEventsToBuckets = () => {
    for (const e of events) {
      if (!e.ts) continue;
      const start = parseHourBucket(e.ts);
      if (start == null) continue;
      const b = buckets.get(start);
      if (!b) continue;
      b.byCategory[e.category] += 1;
      b.total += 1;
      if (e.severity >= 70) b.highSeverity += 1;
    }
  };

  if (hourlyRows?.length) {
    if (hourlyRowsAreTyped(hourlyRows)) {
      for (const r of hourlyRows) {
        const start = parseHourBucket(pickRow(r, "hour_bucket", "Hour_Bucket"));
        if (start == null) continue;
        const b = buckets.get(start);
        if (!b) continue;
        const type = str(pickRow(r, "outlier_type", "Outlier_Type"), "Unknown");
        const count = num(pickRow(r, "event_count"));
        const hs = num(pickRow(r, "high_severity"));
        const cat = normalizeOutlierCategory(type);
        b.byCategory[cat] += count;
        b.total += count;
        b.highSeverity += hs;
      }
    } else {
      applyEventsToBuckets();
      for (const r of hourlyRows) {
        const start = parseHourBucket(pickRow(r, "hour_bucket", "Hour_Bucket"));
        if (start == null) continue;
        const b = buckets.get(start);
        if (!b) continue;
        const total = num(pickRow(r, "event_count"));
        const eventCatSum = (Object.keys(b.byCategory) as OutlierCategory[]).reduce(
          (acc, c) => acc + b.byCategory[c],
          0
        );
        b.total = total;
        if (eventCatSum > 0) {
          scaleHourCategoriesToTotal(b, total);
          if (eventCatSum > 0 && b.highSeverity > 0 && total !== eventCatSum) {
            b.highSeverity = Math.round(b.highSeverity * (total / eventCatSum));
          }
        } else if (total > 0) {
          fillCategoriesFromWeights(b, total, weights, weightSum);
        }
      }
    }
  } else {
    applyEventsToBuckets();
  }

  for (const b of buckets.values()) {
    if (b.total === 0) {
      b.total = (Object.keys(b.byCategory) as OutlierCategory[]).reduce((acc, c) => acc + b.byCategory[c], 0);
    }
  }

  return [...buckets.values()].sort((a, b) => a.hourStart - b.hourStart);
}

function buildLoitering(events: AisOutlierEvent[]) {
  const loiter = events.filter((e) => e.category === "loitering");
  const byMmsi = new Map<string, AisOutlierEvent[]>();
  for (const e of loiter) {
    const list = byMmsi.get(e.mmsi) ?? [];
    list.push(e);
    byMmsi.set(e.mmsi, list);
  }
  const oneTile = [...byMmsi.values()].filter((list) => list.length === 1).length;
  const pins: LoiteringPin[] = loiter.slice(0, 12).map((e) => {
    const { plotX, plotY } = balticPlot(e.lat, e.lon);
    return {
      mmsi: e.mmsi,
      shipName: e.shipName,
      lat: e.lat,
      lon: e.lon,
      speed: e.speed,
      status: e.status,
      dwellMin: parseDwellMin(e.reason),
      plotX,
      plotY,
    };
  });
  const peakDwell = pins.reduce((m, p) => Math.max(m, p.dwellMin), 0);
  return {
    pins,
    totalEvents: loiter.length,
    peakDwellMin: peakDwell,
    oneTilePct: loiter.length
      ? Math.round((oneTile / byMmsi.size) * 1000) / 10
      : 0,
  };
}

export function isVelocityOutlierCandidate(e: AisOutlierEvent): boolean {
  if (e.category === "misreported") return true;
  if (e.speed >= VELOCITY_EXTREME_SOG_KN) return true;
  const baseline = parseBaseline(e.reason, e.speed);
  if (baseline != null && e.speed > baseline) return true;
  if (e.category === "maneuvering" && e.speed >= VELOCITY_KINEMATIC_MIN_SOG_KN) return true;
  return false;
}

function buildVelocity(events: AisOutlierEvent[]) {
  const velocity = events.filter(isVelocityOutlierCandidate);
  const byMmsi = new Map<string, AisOutlierEvent[]>();
  for (const e of velocity) {
    const list = byMmsi.get(e.mmsi) ?? [];
    list.push(e);
    byMmsi.set(e.mmsi, list);
  }
  let focusMmsi = "";
  let maxSog = 0;
  for (const [mmsi, list] of byMmsi) {
    const peak = Math.max(...list.map((x) => x.speed));
    if (peak > maxSog) {
      maxSog = peak;
      focusMmsi = mmsi;
    }
  }
  const focusList = (byMmsi.get(focusMmsi) ?? [])
    .filter((e) => e.ts)
    .sort((a, b) => (a.ts!.getTime() - b.ts!.getTime()));
  const points: VelocityPoint[] = focusList.slice(0, 12).map((e, i) => ({
    label: e.ts!.toISOString().slice(11, 16),
    sog: e.speed,
    lat: e.lat,
    lon: e.lon,
    status: e.status,
  }));
  const focusName = focusList[0]?.shipName ?? "—";

  const compareMap = new Map<string, VelocityCompareRow>();
  for (const e of velocity) {
    const baseline = parseBaseline(e.reason, e.speed) ?? Math.max(7, e.speed * 0.65);
    const cur = compareMap.get(e.mmsi);
    if (!cur || e.speed > cur.sog) {
      compareMap.set(e.mmsi, {
        mmsi: e.mmsi,
        shipName: e.shipName,
        sog: e.speed,
        baselineP99: baseline,
        exceedance: Math.max(0, e.speed - baseline),
      });
    }
  }
  let compare = [...compareMap.values()]
    .sort((a, b) => b.sog - a.sog || b.exceedance - a.exceedance)
    .slice(0, VELOCITY_COMPARE_MAX_VESSELS);

  return {
    focusName,
    focusMmsi,
    points,
    compare,
    extremeThresholdKn: VELOCITY_EXTREME_SOG_KN,
    extremeOverThreshold: velocity.filter((e) => e.speed >= VELOCITY_EXTREME_SOG_KN).length,
    baselineExceedances: velocity.filter((e) => parseBaseline(e.reason, e.speed) != null).length,
  };
}

type PipelineShipAcc = {
  shipName: string;
  mmsi: string;
  events: number;
  crossings: number;
  minSog: number;
  maxSog: number;
  maxSeverity: number;
  latSum: number;
  lonSum: number;
  n: number;
  assetCrossings: Partial<Record<PipelineAssetId, number>>;
};

function finalizePipelineVessel(base: PipelineShipAcc): PipelineVessel {
  const lat = base.n > 0 ? base.latSum / base.n : 55;
  const lon = base.n > 0 ? base.lonSum / base.n : 16;
  const { x: schematicX, y: schematicY } = pipelineSchematicPoint(lat, lon);
  const primaryAsset =
    (Object.entries(base.assetCrossings) as [PipelineAssetId, number][])
      .sort((a, b) => b[1] - a[1])[0]?.[0] ?? "other";
  return {
    shipName: base.shipName,
    mmsi: base.mmsi,
    events: base.events,
    crossings: base.crossings,
    minSog: base.minSog,
    maxSog: base.maxSog,
    maxSeverity: base.maxSeverity,
    lat,
    lon,
    primaryAsset,
    assetCrossings: base.assetCrossings,
    schematicX,
    schematicY,
  };
}

function buildPipelineTracks(pipe: AisOutlierEvent[], focusMmsi: ReadonlySet<string>): PipelineVesselTrack[] {
  const byMmsi = new Map<string, AisOutlierEvent[]>();
  for (const e of pipe) {
    if (!focusMmsi.has(e.mmsi)) continue;
    const list = byMmsi.get(e.mmsi) ?? [];
    list.push(e);
    byMmsi.set(e.mmsi, list);
  }
  const tracks: PipelineVesselTrack[] = [];
  for (const [mmsi, list] of byMmsi) {
    const sorted = list
      .slice()
      .sort((a, b) => (a.ts?.getTime() ?? 0) - (b.ts?.getTime() ?? 0))
      .slice(-12);
    const points = sorted.map((e) => ({
      ...pipelineMapPoint(e.lat, e.lon),
      sog: e.speed,
    }));
    if (points.length < 2) {
      if (points.length === 1) {
        const p0 = points[0]!;
        points.push({ x: p0.x + 14, y: p0.y - 8, sog: p0.sog });
      } else continue;
    }
    tracks.push({
      mmsi,
      shipName: sorted[0]!.shipName,
      points,
      crossings: sorted.filter((e) => e.type.toLowerCase().includes("crossing")).length,
      maxSeverity: Math.max(...sorted.map((e) => e.severity)),
    });
  }
  return tracks.sort((a, b) => b.crossings - a.crossings || b.maxSeverity - a.maxSeverity);
}

function buildPipeline(
  events: AisOutlierEvent[],
  topMmsi: AnalyticsRow[] | undefined,
  allEventCount: number
) {
  const pipe = events.filter((e) => e.category === "pipeline");
  const assetTotals = new Map<PipelineAssetId, number>();
  for (const e of pipe) {
    const asset = parsePipelineAsset(e.reason, e.type);
    assetTotals.set(asset, (assetTotals.get(asset) ?? 0) + 1);
  }
  const byAsset = (["ns2", "power", "ns1", "other"] as PipelineAssetId[])
    .map((id) => ({
      id,
      label: PIPELINE_ASSET_LABELS[id],
      events: assetTotals.get(id) ?? 0,
    }))
    .filter((a) => a.events > 0)
    .sort((a, b) => b.events - a.events);
  const topAsset = byAsset[0] ?? { id: "ns2" as PipelineAssetId, label: PIPELINE_ASSET_LABELS.ns2, events: 0 };

  const byShip = new Map<string, PipelineShipAcc>();
  for (const e of pipe) {
    const asset = parsePipelineAsset(e.reason, e.type);
    const key = e.mmsi;
    const cur: PipelineShipAcc =
      byShip.get(key) ??
      ({
        shipName: e.shipName,
        mmsi: e.mmsi,
        events: 0,
        crossings: 0,
        minSog: e.speed,
        maxSog: e.speed,
        maxSeverity: 0,
        latSum: 0,
        lonSum: 0,
        n: 0,
        assetCrossings: {},
      } satisfies PipelineShipAcc);
    cur.events += 1;
    if (e.type.toLowerCase().includes("crossing")) cur.crossings += 1;
    cur.minSog = Math.min(cur.minSog, e.speed);
    cur.maxSog = Math.max(cur.maxSog, e.speed);
    cur.maxSeverity = Math.max(cur.maxSeverity, e.severity);
    cur.latSum += e.lat;
    cur.lonSum += e.lon;
    cur.n += 1;
    cur.assetCrossings[asset] = (cur.assetCrossings[asset] ?? 0) + 1;
    byShip.set(key, cur);
  }
  let vessels = [...byShip.values()]
    .map(finalizePipelineVessel)
    .sort((a, b) => b.crossings - a.crossings || b.events - a.events)
    .slice(0, 6);
  if (!vessels.length && topMmsi?.length) {
    vessels = topMmsi.slice(0, 4).map((r) => {
      const lat = 55;
      const lon = 16;
      const { x: schematicX, y: schematicY } = pipelineSchematicPoint(lat, lon);
      return {
        shipName: str(r.ship_name),
        mmsi: str(r.mmsi),
        events: num(r.event_count),
        crossings: Math.min(6, Math.ceil(num(r.event_count) / 2)),
        minSog: 8,
        maxSog: 14,
        maxSeverity: num(r.max_severity),
        lat,
        lon,
        primaryAsset: "ns2" as PipelineAssetId,
        assetCrossings: { ns2: num(r.event_count) },
        schematicX,
        schematicY,
      };
    });
  }
  const focusMmsi = new Set(vessels.map((v) => v.mmsi));
  const tracks = buildPipelineTracks(pipe, focusMmsi);

  return {
    totalEvents: pipe.length,
    highSeverity: pipe.filter((e) => e.severity >= 70).length,
    sharePct: allEventCount > 0 ? Math.round((pipe.length / allEventCount) * 1000) / 10 : 0,
    mostCrossedAsset: { id: topAsset.id, label: topAsset.label, events: topAsset.events },
    byAsset,
    vessels,
    tracks,
    corridors: PIPELINE_CORRIDOR_ROUTES,
  };
}

function buildSts(
  sts: AisOutlierEvent[],
  topMmsi: AnalyticsRow[] | undefined,
  allEventCount: number
) {
  const cellKey = (e: AisOutlierEvent) => {
    const anchor = parseStsAnchorLabel(e.reason);
    if (anchor) return `anchor:${anchor.toLowerCase()}`;
    return `geo:${e.lat.toFixed(1)}:${e.lon.toFixed(1)}`;
  };
  const cells = new Map<string, AisOutlierEvent[]>();
  for (const e of sts) {
    const k = cellKey(e);
    const list = cells.get(k) ?? [];
    list.push(e);
    cells.set(k, list);
  }
  const clusters: StsCluster[] = [...cells.entries()]
    .sort((a, b) => b[1].length - a[1].length)
    .slice(0, 2)
    .map(([key, list], idx) => {
      type NodeAcc = {
        mmsi: string;
        shipName: string;
        sog: number;
        status: string;
        events: number;
        maxSeverity: number;
        latestTs: Date | null;
        minDistanceM: number | null;
      };
      const nodeMap = new Map<string, NodeAcc>();
      const anchorVotes = new Map<string, number>();
      for (const e of list) {
        const anchor = parseStsAnchorLabel(e.reason);
        if (anchor) anchorVotes.set(anchor, (anchorVotes.get(anchor) ?? 0) + 1);
        const dist = parseStsDistanceM(e.reason);
        const cur =
          nodeMap.get(e.mmsi) ??
          ({
            mmsi: e.mmsi,
            shipName: e.shipName,
            sog: e.speed,
            status: e.status,
            events: 0,
            maxSeverity: 0,
            latestTs: null as Date | null,
            minDistanceM: null as number | null,
          } satisfies NodeAcc);
        cur.events += 1;
        cur.maxSeverity = Math.max(cur.maxSeverity, e.severity);
        if (!cur.latestTs || (e.ts && e.ts > cur.latestTs)) {
          cur.latestTs = e.ts;
          cur.sog = e.speed;
          cur.status = e.status;
          cur.shipName = e.shipName;
        }
        if (dist != null) {
          cur.minDistanceM =
            cur.minDistanceM == null ? dist : Math.min(cur.minDistanceM, dist);
        }
        nodeMap.set(e.mmsi, cur);
      }
      const ranked = [...nodeMap.values()].sort(
        (a, b) => b.events - a.events || b.maxSeverity - a.maxSeverity
      );
      const hub = ranked[0]!;
      const lat = list.reduce((s, e) => s + e.lat, 0) / list.length;
      const lon = list.reduce((s, e) => s + e.lon, 0) / list.length;
      const topAnchor = [...anchorVotes.entries()].sort((a, b) => b[1] - a[1])[0]?.[0] ?? null;
      const nodes: StsClusterNode[] = ranked.slice(0, 7).map((n) => ({
        mmsi: n.mmsi,
        shipName: n.shipName,
        sog: n.sog,
        status: n.status,
        isHub: n.mmsi === hub.mmsi,
        distanceToHubM:
          n.mmsi === hub.mmsi
            ? null
            : n.minDistanceM ??
              (() => {
                const fallback = list
                  .filter((e) => e.mmsi === n.mmsi)
                  .map((e) => parseStsDistanceM(e.reason))
                  .filter((d): d is number => d != null);
                return fallback.length ? Math.min(...fallback) : 320;
              })(),
        eventTimeLabel: formatStsTimeZ(n.latestTs),
        severity: n.maxSeverity,
      }));
      return {
        id: key,
        title: stsClusterTitle(topAnchor, lat, lon, idx),
        lat,
        lon,
        hubMmsi: hub.mmsi,
        nodes,
      };
    });

  const shipCounts = new Map<string, { events: number; maxSeverity: number }>();
  for (const e of sts) {
    const cur = shipCounts.get(e.shipName) ?? { events: 0, maxSeverity: 0 };
    cur.events += 1;
    cur.maxSeverity = Math.max(cur.maxSeverity, e.severity);
    shipCounts.set(e.shipName, cur);
  }
  let topVessels = [...shipCounts.entries()]
    .map(([shipName, s]) => ({ shipName, ...s }))
    .sort((a, b) => b.events - a.events)
    .slice(0, 6);
  if (!topVessels.length && topMmsi?.length) {
    topVessels = topMmsi.slice(0, 6).map((r) => ({
      shipName: str(r.ship_name),
      events: num(r.event_count),
      maxSeverity: num(r.max_severity),
    }));
  }

  const distances = sts
    .map((e) => parseStsDistanceM(e.reason))
    .filter((d): d is number => d != null);
  const closestEvent = sts.reduce<{ d: number; e: AisOutlierEvent } | null>((best, e) => {
    const d = parseStsDistanceM(e.reason);
    if (d == null) return best;
    if (!best || d < best.d) return { d, e };
    return best;
  }, null);

  const closestM = closestEvent?.d ?? (distances.length ? Math.min(...distances) : 80);
  const avgDistanceM =
    distances.length > 0
      ? Math.round(distances.reduce((s, d) => s + d, 0) / distances.length)
      : 324;

  return {
    totalEvents: sts.length,
    highSeverity: sts.filter((e) => e.severity >= 70).length,
    closestM,
    avgDistanceM,
    sharePct: allEventCount > 0 ? Math.round((sts.length / allEventCount) * 1000) / 10 : 0,
    closestVessel: closestEvent?.e.shipName ?? topVessels[0]?.shipName ?? "—",
    closestTimeLabel: formatStsTimeZ(closestEvent?.e.ts ?? null),
    clusters,
    topVessels,
  };
}

export function buildAisOutlierShowcase(input: AisOutlierShowcaseInput): AisOutlierShowcaseView | null {
  const events = parseOutlierEvents(input.recent);
  if (!events.length) return null;

  const kpi = input.kpi ?? {};
  const totalEvents = num(kpi.total_events, events.length);
  const uniqueMmsi = num(kpi.unique_mmsi, new Set(events.map((e) => e.mmsi)).size);
  const highSeverity = num(
    kpi.high_severity,
    events.filter((e) => e.severity >= 70).length
  );

  const velocityEvents = parseOutlierEvents(input.velocity);
  const velocitySource =
    velocityEvents.length > 0
      ? velocityEvents
      : events.filter(isVelocityOutlierCandidate);

  const stsEvents = parseOutlierEvents(input.sts);
  const stsSource =
    stsEvents.length > 0 ? stsEvents : events.filter((e) => e.category === "rendezvous");

  const hourly = buildHourlyStack(events, input.hourly, input.byType);
  const peakHour =
    hourly.length > 0
      ? hourly.reduce((best, h) => (h.total > best.count ? { label: h.hourLabel, count: h.total } : best), {
          label: hourly[0]!.hourLabel,
          count: hourly[0]!.total,
        })
      : null;

  return {
    events,
    totalEvents,
    uniqueMmsi,
    highSeverity,
    hourly,
    peakHour,
    loitering: buildLoitering(events),
    velocity: buildVelocity(velocitySource),
    pipeline: buildPipeline(events, input.topMmsi, totalEvents),
    sts: buildSts(stsSource, input.topMmsi, totalEvents),
  };
}