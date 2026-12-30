/** Sanctions analytics showcase — derived from sanctioned-analytics API panels. */

export type RegistryRow = Record<string, unknown>;

export type SanctionedShowcaseInput = {
  kpi?: RegistryRow;
  registry?: RegistryRow[];
  destinationHistory?: RegistryRow[];
  topRoutes?: RegistryRow[];
  byFlag?: RegistryRow[];
};

export type PortRank = { port: string; volume: number; risk: "critical" | "moderate" | "low" };

export type RouteFlow = { from: string; to: string; value: number };

export type VesselCard = {
  name: string;
  mmsi: string;
  flag: string;
  vesselType: string;
  destination: string;
  latestAis: string | null;
  lat: number | null;
  lon: number | null;
  speed?: number;
};

export type FlagJurisdiction = {
  flag: string;
  code: string;
  count: number;
  pct: number;
  activeAis: number;
  dark: number;
  authority: string;
};

export type VesselTypeSegment = {
  label: string;
  count: number;
  pct: number;
  color: string;
  examples: string[];
};

export type SanctionedShowcaseView = {
  totalListed: number;
  withAis: number;
  darkCount: number;
  darkPct: number;
  activePct: number;
  ports: PortRank[];
  routes: RouteFlow[];
  activeVessels: VesselCard[];
  darkVessels: VesselCard[];
  flags: FlagJurisdiction[];
  matrix: { ruEu: number; lrOfac: number };
  typeSegments: VesselTypeSegment[];
  gapBuckets: { label: string; count: number; tone: "active" | "warn" | "alert" }[];
  countryExposure: { country: string; signals: number; pct: number }[];
};

const BALTIC = { latMin: 53.8, latMax: 59.8, lonMin: 10.6, lonMax: 22.5 };

/** Wider extent for sanctions geo map (includes Gulf of Finland east). */
export const SANCTIONS_MAP_EXTENT = { latMin: 53.5, latMax: 60.4, lonMin: 10.5, lonMax: 30.5 };

export const BALTIC_PORT_COORDS: Record<string, { lat: number; lon: number; country: string }> = {
  Ventspils: { lat: 57.39, lon: 21.56, country: "LV" },
  Liepāja: { lat: 56.51, lon: 21.01, country: "LV" },
  Liepaja: { lat: 56.51, lon: 21.01, country: "LV" },
  Bolderāja: { lat: 57.03, lon: 24.05, country: "LV" },
  Bolderaja: { lat: 57.03, lon: 24.05, country: "LV" },
  Helsinki: { lat: 60.17, lon: 24.96, country: "FI" },
  Rostock: { lat: 54.09, lon: 12.13, country: "DE" },
  Primorsk: { lat: 60.35, lon: 28.74, country: "RU" },
  Gdynia: { lat: 54.53, lon: 18.55, country: "PL" },
  Sassnitz: { lat: 54.51, lon: 13.64, country: "DE" },
  Turku: { lat: 60.45, lon: 22.27, country: "FI" },
  "St. Petersburg": { lat: 59.93, lon: 30.2, country: "RU" },
  "Gdańsk": { lat: 54.35, lon: 18.66, country: "PL" },
  Gdansk: { lat: 54.35, lon: 18.66, country: "PL" },
  Ustka: { lat: 54.58, lon: 16.86, country: "PL" },
  Paldiski: { lat: 59.35, lon: 24.08, country: "EE" },
  Stralsund: { lat: 54.31, lon: 13.09, country: "DE" },
  Nynäshamn: { lat: 58.91, lon: 17.95, country: "SE" },
  Nynashamn: { lat: 58.91, lon: 17.95, country: "SE" },
  Mariehamn: { lat: 60.1, lon: 19.94, country: "AX" },
  Tallinn: { lat: 59.45, lon: 24.75, country: "EE" },
};

export function lookupBalticPort(portName: string): { lat: number; lon: number; country: string } | null {
  const direct = BALTIC_PORT_COORDS[portName];
  if (direct) return direct;
  const norm = portName.trim().toLowerCase();
  for (const [name, geo] of Object.entries(BALTIC_PORT_COORDS)) {
    if (name.toLowerCase() === norm) return geo;
  }
  return null;
}

export function balticPlot(lat: number, lon: number): { plotX: number; plotY: number } {
  const x = ((lon - BALTIC.lonMin) / (BALTIC.lonMax - BALTIC.lonMin)) * 100;
  const y = (1 - (lat - BALTIC.latMin) / (BALTIC.latMax - BALTIC.latMin)) * 100;
  return { plotX: Math.min(100, Math.max(0, x)), plotY: Math.min(100, Math.max(0, y)) };
}

export function sanctionsMapPlot(lat: number, lon: number): { plotX: number; plotY: number } {
  const m = SANCTIONS_MAP_EXTENT;
  const x = ((lon - m.lonMin) / (m.lonMax - m.lonMin)) * 100;
  const y = (1 - (lat - m.latMin) / (m.latMax - m.latMin)) * 100;
  return { plotX: Math.min(100, Math.max(0, x)), plotY: Math.min(100, Math.max(0, y)) };
}

const SVG_MAP = { w: 520, h: 300, pad: { l: 28, t: 28, r: 16, b: 22 } };

export function sanctionsMapSvgPoint(lat: number, lon: number): { x: number; y: number } {
  const { plotX, plotY } = sanctionsMapPlot(lat, lon);
  const innerW = SVG_MAP.w - SVG_MAP.pad.l - SVG_MAP.pad.r;
  const innerH = SVG_MAP.h - SVG_MAP.pad.t - SVG_MAP.pad.b;
  return {
    x: SVG_MAP.pad.l + (plotX / 100) * innerW,
    y: SVG_MAP.pad.t + (plotY / 100) * innerH,
  };
}

/** Quadratic arc between map points (bow offsets perpendicular to chord). */
export function sanctionsMapFlowArc(
  from: { x: number; y: number },
  to: { x: number; y: number },
  bow = 0.22
): string {
  const mx = (from.x + to.x) / 2;
  const my = (from.y + to.y) / 2;
  const dx = to.x - from.x;
  const dy = to.y - from.y;
  const len = Math.hypot(dx, dy) || 1;
  const bend = len * bow;
  const cx = mx + (-dy / len) * bend;
  const cy = my + (dx / len) * bend;
  return `M ${from.x} ${from.y} Q ${cx} ${cy} ${to.x} ${to.y}`;
}

export function parseRouteLegName(name: string): { from: string; to: string } {
  const parts = name.split(/\s*(?:→|->|—|–)\s*/).map((s) => s.trim());
  if (parts.length >= 2) return { from: parts[0], to: parts[1] };
  return { from: name, to: name };
}

function str(v: unknown, fb = "—"): string {
  return v == null || v === "" ? fb : String(v);
}

function num(v: unknown, fb = 0): number {
  const n = typeof v === "number" ? v : Number(v);
  return Number.isFinite(n) ? n : fb;
}

function flagCode(flag: string): string {
  const f = flag.toLowerCase();
  if (f.includes("russia")) return "RU";
  if (f.includes("liberia")) return "LR";
  return flag.slice(0, 2).toUpperCase();
}

function isActiveAis(ts: string | null): boolean {
  if (!ts) return false;
  const t = Date.parse(ts);
  if (!Number.isFinite(t)) return false;
  return Date.now() - t < 24 * 3600 * 1000;
}

function daysSince(ts: string | null): number {
  if (!ts) return 365;
  const t = Date.parse(ts);
  if (!Number.isFinite(t)) return 365;
  return Math.max(0, (Date.now() - t) / (86400 * 1000));
}

function portRisk(rank: number, volume: number): PortRank["risk"] {
  if (rank < 4 || volume >= 800) return "critical";
  if (rank < 8 || volume >= 300) return "moderate";
  return "low";
}

function normalizeTypeSegment(type: string): { label: string; color: string } {
  const t = type.toLowerCase();
  if (t.includes("crude")) return { label: "Crude oil tankers", color: "#ef5350" };
  if (t.includes("chemical")) return { label: "Chemical / products tankers", color: "#ff9800" };
  if (t.includes("product")) return { label: "Products tankers", color: "#ffb74d" };
  if (t.includes("floating") || t.includes("fsu")) return { label: "Floating storage units", color: "#4dd0e1" };
  if (t.includes("defense") || t.includes("cargo")) return { label: "Defense / special cargo", color: "#90a4ae" };
  return { label: "General tankers", color: "#dce775" };
}

const COUNTRY_PORTS: Record<string, string[]> = {
  Latvia: ["Ventspils", "Liepāja", "Bolderāja"],
  Finland: ["Helsinki", "Turku", "Mariehamn"],
  Germany: ["Rostock", "Sassnitz", "Stralsund"],
  Russia: ["Primorsk", "St. Petersburg"],
  Poland: ["Gdynia", "Gdańsk", "Ustka"],
  Estonia: ["Paldiski"],
  Sweden: ["Nynäshamn"],
};

export function buildSanctionedShowcase(input: SanctionedShowcaseInput): SanctionedShowcaseView | null {
  const registry = input.registry ?? [];
  if (!registry.length) return null;

  const totalListed = num(input.kpi?.total_listed, registry.length);
  const withAis = num(input.kpi?.with_ais, registry.filter((r) => r.latest_ais_time).length);

  const vessels: VesselCard[] = registry.map((r) => ({
    name: str(r.name),
    mmsi: str(r.mmsi),
    flag: str(r.flag),
    vesselType: str(r.vessel_type),
    destination: str(r.destination),
    latestAis: r.latest_ais_time ? str(r.latest_ais_time) : null,
    lat: r.latest_latitude != null ? num(r.latest_latitude) : null,
    lon: r.latest_longitude != null ? num(r.latest_longitude) : null,
  }));

  const activeVessels = vessels.filter((v) => isActiveAis(v.latestAis));
  const darkVessels = vessels.filter((v) => !isActiveAis(v.latestAis));
  const darkCount = darkVessels.length;
  const darkPct = Math.round((darkCount / totalListed) * 1000) / 10;
  const activePct = Math.round((activeVessels.length / totalListed) * 1000) / 10;

  const ports = (input.destinationHistory ?? [])
    .map((r) => ({ port: str(r.name), volume: num(r.value) }))
    .sort((a, b) => b.volume - a.volume);
  const portRanks: PortRank[] = ports.map((p, i) => ({
    ...p,
    risk: portRisk(i, p.volume),
  }));

  const routes: RouteFlow[] = (input.topRoutes ?? []).map((r) => {
    const name = str(r.name);
    const { from, to } = parseRouteLegName(name);
    return { from, to, value: num(r.value) };
  });

  const flagGroups = new Map<string, VesselCard[]>();
  for (const v of vessels) {
    const list = flagGroups.get(v.flag) ?? [];
    list.push(v);
    flagGroups.set(v.flag, list);
  }
  const flags: FlagJurisdiction[] = [...flagGroups.entries()].map(([flag, list]) => {
    const activeAis = list.filter((v) => isActiveAis(v.latestAis)).length;
    const code = flagCode(flag);
    return {
      flag,
      code,
      count: list.length,
      pct: Math.round((list.length / totalListed) * 1000) / 10,
      activeAis,
      dark: list.length - activeAis,
      authority: code === "RU" ? "EU Article 4x" : "OFAC E.O. 14024",
    };
  });

  let ruEu = 0;
  let lrOfac = 0;
  for (const v of vessels) {
    const code = flagCode(v.flag);
    const linked = registry.find((r) => str(r.name) === v.name);
    const reason = str(linked?.sanction_reason ?? linked?.linked_to, "").toLowerCase();
    if (code === "RU" || reason.includes("eu")) ruEu += 1;
    if (code === "LR" || reason.includes("ofac") || reason.includes("14024")) lrOfac += 1;
  }

  const typeMap = new Map<string, { count: number; names: string[]; meta: ReturnType<typeof normalizeTypeSegment> }>();
  for (const v of vessels) {
    const meta = normalizeTypeSegment(v.vesselType);
    const cur = typeMap.get(meta.label) ?? { count: 0, names: [], meta };
    cur.count += 1;
    if (cur.names.length < 8) cur.names.push(v.name);
    typeMap.set(meta.label, cur);
  }
  const typeSegments: VesselTypeSegment[] = [...typeMap.values()]
    .map(({ count, names, meta }) => ({
      label: meta.label,
      count,
      pct: Math.round((count / totalListed) * 1000) / 10,
      color: meta.color,
      examples: names,
    }))
    .sort((a, b) => b.count - a.count);

  const gapBuckets = [
    { label: "Active (<1 hr)", count: activeVessels.length, tone: "active" as const },
    { label: "Short-term gap (1–7 d)", count: vessels.filter((v) => {
      const d = daysSince(v.latestAis);
      return d >= 1 && d < 7;
    }).length, tone: "warn" as const },
    { label: "Extended (7–30 d)", count: vessels.filter((v) => {
      const d = daysSince(v.latestAis);
      return d >= 7 && d < 30;
    }).length, tone: "warn" as const },
    { label: "Dark fleet (>30 d)", count: vessels.filter((v) => daysSince(v.latestAis) >= 30 && daysSince(v.latestAis) < 180).length, tone: "alert" as const },
    { label: "Chronic / off-grid (>180 d)", count: vessels.filter((v) => daysSince(v.latestAis) >= 180).length, tone: "alert" as const },
  ];

  const portVol = new Map(ports.map((p) => [p.port, p.volume]));
  const totalSignals = ports.reduce((s, p) => s + p.volume, 0) || 1;
  const countryExposure = Object.entries(COUNTRY_PORTS).map(([country, names]) => {
    const signals = names.reduce((s, n) => s + (portVol.get(n) ?? 0), 0);
    return {
      country,
      signals,
      pct: Math.round((signals / totalSignals) * 1000) / 10,
    };
  }).filter((c) => c.signals > 0).sort((a, b) => b.signals - a.signals);

  return {
    totalListed,
    withAis,
    darkCount,
    darkPct,
    activePct,
    ports: portRanks,
    routes,
    activeVessels,
    darkVessels,
    flags,
    matrix: { ruEu, lrOfac },
    typeSegments,
    gapBuckets,
    countryExposure,
  };
}