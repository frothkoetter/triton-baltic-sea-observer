/** Red Fleet operational showcase — derived from rus_fleet registry + unit disposition. */

export type RusRegistryRow = Record<string, unknown>;
export type RusUnitRow = Record<string, unknown>;

export type RedFleetUnit = {
  mmsi: string;
  /** Display name (rus_fleet.name / unit_name / ship_name). */
  name: string;
  vesselName: string;
  unitClass: string;
  homeBase: string;
  category: string;
  missionState: string;
  crew: number;
  yearInService: number;
  distHomeKm: number;
  maxSog24h: number;
  avgSog24h: number;
  activity: string;
};

export const RUS_CATEGORY_COLORS: Record<string, string> = {
  corvette: "#4FC3F7",
  "landing ship": "#FF9800",
  submarine: "#66BB6A",
  support: "#F06292",
  patrol: "#FFD54F",
  frigate: "#42A5F5",
  minesweeper: "#26A69A",
  other: "#8B9CAB",
};

export const RUS_BASE_COLORS: Record<string, string> = {
  Baltiysk: "#26C6DA",
  Kronstadt: "#66BB6A",
  Primorsk: "#AB47BC",
  "Vistula Lagoon": "#FFCA28",
};

const MISSION_ELIGIBLE = /eligible/i;
const CURRENT_YEAR = 2026;

export function normalizeRusCategory(raw: string): string {
  const s = raw.toLowerCase().trim();
  if (s.includes("corvette")) return "corvette";
  if (s.includes("landing")) return "landing ship";
  if (s.includes("submarine")) return "submarine";
  if (s.includes("support")) return "support";
  if (s.includes("patrol")) return "patrol";
  if (s.includes("frigate")) return "frigate";
  if (s.includes("minesweep") || s.includes("sonya")) return "minesweeper";
  return s || "other";
}

function num(v: unknown, fallback = 0): number {
  const n = Number(v);
  return Number.isFinite(n) ? n : fallback;
}

function str(v: unknown, fallback = ""): string {
  return v == null ? fallback : String(v).trim();
}

export function mergeRedFleetUnits(
  registry: RusRegistryRow[],
  disposition: RusUnitRow[]
): RedFleetUnit[] {
  const byMmsi = new Map(registry.map((r) => [str(r.mmsi), r]));
  const rows = disposition.length ? disposition : registry;
  return rows.map((d) => {
    const mmsi = str(d.mmsi ?? d.MMSI);
    const reg = byMmsi.get(mmsi);
    const vesselName = str(
      d.ship_name ?? d.unit_name ?? reg?.name ?? d.name ?? reg?.ship_name
    );
    const name = vesselName;
    const unitClass = str(d.unit_class ?? d.class ?? reg?.class);
    const homeBase = str(d.home_base ?? reg?.home_base, "—");
    const category = normalizeRusCategory(str(d.vessel_category ?? reg?.vessel_category, "other"));
    const missionState = str(
      reg?.default_mission_state ?? d.default_mission_state,
      "Home Standby"
    );
    return {
      mmsi,
      name,
      vesselName,
      unitClass,
      homeBase,
      category,
      missionState,
      crew: num(reg?.besatzung ?? d.besatzung, 0),
      yearInService: num(reg?.jahr_in_dienst ?? d.jahr_in_dienst, 0),
      distHomeKm: num(d.dist_home_km),
      maxSog24h: num(d.max_sog_24h),
      avgSog24h: num(d.avg_sog_24h),
      activity: str(d.activity, "Transit"),
    };
  });
}

export type CountEntry = { id: string; label: string; count: number; color?: string };

export type ProjectClassBar = {
  projectLabel: string;
  category: string;
  color: string;
  units: { name: string; crew: number }[];
};

export type SankeyLink = { source: string; target: string; value: number };

export type DeploymentFlowNode = {
  id: string;
  label: string;
  count: number;
  pct: number;
  color: string;
  unitNames: string[];
};

export type DeploymentFlowView = {
  homeBases: DeploymentFlowNode[];
  categories: DeploymentFlowNode[];
  missions: DeploymentFlowNode[];
  links01: SankeyLink[];
  links12: SankeyLink[];
  summary: {
    totalUnits: number;
    underwayCount: number;
    underwayPct: number;
    missionEligible: number;
    missionEligiblePct: number;
    missionStandby: number;
    missionStandbyPct: number;
    longDistance: { thresholdKm: number; count: number; names: string[] };
  };
};

export type RadarSeries = {
  category: string;
  color: string;
  metrics: { axis: string; value: number }[];
};

export type SpeedPoint = {
  mmsi: string;
  name: string;
  vesselName: string;
  unitClass: string;
  category: string;
  distKm: number;
  maxSog: number;
  avgSog: number;
  color: string;
};

export type SpeedScatterPoint = SpeedPoint & {
  /** X position for the scatter chart (true distance or clipped to axis max). */
  plotDistKm: number;
  isDistOutlier: boolean;
};

export type SpeedScatterLayout = {
  points: SpeedScatterPoint[];
  /** Upper bound of the distance axis (km). */
  axisMaxKm: number;
  outlierCount: number;
};

export type SogBucket = { label: string; count: number; names: string[] };

export type RedFleetShowcaseView = {
  units: RedFleetUnit[];
  totalUnits: number;
  totalCrew: number;
  transitPct: number;
  restrictedCount: number;
  missionEligible: number;
  missionStandby: number;
  projectBars: ProjectClassBar[];
  baseMix: CountEntry[];
  categoryMix: CountEntry[];
  deploymentSankey: {
    bases: CountEntry[];
    categories: CountEntry[];
    missions: CountEntry[];
    links01: SankeyLink[];
    links12: SankeyLink[];
  };
  deploymentFlow: DeploymentFlowView;
  radarSeries: RadarSeries[];
  speedPoints: SpeedPoint[];
  speedScatter: SpeedScatterLayout;
  sogBuckets: SogBucket[];
  topTransit: { name: string; maxSog: number }[];
  crewByCategory: { category: string; color: string; units: { name: string; crew: number }[] }[];
  commissioning: { year: number; name: string; category: string; color: string }[];
};

const RADAR_AXES = [
  "Operational speed",
  "Crew complement",
  "Service years",
  "Base proximity",
  "Mission eligibility",
] as const;

function countBy<T>(items: T[], keyFn: (t: T) => string): Map<string, number> {
  const m = new Map<string, number>();
  for (const item of items) {
    const k = keyFn(item);
    m.set(k, (m.get(k) ?? 0) + 1);
  }
  return m;
}

function entriesFromMap(
  totals: Map<string, number>,
  labelFn?: (id: string) => string,
  colorFn?: (id: string) => string | undefined
): CountEntry[] {
  return [...totals.entries()]
    .sort((a, b) => b[1] - a[1])
    .map(([id, count]) => ({
      id,
      label: labelFn?.(id) ?? id,
      count,
      color: colorFn?.(id),
    }));
}

const LONG_RANGE_KM = 1000;

export function formatRedFleetBaseLabel(homeBase: string): string {
  const s = homeBase.trim();
  if (!s || s === "—") return "Unknown base";
  if (/base/i.test(s)) return s;
  return `${s} Base`;
}

export function titleCategory(category: string): string {
  if (!category) return "Other";
  return category
    .split(" ")
    .map((w) => w.charAt(0).toUpperCase() + w.slice(1))
    .join(" ");
}

function flowNodesFor(
  units: RedFleetUnit[],
  total: number,
  keyFn: (u: RedFleetUnit) => string,
  labelFn: (id: string) => string,
  colorFn: (id: string) => string
): DeploymentFlowNode[] {
  const groups = new Map<string, RedFleetUnit[]>();
  for (const u of units) {
    const id = keyFn(u);
    const list = groups.get(id) ?? [];
    list.push(u);
    groups.set(id, list);
  }
  return [...groups.entries()]
    .sort((a, b) => b[1].length - a[1].length)
    .map(([id, list]) => ({
      id,
      label: labelFn(id),
      count: list.length,
      pct: total ? Math.round((list.length / total) * 1000) / 10 : 0,
      color: colorFn(id),
      unitNames: list.map((u) => u.name).sort((a, b) => a.localeCompare(b)),
    }));
}

export function buildDeploymentFlowView(
  units: RedFleetUnit[],
  opts: {
    totalUnits: number;
    transitPct: number;
    missionEligible: number;
    missionStandby: number;
    links01: SankeyLink[];
    links12: SankeyLink[];
  }
): DeploymentFlowView {
  const { totalUnits, transitPct, missionEligible, missionStandby, links01, links12 } = opts;
  const underwayCount = Math.round((transitPct / 100) * totalUnits);
  const longDistanceUnits = units
    .filter((u) => u.distHomeKm > LONG_RANGE_KM)
    .sort((a, b) => b.distHomeKm - a.distHomeKm);

  return {
    homeBases: flowNodesFor(
      units,
      totalUnits,
      (u) => u.homeBase,
      formatRedFleetBaseLabel,
      (id) => RUS_BASE_COLORS[id] ?? "#5C6BC0"
    ),
    categories: flowNodesFor(
      units,
      totalUnits,
      (u) => u.category,
      titleCategory,
      (id) => RUS_CATEGORY_COLORS[id] ?? RUS_CATEGORY_COLORS.other
    ),
    missions: flowNodesFor(
      units,
      totalUnits,
      (u) => (MISSION_ELIGIBLE.test(u.missionState) ? "Eligible Mission" : "Home Standby"),
      (id) => id,
      (id) => (id === "Eligible Mission" ? "#26C6DA" : "#FF9800")
    ),
    links01,
    links12,
    summary: {
      totalUnits,
      underwayCount,
      underwayPct: transitPct,
      missionEligible,
      missionEligiblePct: totalUnits ? Math.round((missionEligible / totalUnits) * 1000) / 10 : 0,
      missionStandby,
      missionStandbyPct: totalUnits ? Math.round((missionStandby / totalUnits) * 1000) / 10 : 0,
      longDistance: {
        thresholdKm: LONG_RANGE_KM,
        count: longDistanceUnits.length,
        names: longDistanceUnits.map((u) => u.name),
      },
    },
  };
}

function buildSankeyLinks(
  units: RedFleetUnit[],
  a: (u: RedFleetUnit) => string,
  b: (u: RedFleetUnit) => string
): SankeyLink[] {
  const m = new Map<string, number>();
  for (const u of units) {
    const key = `${a(u)}\0${b(u)}`;
    m.set(key, (m.get(key) ?? 0) + 1);
  }
  return [...m.entries()].map(([key, value]) => {
    const [source, target] = key.split("\0");
    return { source, target, value };
  });
}

function quantile(sorted: number[], p: number): number {
  if (!sorted.length) return 0;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.floor(p * (sorted.length - 1))));
  return sorted[idx]!;
}

/** Distance axis that ignores long-range outliers (e.g. submarines far from home). */
export function buildSpeedScatterLayout(points: SpeedPoint[]): SpeedScatterLayout {
  if (!points.length) {
    return { points: [], axisMaxKm: 100, outlierCount: 0 };
  }
  const distances = points.map((p) => p.distKm).sort((a, b) => a - b);
  const q1 = quantile(distances, 0.25);
  const q3 = quantile(distances, 0.75);
  const iqr = q3 - q1 || Math.max(q3, 10);
  const fence = q3 + 1.5 * iqr;
  const inBand = distances.filter((d) => d <= fence);
  const bandMax = inBand.length ? Math.max(...inBand) : q3;
  const axisMaxKm = Math.max(40, Math.ceil((bandMax * 1.12 + 8) / 10) * 10);

  let outlierSlot = 0;
  const scatterPoints: SpeedScatterPoint[] = points.map((p) => {
    const isDistOutlier = p.distKm > axisMaxKm;
    const plotDistKm = isDistOutlier
      ? axisMaxKm - 4 - (outlierSlot++ % 4) * 5
      : p.distKm;
    return {
      ...p,
      plotDistKm,
      isDistOutlier,
    };
  });

  const outlierCount = scatterPoints.filter((p) => p.isDistOutlier).length;
  return { points: scatterPoints, axisMaxKm, outlierCount };
}

function sogBuckets(units: RedFleetUnit[]): SogBucket[] {
  const defs: { label: string; min: number; max: number }[] = [
    { label: "25+ kn", min: 25, max: Infinity },
    { label: "20–25 kn", min: 20, max: 25 },
    { label: "15–20 kn", min: 15, max: 20 },
    { label: "10–15 kn", min: 10, max: 15 },
    { label: "<10 kn", min: 0, max: 10 },
  ];
  return defs.map(({ label, min, max }) => {
    const matched = units.filter((u) => u.maxSog24h >= min && u.maxSog24h < max);
    return { label, count: matched.length, names: matched.map((u) => u.name) };
  });
}

export function buildRedFleetShowcase(
  registry: RusRegistryRow[],
  disposition: RusUnitRow[],
  restrictedCount = 0
): RedFleetShowcaseView {
  const units = mergeRedFleetUnits(registry, disposition);
  const totalUnits = units.length;
  const totalCrew = units.reduce((s, u) => s + u.crew, 0);
  const transit = units.filter((u) => u.activity === "Transit" || u.maxSog24h >= 4).length;
  const transitPct = totalUnits ? Math.round((transit / totalUnits) * 100) : 0;
  const missionEligible = units.filter((u) => MISSION_ELIGIBLE.test(u.missionState)).length;
  const missionStandby = totalUnits - missionEligible;

  const byProject = new Map<string, RedFleetUnit[]>();
  for (const u of units) {
    const key = u.unitClass || "Unknown";
    const list = byProject.get(key) ?? [];
    list.push(u);
    byProject.set(key, list);
  }
  const projectBars: ProjectClassBar[] = [...byProject.entries()]
    .sort((a, b) => b[1].length - a[1].length)
    .map(([projectLabel, list]) => {
      const category = list[0]?.category ?? "other";
      return {
        projectLabel,
        category,
        color: RUS_CATEGORY_COLORS[category] ?? RUS_CATEGORY_COLORS.other,
        units: list.map((u) => ({ name: u.name, crew: u.crew || 1 })),
      };
    });

  const baseTotals = countBy(units, (u) => u.homeBase);
  const categoryTotals = countBy(units, (u) => u.category);
  const missionTotals = countBy(units, (u) =>
    MISSION_ELIGIBLE.test(u.missionState) ? "Eligible Mission" : "Home Standby"
  );

  const baseMix = entriesFromMap(
    baseTotals,
    undefined,
    (id) => RUS_BASE_COLORS[id] ?? "#5C6BC0"
  );
  const categoryMix = entriesFromMap(
    categoryTotals,
    (id) => id.charAt(0).toUpperCase() + id.slice(1),
    (id) => RUS_CATEGORY_COLORS[id] ?? RUS_CATEGORY_COLORS.other
  );
  const missions = entriesFromMap(missionTotals, undefined, (id) =>
    id === "Eligible Mission" ? "#26C6DA" : "#FF9800"
  );

  const links01 = buildSankeyLinks(units, (u) => u.homeBase, (u) => u.category);
  const links12 = buildSankeyLinks(units, (u) => u.category, (u) =>
    MISSION_ELIGIBLE.test(u.missionState) ? "Eligible Mission" : "Home Standby"
  );
  const deploymentSankey = {
    bases: baseMix,
    categories: categoryMix,
    missions,
    links01,
    links12,
  };
  const deploymentFlow = buildDeploymentFlowView(units, {
    totalUnits,
    transitPct,
    missionEligible,
    missionStandby,
    links01,
    links12,
  });

  const categories = [...new Set(units.map((u) => u.category))];
  const maxSog = Math.max(...units.map((u) => u.maxSog24h), 1);
  const maxCrew = Math.max(...units.map((u) => u.crew), 1);
  const maxDist = Math.max(...units.map((u) => u.distHomeKm), 1);

  const radarSeries: RadarSeries[] = categories.map((category) => {
    const group = units.filter((u) => u.category === category);
    const avgSog = group.reduce((s, u) => s + u.maxSog24h, 0) / group.length;
    const avgCrew = group.reduce((s, u) => s + u.crew, 0) / group.length;
    const avgAge = group.reduce((s, u) => s + (CURRENT_YEAR - u.yearInService), 0) / group.length;
    const avgDist = group.reduce((s, u) => s + u.distHomeKm, 0) / group.length;
    const elig = group.filter((u) => MISSION_ELIGIBLE.test(u.missionState)).length / group.length;
    const metrics = [
      { axis: RADAR_AXES[0], value: Math.min(100, (avgSog / maxSog) * 100) },
      { axis: RADAR_AXES[1], value: Math.min(100, (avgCrew / maxCrew) * 100) },
      { axis: RADAR_AXES[2], value: Math.min(100, (avgAge / 50) * 100) },
      { axis: RADAR_AXES[3], value: Math.min(100, 100 - (avgDist / maxDist) * 100) },
      { axis: RADAR_AXES[4], value: elig * 100 },
    ];
    return {
      category,
      color: RUS_CATEGORY_COLORS[category] ?? RUS_CATEGORY_COLORS.other,
      metrics,
    };
  });

  const speedPoints: SpeedPoint[] = units.map((u) => ({
    mmsi: u.mmsi,
    name: u.name,
    vesselName: u.vesselName,
    unitClass: u.unitClass,
    category: u.category,
    distKm: u.distHomeKm,
    maxSog: u.maxSog24h,
    avgSog: u.avgSog24h,
    color: RUS_CATEGORY_COLORS[u.category] ?? RUS_CATEGORY_COLORS.other,
  }));
  const speedScatter = buildSpeedScatterLayout(speedPoints);

  const topTransit = [...units]
    .sort((a, b) => b.maxSog24h - a.maxSog24h)
    .slice(0, 10)
    .map((u) => ({ name: u.name, maxSog: u.maxSog24h }));

  const crewByCategory = categories.map((category) => ({
    category,
    color: RUS_CATEGORY_COLORS[category] ?? RUS_CATEGORY_COLORS.other,
    units: units
      .filter((u) => u.category === category)
      .map((u) => ({ name: u.name, crew: u.crew || 1 })),
  }));

  const commissioning = units
    .filter((u) => u.yearInService > 1970)
    .map((u) => ({
      year: u.yearInService,
      name: u.name,
      category: u.category,
      color: RUS_CATEGORY_COLORS[u.category] ?? RUS_CATEGORY_COLORS.other,
    }))
  .sort((a, b) => a.year - b.year);

  return {
    units,
    totalUnits,
    totalCrew,
    transitPct,
    restrictedCount,
    missionEligible,
    missionStandby,
    projectBars,
    baseMix,
    categoryMix,
    deploymentSankey,
    deploymentFlow,
    radarSeries,
    speedPoints,
    speedScatter,
    sogBuckets: sogBuckets(units),
    topTransit,
    crewByCategory,
    commissioning,
  };
}