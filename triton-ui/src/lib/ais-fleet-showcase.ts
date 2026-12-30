import type { AisAnalyticsPayload } from "./ais-analytics-api";
import { BALTIC_AIS_FLEET_DEMO } from "./ais-fleet-demo";

export type AisFleetShowcaseInput = {
  panels?: AisAnalyticsPayload["panels"];
  snapshotRows?: Record<string, unknown>[];
  source?: string;
};

export type AisFleetShowcaseView = {
  snapshotLabel: string;
  fleetSize: number;
  active24hDeltaPct: number;
  underway: number;
  underwayPct: number;
  avgSog: number;
  moored: number;
  mooredPct: number;
  registryGap: number;
  flags: { name: string; count: number }[];
  types: { label: string; count: number; pct: number; color: string }[];
  speedBands: { label: string; count: number; pct: number; tone: string }[];
  topDestinations: { name: string; count: number }[];
  navigation: {
    statuses: { label: string; count: number; pct: number; tone: string }[];
    crossTab: {
      status: string;
      openSea: number;
      coastal: number;
      slow: number;
      static: number;
      tone: string;
    }[];
    underwayFleet: number;
    staticFleet: number;
    dominantStatus: string;
    dominantPct: number;
    courseAlignment: { outboundPct: number; inboundPct: number; transitPct: number };
    discrepancyPct: number;
  };
  sankey: {
    types: { id: string; label: string; count: number; color: string }[];
    flags: { id: string; label: string; count: number }[];
    ports: { id: string; label: string; count: number }[];
    flows: { typeId: string; flagId: string; portId: string; value: number }[];
    insights: string[];
  };
  ports: {
    topPort: { name: string; country: string; count: number; sharePct: number };
    top3SharePct: number;
    regions: { label: string; pct: number }[];
    hubNotes: { port: string; note: string }[];
    portStacks: {
      port: string;
      country: string;
      total: number;
      segments: { type: string; count: number; color: string }[];
    }[];
    recentCalls: { vessel: string; destination: string; type: string; sog: number }[];
  };
  kinematics: {
    meanSog: number;
    medianSog: number;
    maxSog: number;
    outlier: { name: string; mmsi: string; sog: number; type: string };
    histogram: number[];
    sogAxisMax: number;
    boxByType: {
      type: string;
      q1: number;
      median: number;
      q3: number;
      whiskerLow: number;
      whiskerHigh: number;
    }[];
  };
  dataMode: "demo" | "live";
};

const TYPE_COLORS = [
  "#26c6da",
  "#ffb74d",
  "#ff7043",
  "#ec407a",
  "#5c6bc0",
  "#7e57c2",
  "#78909c",
  "#90a4ae",
];

function num(v: unknown, fb = 0): number {
  const n = typeof v === "number" ? v : Number(v);
  return Number.isFinite(n) ? n : fb;
}

function rowName(r: Record<string, unknown>): string {
  return String(r.name ?? r.flag ?? r.destination ?? r.vessel_type ?? "—");
}

function rowValue(r: Record<string, unknown>): number {
  return num(r.value ?? r.count);
}

function snapshotLabelNow(): string {
  const d = new Date();
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

function mapPanelsToOverview(panels: NonNullable<AisAnalyticsPayload["panels"]>, kpiRow: Record<string, unknown>): Partial<AisFleetShowcaseView> {
  const fleetSize = num(kpiRow.total_ships);
  const underway = num(kpiRow.underway_count);
  const avgSog = num(kpiRow.avg_sog);
  const moored = Math.max(0, fleetSize - underway);

  const flags = (panels.byFlag?.rows ?? []).map((r) => ({ name: rowName(r), count: rowValue(r) })).slice(0, 12);
  const typeRows = (panels.byType?.rows ?? []).map((r) => rowValue(r));
  const typeTotal = typeRows.reduce((a, b) => a + b, 0) || 1;
  const types = (panels.byType?.rows ?? []).map((r, i) => ({
    label: rowName(r),
    count: rowValue(r),
    pct: Math.round((rowValue(r) / typeTotal) * 1000) / 10,
    color: TYPE_COLORS[i % TYPE_COLORS.length],
  }));

  const bandRows = panels.bySpeedBand?.rows ?? [];
  const bandTotal = bandRows.reduce((a, r) => a + rowValue(r), 0) || 1;
  const speedBands = bandRows.map((r) => {
    const label = rowName(r);
    const count = rowValue(r);
    let tone = "coastal";
    if (label.toLowerCase().includes("open")) tone = "open";
    else if (label.toLowerCase().includes("slow")) tone = "slow";
    else if (label.toLowerCase().includes("anchor") || label.toLowerCase().includes("moor")) tone = "static";
    return { label, count, pct: Math.round((count / bandTotal) * 1000) / 10, tone };
  });

  const topDestinations = (panels.topDestinations?.rows ?? [])
    .map((r) => ({ name: rowName(r), count: rowValue(r) }))
    .slice(0, 12);

  const statusRows = panels.byStatus?.rows ?? [];
  const statusTotal = statusRows.reduce((a, r) => a + rowValue(r), 0) || 1;
  const statuses = statusRows.map((r, i) => ({
    label: rowName(r),
    count: rowValue(r),
    pct: Math.round((rowValue(r) / statusTotal) * 1000) / 10,
    tone: ["engine", "underway", "moored", "anchor", "nuc"][i] ?? "underway",
  }));

  return {
    snapshotLabel: snapshotLabelNow(),
    fleetSize,
    active24hDeltaPct: BALTIC_AIS_FLEET_DEMO.active24hDeltaPct,
    underway,
    underwayPct: fleetSize ? Math.round((underway / fleetSize) * 1000) / 10 : 0,
    avgSog: Math.round(avgSog * 10) / 10,
    moored,
    mooredPct: fleetSize ? Math.round((moored / fleetSize) * 1000) / 10 : 0,
    registryGap: num(kpiRow.ohne_ships_eintrag),
    flags,
    types,
    speedBands,
    topDestinations,
    navigation: {
      ...BALTIC_AIS_FLEET_DEMO.navigation,
      statuses: statuses.length ? statuses : BALTIC_AIS_FLEET_DEMO.navigation.statuses,
      underwayFleet: underway,
      staticFleet: moored,
      dominantStatus: statuses[0]?.label ?? BALTIC_AIS_FLEET_DEMO.navigation.dominantStatus,
      dominantPct: statuses[0]?.pct ?? BALTIC_AIS_FLEET_DEMO.navigation.dominantPct,
    },
    kinematics: {
      ...BALTIC_AIS_FLEET_DEMO.kinematics,
      meanSog: Math.round(avgSog * 10) / 10,
      medianSog: Math.round(avgSog * 10) / 10,
    },
  };
}

function recentFromSnapshot(rows: Record<string, unknown>[]): AisFleetShowcaseView["ports"]["recentCalls"] {
  return rows.slice(0, 6).map((r) => ({
    vessel: String(r.ship_name ?? r.name ?? "—"),
    destination: String(r.destination ?? "—"),
    type: String(r.vessel_type ?? r.type ?? "—"),
    sog: num(r.speed ?? r.sog),
  }));
}

/** Build mockup-style AIS fleet analytics; uses Baltic demo enrichments when live panels are sparse. */
export function buildAisFleetShowcase(input: AisFleetShowcaseInput): AisFleetShowcaseView {
  const kpiRow = input.panels?.kpi?.rows?.[0];
  const fleetSize = num(kpiRow?.total_ships);

  if (fleetSize < 100 || input.source === "sample") {
    const recent =
      input.snapshotRows && input.snapshotRows.length > 0
        ? recentFromSnapshot(input.snapshotRows)
        : BALTIC_AIS_FLEET_DEMO.ports.recentCalls;
    return {
      ...BALTIC_AIS_FLEET_DEMO,
      snapshotLabel: snapshotLabelNow(),
      fleetSize: fleetSize > 0 ? fleetSize : BALTIC_AIS_FLEET_DEMO.fleetSize,
      underway: num(kpiRow?.underway_count, BALTIC_AIS_FLEET_DEMO.underway),
      avgSog: num(kpiRow?.avg_sog, BALTIC_AIS_FLEET_DEMO.avgSog),
      registryGap: num(kpiRow?.ohne_ships_eintrag, 0),
      ports: { ...BALTIC_AIS_FLEET_DEMO.ports, recentCalls: recent },
      dataMode: "demo",
    };
  }

  const mapped = mapPanelsToOverview(input.panels!, kpiRow!);
  return {
    ...BALTIC_AIS_FLEET_DEMO,
    ...mapped,
    ports: {
      ...BALTIC_AIS_FLEET_DEMO.ports,
      recentCalls:
        input.snapshotRows && input.snapshotRows.length > 0
          ? recentFromSnapshot(input.snapshotRows)
          : BALTIC_AIS_FLEET_DEMO.ports.recentCalls,
    },
    dataMode: "live",
  } as AisFleetShowcaseView;
}