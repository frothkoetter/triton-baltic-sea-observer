/** Red Fleet kinematic outlier analytics — distance & 24h max SOG from disposition. */

import {
  type RedFleetUnit,
  RUS_CATEGORY_COLORS,
  titleCategory,
} from "./red-fleet-showcase";

export type KinematicOutlierPoint = {
  mmsi: string;
  name: string;
  category: string;
  color: string;
  distKm: number;
  maxSog: number;
  zDist: number;
  zSog: number;
  anomalyScore: number;
  isOutlier: boolean;
  /** Log-scaled 0–100 for scatter X */
  plotX: number;
  plotY: number;
  reasons: string[];
};

export type KinematicOutlierView = {
  points: KinematicOutlierPoint[];
  totalUnits: number;
  normalCount: number;
  outlierCount: number;
  normalPct: number;
  outlierPct: number;
  speedOutlierCount: number;
  deepDistanceCount: number;
  speedOutlierPct: number;
  deepDistancePct: number;
  topOutliers: {
    rank: number;
    mmsi: string;
    name: string;
    category: string;
    score: number;
    reason: string;
  }[];
  fleetSog: {
    min: number;
    minName: string;
    median: number;
    mean: number;
    max: number;
    maxName: string;
    upperOutlierKn: number;
  };
  ellipse: { cx: number; cy: number; rx: number; ry: number } | null;
  zThreshold: number;
};

export type SogBoxUnit = {
  mmsi: string;
  name: string;
  sog: number;
  isOutlier: boolean;
};

export type SogBoxCategoryRow = {
  category: string;
  label: string;
  color: string;
  n: number;
  min: number;
  q1: number;
  median: number;
  q3: number;
  max: number;
  units: SogBoxUnit[];
};

export type SogBoxplotView = {
  rows: SogBoxCategoryRow[];
  totalUnits: number;
  speedOutlierCount: number;
  speedOutlierPct: number;
  fleetSog: KinematicOutlierView["fleetSog"];
};

const Z_THRESHOLD = 2.5;
const SOG_AXIS_MAX = 35;

function mean(values: number[]): number {
  if (!values.length) return 0;
  return values.reduce((s, v) => s + v, 0) / values.length;
}

function stddev(values: number[], m = mean(values)): number {
  if (values.length < 2) return 1;
  const v = values.reduce((s, x) => s + (x - m) ** 2, 0) / values.length;
  return Math.sqrt(v) || 1;
}

function quantile(sorted: number[], p: number): number {
  if (!sorted.length) return 0;
  const idx = Math.min(sorted.length - 1, Math.max(0, (sorted.length - 1) * p));
  const lo = Math.floor(idx);
  const hi = Math.ceil(idx);
  if (lo === hi) return sorted[lo]!;
  const w = idx - lo;
  return sorted[lo]! * (1 - w) + sorted[hi]! * w;
}

/** Log-style distance position 0–100 (mockup axis: 0 … 1200 km). */
export function distancePlotX(distKm: number): number {
  const d = Math.max(0, distKm);
  if (d <= 0) return 0;
  return (Math.log10(d + 1) / Math.log10(1201)) * 100;
}

export function sogPlotY(sog: number): number {
  return Math.min(100, Math.max(0, (sog / SOG_AXIS_MAX) * 100));
}

function anomalyReasons(zDist: number, zSog: number, distKm: number, sog: number): string[] {
  const reasons: string[] = [];
  if (zDist >= Z_THRESHOLD || distKm > 500) reasons.push("Deep transit");
  if (zSog >= Z_THRESHOLD || sog >= 22) reasons.push("High speed");
  if (distKm < 1 && sog > 20) reasons.push("Missing / off-grid");
  if (!reasons.length && (Math.abs(zDist) >= Z_THRESHOLD || Math.abs(zSog) >= Z_THRESHOLD)) {
    reasons.push("Kinematic anomaly");
  }
  return reasons;
}

function reasonSummary(reasons: string[]): string {
  if (!reasons.length) return "Anomaly";
  return reasons.join(", ");
}

export function buildKinematicOutlierView(units: RedFleetUnit[]): KinematicOutlierView | null {
  if (!units.length) return null;

  const dists = units.map((u) => u.distHomeKm);
  const sogs = units.map((u) => u.maxSog24h);
  const mDist = mean(dists);
  const mSog = mean(sogs);
  const sDist = stddev(dists, mDist);
  const sSog = stddev(sogs, mSog);

  const sortedSog = [...sogs].sort((a, b) => a - b);
  const q1 = quantile(sortedSog, 0.25);
  const q3 = quantile(sortedSog, 0.75);
  const iqr = q3 - q1 || 1;
  const upperIqr = q3 + 1.5 * iqr;

  const points: KinematicOutlierPoint[] = units.map((u) => {
    const zDist = (u.distHomeKm - mDist) / sDist;
    const zSog = (u.maxSog24h - mSog) / sSog;
    const combined = Math.sqrt(zDist * zDist + zSog * zSog);
    const anomalyScore = Math.min(99.9, combined * 18);
    const isOutlier =
      Math.abs(zDist) >= Z_THRESHOLD ||
      Math.abs(zSog) >= Z_THRESHOLD ||
      u.maxSog24h > upperIqr;
    const reasons = anomalyReasons(zDist, zSog, u.distHomeKm, u.maxSog24h);
    return {
      mmsi: u.mmsi,
      name: u.name,
      category: u.category,
      color: RUS_CATEGORY_COLORS[u.category] ?? RUS_CATEGORY_COLORS.other,
      distKm: u.distHomeKm,
      maxSog: u.maxSog24h,
      zDist,
      zSog,
      anomalyScore,
      isOutlier,
      plotX: distancePlotX(u.distHomeKm),
      plotY: sogPlotY(u.maxSog24h),
      reasons,
    };
  });

  const normal = points.filter((p) => !p.isOutlier);
  const outliers = points.filter((p) => p.isOutlier);
  const speedOutlierCount = points.filter((p) => p.zSog >= Z_THRESHOLD || p.maxSog > upperIqr).length;
  const deepDistanceCount = points.filter((p) => p.zDist >= Z_THRESHOLD || p.distKm > 500).length;

  let ellipse: KinematicOutlierView["ellipse"] = null;
  if (normal.length >= 3) {
    const cx = mean(normal.map((p) => p.plotX));
    const cy = mean(normal.map((p) => p.plotY));
    const rx = Math.max(8, stddev(normal.map((p) => p.plotX)) * 2);
    const ry = Math.max(6, stddev(normal.map((p) => p.plotY)) * 2);
    ellipse = { cx, cy, rx, ry };
  }

  const minIdx = sogs.indexOf(Math.min(...sogs));
  const maxIdx = sogs.indexOf(Math.max(...sogs));

  const topOutliers = [...outliers]
    .sort((a, b) => b.anomalyScore - a.anomalyScore)
    .slice(0, 6)
    .map((p, i) => ({
      rank: i + 1,
      mmsi: p.mmsi,
      name: p.name,
      category: p.category,
      score: p.anomalyScore,
      reason: reasonSummary(p.reasons),
    }));

  const total = units.length;
  return {
    points,
    totalUnits: total,
    normalCount: normal.length,
    outlierCount: outliers.length,
    normalPct: Math.round((normal.length / total) * 1000) / 10,
    outlierPct: Math.round((outliers.length / total) * 1000) / 10,
    speedOutlierCount,
    deepDistanceCount,
    speedOutlierPct: Math.round((speedOutlierCount / total) * 1000) / 10,
    deepDistancePct: Math.round((deepDistanceCount / total) * 1000) / 10,
    topOutliers,
    fleetSog: {
      min: sortedSog[0] ?? 0,
      minName: units[minIdx]?.name ?? "—",
      median: quantile(sortedSog, 0.5),
      mean: Math.round(mSog * 10) / 10,
      max: sortedSog[sortedSog.length - 1] ?? 0,
      maxName: units[maxIdx]?.name ?? "—",
      upperOutlierKn: Math.round(upperIqr * 10) / 10,
    },
    ellipse,
    zThreshold: Z_THRESHOLD,
  };
}

export function buildSogBoxplotView(units: RedFleetUnit[]): SogBoxplotView | null {
  const kinematic = buildKinematicOutlierView(units);
  if (!kinematic) return null;

  const byCat = new Map<string, RedFleetUnit[]>();
  for (const u of units) {
    const list = byCat.get(u.category) ?? [];
    list.push(u);
    byCat.set(u.category, list);
  }

  const categoryOrder = ["frigate", "patrol", "support", "submarine", "landing ship", "corvette", "minesweeper", "other"];

  const rows: SogBoxCategoryRow[] = [...byCat.entries()]
    .sort((a, b) => {
      const ia = categoryOrder.indexOf(a[0]);
      const ib = categoryOrder.indexOf(b[0]);
      return (ia === -1 ? 99 : ia) - (ib === -1 ? 99 : ib);
    })
    .map(([category, list]) => {
      const sogs = list.map((u) => u.maxSog24h).sort((a, b) => a - b);
      const q1 = quantile(sogs, 0.25);
      const q3 = quantile(sogs, 0.75);
      const iqr = q3 - q1 || 1;
      const lo = q1 - 1.5 * iqr;
      const hi = q3 + 1.5 * iqr;
      return {
        category,
        label: titleCategory(category),
        color: RUS_CATEGORY_COLORS[category] ?? RUS_CATEGORY_COLORS.other,
        n: list.length,
        min: sogs[0] ?? 0,
        q1,
        median: quantile(sogs, 0.5),
        q3,
        max: sogs[sogs.length - 1] ?? 0,
        units: list.map((u) => ({
          mmsi: u.mmsi,
          name: u.name,
          sog: u.maxSog24h,
          isOutlier: u.maxSog24h < lo || u.maxSog24h > hi,
        })),
      };
    });

  const speedOutlierCount = rows.reduce(
    (s, r) => s + r.units.filter((u) => u.isOutlier).length,
    0
  );

  return {
    rows,
    totalUnits: units.length,
    speedOutlierCount,
    speedOutlierPct: Math.round((speedOutlierCount / units.length) * 1000) / 10,
    fleetSog: kinematic.fleetSog,
  };
}