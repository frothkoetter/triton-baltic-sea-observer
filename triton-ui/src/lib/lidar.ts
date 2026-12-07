export type LidarScan = {
  filename: string;
  vessel_name?: string | null;
  vessel_type?: string | null;
  classification?: number | null;
  center_lat: number;
  center_lon: number;
  heading_deg?: number | null;
  point_count?: number | null;
  hadoop_file_url?: string | null;
  predicted_vessel_type?: string | null;
  model_confidence?: number | null;
  ingested_at?: string | null;
  row_releasable_to?: string | null;
  row_near_country?: string | null;
  row_classification_level?: number | null;
};

/** Catalog vessel type for filters/maps (falls back to ML label when simulator type is empty). */
export function lidarEffectiveVesselType(
  scan: Pick<LidarScan, "vessel_type" | "predicted_vessel_type">
): string {
  const primary = String(scan.vessel_type ?? "").trim();
  if (primary && primary !== "undefined") return primary;
  const predicted = String(scan.predicted_vessel_type ?? "").trim();
  return predicted;
}

/** ontology/enums/lidar_classification_codes.yaml */
const LIDAR_CLASSIFICATION_NAMES: Record<number, string> = {
  0: "never classified (undefined)",
  1: "oil tanker",
  2: "gas tanker",
  3: "container ship",
  4: "ferry",
  5: "sailing",
  6: "corvette",
  7: "frigate",
  8: "submarine",
  9: "landing ship",
  10: "water surface",
  11: "fishing boat",
};

const MLS_CLASSIFICATIONS = new Set([0, 6, 7, 8, 9]);

export function isMlsProtectedClassification(code: number | null | undefined): boolean {
  return code != null && MLS_CLASSIFICATIONS.has(Number(code));
}

export function lidarMarkerColor(vesselType: string | null | undefined, classification?: number | null): string {
  if (classification === 0) return "#ffd54f";
  const t = String(vesselType ?? "").toLowerCase();
  if (t.includes("submarine")) return "#4da3ff";
  if (t.includes("corvette") || t.includes("frigate") || t.includes("landing")) return "#a371f7";
  if (t.includes("tanker") || t.includes("container") || t.includes("ferry")) return "#f0883e";
  if (t.includes("sailing") || t.includes("fishing")) return "#3fb950";
  return "#79c0ff";
}

export function classificationLabel(code: number | null | undefined): string {
  return classificationDescription(code);
}

/** Human-readable LAS class for map tooltips and tables. */
export function classificationDescription(
  code: number | null | undefined,
  vesselType?: string | null
): string {
  if (code == null || Number.isNaN(Number(code))) return "—";
  const n = Number(code);
  const name = LIDAR_CLASSIFICATION_NAMES[n];
  const base = name ? `${n} — ${name}` : `${n}`;
  if (vesselType && name && !String(vesselType).toLowerCase().includes(name.split(" ")[0])) {
    return `${base} (${vesselType})`;
  }
  return base;
}

/** NATO security classification of the scene metadata (C-M level); not LAS ASPRS class or user clearance. */
export const LIDAR_SECURITY_CLASSIFICATION_LABEL = "Security classification";

const ROW_CLASSIFICATION_LABELS: Record<number, string> = {
  0: "NATO UNCLASSIFIED (open)",
  1: "NATO RESTRICTED",
  2: "NATO CONFIDENTIAL (NC)",
  3: "NATO SECRET / GEHEIM (NS)",
  4: "TOP SECRET",
};

export function formatRowClassificationLevel(level: number | null | undefined): string {
  if (level == null || Number.isNaN(Number(level))) return "—";
  const n = Number(level);
  const label = ROW_CLASSIFICATION_LABELS[n];
  return label ? `${n} — ${label}` : String(n);
}

/** STANAG releasable-to CSV (e.g. NATO,DEU) or civilian hint. */
export function formatReleasableTo(scan: Pick<LidarScan, "row_releasable_to" | "classification">): string {
  const rel = scan.row_releasable_to?.trim();
  if (rel) return rel;
  if (isMlsProtectedClassification(scan.classification)) return "— (MLS row; REL missing in catalog)";
  return "— (public / no MLS)";
}

export type PseudoPoint = { x: number; y: number; z: number; cls: number };

/** Deterministic pseudo point cloud for UI preview (not LAS decode). */
export function pseudoLidarPoints(
  seed: string,
  vesselType: string,
  pointBudget = 1800
): PseudoPoint[] {
  let h = 2166136261;
  for (let i = 0; i < seed.length; i++) {
    h ^= seed.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  const rand = () => {
    h ^= h << 13;
    h ^= h >>> 17;
    h ^= h << 5;
    return (h >>> 0) / 4294967296;
  };

  const hullLen =
    vesselType.includes("submarine") ? 18 : vesselType.includes("frigate") ? 42 : vesselType.includes("tanker") ? 55 : 32;
  const hullBeam = vesselType.includes("submarine") ? 6 : 12;
  const out: PseudoPoint[] = [];

  for (let i = 0; i < pointBudget; i++) {
    const along = (rand() - 0.5) * hullLen;
    const across = (rand() - 0.5) * hullBeam;
    const jitterX = (rand() - 0.5) * 2;
    const jitterY = (rand() - 0.5) * 2;
    const jitterZ = (rand() - 0.5) * 4;
    const clsRoll = rand();
    let cls = 5;
    if (clsRoll > 0.92) cls = 10;
    else if (clsRoll > 0.85) cls = 2;
    else if (vesselType === "undefined" || vesselType === "") cls = 0;
    out.push({
      x: along + jitterX,
      y: across + jitterY,
      z: jitterZ + (rand() - 0.3) * 3,
      cls,
    });
  }
  return out;
}

export function scanKey(scan: LidarScan): string {
  return scan.filename || `${scan.center_lat},${scan.center_lon}`;
}

/** Accept API point arrays; tolerate legacy tuple-shaped JSON from old bridge. */
export function normalizeViewerPoints(raw: unknown): PseudoPoint[] {
  if (!Array.isArray(raw) || raw.length === 0) return [];
  const first = raw[0];
  if (typeof first === "number") return [];
  if (Array.isArray(first)) {
    return normalizeViewerPoints(first);
  }
  const out: PseudoPoint[] = [];
  for (const row of raw) {
    if (!row || typeof row !== "object") continue;
    const p = row as Record<string, unknown>;
    if (typeof p.x !== "number" || typeof p.y !== "number" || typeof p.z !== "number") continue;
    const cls = typeof p.cls === "number" ? p.cls : 0;
    out.push({ x: p.x, y: p.y, z: p.z, cls });
  }
  return out;
}