/** Top-level app zones (main nav). */
export type AppZone =
  | "lagebild"
  | "analysen"
  | "lidar"
  | "das"
  | "socmint"
  | "sitrep"
  | "agents"
  | "trino"
  | "nba"
  | "dcs";

/** Analysen sub-tabs — must match `TABS` in Analysen.tsx. */
export const ANALYSEN_TAB_IDS = [
  "fleet",
  "rus",
  "ais",
  "outliers",
  "data-quality",
  "sanctions",
  "buoys",
  "restricted",
] as const;

export type AnalysenTabId = (typeof ANALYSEN_TAB_IDS)[number];

const ANALYSEN_TAB_SET = new Set<string>(ANALYSEN_TAB_IDS);

/** Parse location hash (with or without leading #) into app zone. */
export function zoneFromLocationHash(rawHash: string): AppZone {
  const h = rawHash.replace(/^#/, "");
  if (h === "proximity") return "lagebild";
  if (h === "sql" || h === "trino") return "trino";
  if (h === "analysen" || h.startsWith("analysen/")) return "analysen";
  if (h === "lidar") return "lidar";
  if (h === "das") return "das";
  if (h === "socmint") return "socmint";
  if (h === "sitrep") return "sitrep";
  if (h === "agents") return "agents";
  if (h === "nba") return "nba";
  if (h === "dcs" || h.startsWith("dcs/")) return "dcs";
  return "lagebild";
}

export type DcsSubview = "main" | "diagnostik";

export function dcsSubviewFromLocationHash(rawHash: string): DcsSubview {
  const h = rawHash.replace(/^#/, "");
  if (h === "dcs/diagnostik" || h.startsWith("dcs/diagnostik/")) return "diagnostik";
  return "main";
}

/** Analysen tab from `#analysen/<tab>` (null if hash is only `#analysen`). */
export function analysenTabFromLocationHash(rawHash: string): AnalysenTabId | null {
  const h = rawHash.replace(/^#/, "");
  if (!h.startsWith("analysen/")) return null;
  const sub = h.slice("analysen/".length).split("/")[0];
  return ANALYSEN_TAB_SET.has(sub) ? (sub as AnalysenTabId) : null;
}

export function analysenTabHash(tabId: AnalysenTabId): string {
  return `analysen/${tabId}`;
}