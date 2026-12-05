/**
 * Simplified APP-6 / MIL-STD-2525D-inspired surface unit frames (training UI only).
 */

export type App6Affiliation = "friend" | "hostile" | "neutral" | "unknown";

const STROKE: Record<App6Affiliation, string> = {
  friend: "#0D47A1",
  hostile: "#B71C1C",
  neutral: "#2E7D32",
  unknown: "#F9A825",
};

const FILL: Record<App6Affiliation, string> = {
  friend: "#42A5F5",
  hostile: "#E53935",
  neutral: "#66BB6A",
  unknown: "#FFD54F",
};

/** SVG path per affiliation (viewBox 0 0 24 24). */
function symbolPath(aff: App6Affiliation): string {
  switch (aff) {
    case "friend":
      // Surface friend: frame rectangle + curved keel (stylized)
      return "M5 5h14v9c0 0-3 5-7 5s-7-5-7-5V5z";
    case "hostile":
      return "M12 3l8 9-8 9-8-9z";
    case "neutral":
      return "M5 5h14v14H5z";
    case "unknown":
      return "M12 4c2 2 4 2 5 4s-1 4-1 6 1 4 1 6-3 2-5 4-5-4-7-4-1-6-1-6 1-4 1-6 5-2 5-4z";
    default:
      return "M5 5h14v14H5z";
  }
}

export function buildSurfaceSymbolSvg(aff: App6Affiliation, sizePx = 26): string {
  const stroke = STROKE[aff];
  const fill = FILL[aff];
  return `<svg xmlns="http://www.w3.org/2000/svg" width="${sizePx}" height="${sizePx}" viewBox="0 0 24 24" role="img" aria-hidden="true">
  <path d="${symbolPath(aff)}" fill="${fill}" fill-opacity="0.85" stroke="${stroke}" stroke-width="1.8" stroke-linejoin="round"/>
</svg>`;
}

export function affiliationLabelDe(aff: App6Affiliation): string {
  switch (aff) {
    case "friend":
      return "Verbündet (APP-6 Rahmen)";
    case "hostile":
      return "Feindlich / Übung Rot";
    case "neutral":
      return "Neutral / zivil";
    case "unknown":
      return "Unbekannt";
    default:
      return aff;
  }
}

export type AisHostileInput = {
  sanctioned?: boolean;
  flag?: string | null;
  ship_name?: string | null;
  vessel_type?: string | null;
};

/** Hostile overlay logic aligned with TacticalMap sanctions filter. */
export function aisAffiliation(ship: AisHostileInput, showSanctions: boolean): App6Affiliation {
  if (!showSanctions) return "neutral";
  const flag = String(ship.flag ?? "");
  const name = String(ship.ship_name ?? "");
  if (
    ship.sanctioned ||
    flag === "Russia" ||
    flag === "Liberia" ||
    name.includes("HS ")
  ) {
    return "hostile";
  }
  const vt = String(ship.vessel_type ?? "").toLowerCase();
  if (vt.includes("naval") || vt.includes("military") || vt.includes("warship")) {
    return "friend";
  }
  return "neutral";
}

export function courseRotationDeg(course?: number | null): number {
  const c = Number(course);
  if (!Number.isFinite(c)) return 0;
  return ((c % 360) + 360) % 360;
}