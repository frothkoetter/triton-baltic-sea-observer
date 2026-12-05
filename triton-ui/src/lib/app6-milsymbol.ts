import ms from "milsymbol";
import sidcCatalog from "../data/app6-fleet-sidc.json";
import type { App6Affiliation } from "./app6-surface-symbols";
import { courseRotationDeg, type AisHostileInput, aisAffiliation } from "./app6-surface-symbols";

type SidcSide = "friend" | "hostile";

export type UnitClassSidcRow = {
  friend: string;
  hostile: string;
  symbol_type?: string;
  label?: string;
};

export type SidcResolution = {
  sidc: string;
  symbol_type?: string;
  label?: string;
};

const CLASS_MAP = sidcCatalog.by_unit_class as Record<string, UnitClassSidcRow>;

const DEFAULTS = sidcCatalog.defaults as Record<string, string>;

export function defaultSidcForAffiliation(aff: App6Affiliation): string {
  switch (aff) {
    case "friend":
      return DEFAULTS.friend_surface;
    case "hostile":
      return DEFAULTS.hostile_surface;
    case "neutral":
      return DEFAULTS.neutral_surface;
    case "unknown":
      return DEFAULTS.unknown_surface;
    default:
      return DEFAULTS.neutral_surface;
  }
}

/** Resolve letter SIDC from fleet/stammdaten unit class and exercise affiliation. */
function rowForUnitClass(unitClass: string | null | undefined): UnitClassSidcRow | null {
  const key = String(unitClass ?? "").trim();
  if (key && CLASS_MAP[key]) return CLASS_MAP[key];
  const hay = key.toLowerCase();
  if (hay.includes("fregat") || hay.includes("frigate")) return CLASS_MAP.Fregatten;
  if (hay.includes("korvet") || hay.includes("corvette")) return CLASS_MAP.Korvetten;
  if (hay.includes("u-boot") || hay.includes("submarine")) return CLASS_MAP["U-Boote"];
  if (hay.includes("minen") || hay.includes("mine")) return CLASS_MAP.Minenjäger;
  return null;
}

export function sidcForUnitClass(
  unitClass: string | null | undefined,
  affiliation: SidcSide,
): string {
  return resolveUnitClassSidc(unitClass, affiliation).sidc;
}

export function resolveUnitClassSidc(
  unitClass: string | null | undefined,
  affiliation: SidcSide,
): SidcResolution {
  const row = rowForUnitClass(unitClass);
  if (row) {
    return {
      sidc: row[affiliation],
      symbol_type: row.symbol_type,
      label: row.label,
    };
  }
  return {
    sidc: affiliation === "friend" ? DEFAULTS.friend_surface : DEFAULTS.hostile_surface,
  };
}

export function sidcForAisShip(ship: AisHostileInput, showSanctions: boolean): string {
  const aff = aisAffiliation(ship, showSanctions);
  if (aff === "hostile") return DEFAULTS.hostile_surface;
  if (aff === "friend") return DEFAULTS.friend_naval_ais;
  return DEFAULTS.neutral_surface;
}

export type MilsymbolRenderOptions = {
  sidc: string;
  size?: number;
  directionDeg?: number | null;
  quantity?: string;
  uniqueDesignation?: string;
  symbolType?: string;
};

export function renderMilsymbolHtml(options: MilsymbolRenderOptions): string | null {
  const size = options.size ?? 36;
  const sym = new ms.Symbol(options.sidc, {
    size,
    direction: courseRotationDeg(options.directionDeg),
    quantity: options.quantity,
    uniqueDesignation: options.uniqueDesignation,
    type: options.symbolType?.toUpperCase(),
  });
  const svg = sym.asSVG();
  return svg && svg.length > 40 ? svg : null;
}

export function sidcCatalogMeta() {
  return {
    version: sidcCatalog.version,
    standard: sidcCatalog.standard,
    class_keys: Object.keys(CLASS_MAP),
  };
}