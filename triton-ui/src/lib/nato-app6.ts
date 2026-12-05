/**
 * NATO APP-6 (Allied Procedural Publication) — training showcase map symbology legend.
 * Simplified screen graphics; Lagebild renders APP-6-style surface frames for vessels
 * (see app6-surface-symbols.ts). Not a certified MIL-STD-2525 renderer.
 */

export const APP6_PUBLICATION = {
  id: "APP-6",
  category: "Allied Procedural Publication",
  title: "NATO Joint Military Symbology",
  focusDe: "Militärische Symbole auf Lagekarten",
  nsoNote: "Unclassified symbology via NSO / NATO standards (training attribution only).",
} as const;

/** Lagebild layer swatches aligned with TacticalMap styling. */
export const APP6_LAGEBILD_LEGEND = [
  {
    key: "friendly-surface",
    labelDe: "Verbündete Seetruppe / Einheit (Rahmen + Kiel)",
    swatch: "#42A5F5",
    frame: "#0D47A1",
    app6Hint: "Surface friendly frame on map",
  },
  {
    key: "hostile-surface",
    labelDe: "Gegnerische / Rot-Darstellung (Raute)",
    swatch: "#E53935",
    frame: "#B71C1C",
    app6Hint: "Hostile diamond on map",
  },
  {
    key: "neutral-civil-ais",
    labelDe: "Zivile AIS-Plattform (Quadrat)",
    swatch: "#66BB6A",
    frame: "#2E7D32",
    app6Hint: "Neutral square on map",
  },
  {
    key: "restricted-area",
    labelDe: "Überwachungs- / Restriktionsgebiet",
    swatch: "rgba(66, 165, 245, 0.35)",
    frame: "#1565C0",
    app6Hint: "Control measure / area (simplified)",
  },
  {
    key: "anomaly",
    labelDe: "Anomalie / AIS-Outlier",
    swatch: "#FF9800",
    frame: "#212121",
    app6Hint: "Suspected / warning (simplified)",
  },
  {
    key: "incident",
    labelDe: "NBA-Vorfall",
    swatch: "#7E57C2",
    frame: "#1A0A2E",
    app6Hint: "Incident / point of interest (simplified)",
  },
] as const;