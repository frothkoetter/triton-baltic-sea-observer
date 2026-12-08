import { parseMultiQuery } from "./ais-filters.js";

const TRACK_KINDS = new Set(["ais", "deu_fleet", "rus_fleet"]);

/** Normalise MMSI for map ↔ track id matching (varchar sim tokens + numeric). */
export function normalizeTrackMmsi(mmsi) {
  const s = String(mmsi ?? "").trim();
  if (!s) return "";
  if (/^\d+\.0+$/.test(s)) return s.replace(/\.0+$/, "");
  return s;
}

/**
 * Parse `tracks=ais:123456007,deu_fleet:MAR123411` from query string.
 * @returns {{ kind: string, mmsi: string }[]}
 */
export function parseTrackPicksFromQuery(q = {}) {
  const raw = parseMultiQuery(q.tracks, q.track);
  const picks = [];
  for (const token of raw) {
    const idx = token.indexOf(":");
    if (idx <= 0) continue;
    const kind = token.slice(0, idx).trim().toLowerCase();
    const mmsi = normalizeTrackMmsi(token.slice(idx + 1));
    if (!TRACK_KINDS.has(kind) || !mmsi) continue;
    picks.push({ kind, mmsi });
  }
  return picks;
}