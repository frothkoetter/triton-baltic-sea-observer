export const MAX_LAGEBILD_ROUTE_PICKS = 5;

export type TrackKind = "ais" | "deu_fleet" | "rus_fleet";

export type TrackPoint = {
  lat: number;
  lon: number;
  timeMs: number;
};

export function normalizeTrackMmsi(mmsi: string | number): string {
  const s = String(mmsi ?? "").trim();
  if (!s) return "";
  if (/^\d+\.0+$/.test(s)) return s.replace(/\.0+$/, "");
  return s;
}

export function positionTrackId(kind: TrackKind, mmsi: string | number): string {
  return `${kind}:${normalizeTrackMmsi(mmsi)}`;
}

export type PositionTrack = {
  id: string;
  mmsi: string;
  kind: TrackKind;
  label: string;
  points: [number, number][];
  trackPoints: TrackPoint[];
  pointCount: number;
  startTimeMs: number;
  endTimeMs: number;
};

/** Parse Trino/Impala timestamps (ISO, or `YYYY-MM-DD HH:mm:ss[.fff]`). */
export function parseRowTimeMs(row: Record<string, unknown>): number {
  const raw = row.event_timestamp ?? row.Event_Timestamp;
  if (raw == null || raw === "") return NaN;
  const s = String(raw).trim();
  let t = Date.parse(s);
  if (Number.isFinite(t)) return t;
  if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}/.test(s)) {
    const iso = s.replace(" ", "T");
    t = Date.parse(iso.endsWith("Z") || /[+-]\d{2}:\d{2}$/.test(iso) ? iso : `${iso}Z`);
    if (Number.isFinite(t)) return t;
    t = Date.parse(`${iso}+00:00`);
    if (Number.isFinite(t)) return t;
  }
  return NaN;
}

function finalizeTrack(
  track: Omit<PositionTrack, "points" | "trackPoints" | "startTimeMs" | "endTimeMs"> & {
    trackPoints: TrackPoint[];
  }
): PositionTrack {
  const sorted = [...track.trackPoints].sort((a, b) => a.timeMs - b.timeMs);
  const startTimeMs = sorted.length ? sorted[0].timeMs : 0;
  const endTimeMs = sorted.length ? sorted[sorted.length - 1].timeMs : 0;
  return {
    ...track,
    trackPoints: sorted,
    points: sorted.map((p) => [p.lat, p.lon] as [number, number]),
    pointCount: sorted.length,
    startTimeMs,
    endTimeMs,
  };
}

export function rowsToTracks(rows: Record<string, unknown>[]): PositionTrack[] {
  const buckets = new Map<
    string,
    Omit<PositionTrack, "points" | "trackPoints" | "startTimeMs" | "endTimeMs"> & {
      trackPoints: TrackPoint[];
      _seq: number;
    }
  >();

  for (const row of rows) {
    const lat = Number(row.latitude ?? row.Latitude);
    const lon = Number(row.longitude ?? row.Longitude);
    if (!Number.isFinite(lat) || !Number.isFinite(lon)) continue;
    const mmsi = normalizeTrackMmsi(String(row.mmsi ?? row.MMSI ?? ""));
    const kind = String(row.track_kind ?? "ais") as TrackKind;
    const key = `${kind}:${mmsi}`;
    let track = buckets.get(key);
    if (!track) {
      const label = String(
        row.ship_name ?? row.unit_name ?? row.Ship_Name ?? (mmsi || "unknown")
      );
      track = {
        id: key,
        mmsi,
        kind,
        label,
        pointCount: 0,
        trackPoints: [],
        _seq: 0,
      };
      buckets.set(key, track);
    }
    let timeMs = parseRowTimeMs(row);
    if (!Number.isFinite(timeMs)) {
      timeMs = track._seq;
      track._seq += 1;
    }
    track.trackPoints.push({ lat, lon, timeMs });
  }

  return [...buckets.values()]
    .filter((t) => t.trackPoints.length >= 1)
    .map(({ _seq: _, ...rest }) => finalizeTrack(rest));
}

/** Match API tracks to map selection ids (exact id or kind+mmsi). */
export function tracksForSelection(tracks: PositionTrack[], selectedIds: string[]): PositionTrack[] {
  return selectedIds
    .map((id) => {
      const exact = tracks.find((t) => t.id === id);
      if (exact) return exact;
      const sep = id.indexOf(":");
      if (sep <= 0) return undefined;
      const kind = id.slice(0, sep) as TrackKind;
      const mmsi = normalizeTrackMmsi(id.slice(sep + 1));
      return tracks.find(
        (t) => t.kind === kind && normalizeTrackMmsi(t.mmsi) === mmsi
      );
    })
    .filter((t): t is PositionTrack => t != null);
}

import type { LagebildFilters } from "./lagebild-filters";
import { serializeFilterQueryParams } from "./lagebild-filters";

export type PositionTracksQuery = LagebildFilters & {
  hours?: number;
  ais?: boolean;
  german?: boolean;
  russian?: boolean;
  /** When set, fetch only these ids (ais:123…) — ignores Filter Rail. */
  trackIds?: string[];
};

export function buildTracksQueryString(q: PositionTracksQuery): string {
  const params = new URLSearchParams();
  params.set("hours", String(q.hours ?? 24));
  if (q.trackIds?.length) {
    params.set("tracks", q.trackIds.join(","));
    return params.toString();
  }
  const filterParams = serializeFilterQueryParams(q);
  for (const [key, value] of filterParams.entries()) {
    params.set(key, value);
  }
  if (q.ais === false) params.set("ais", "0");
  if (q.german === false) params.set("german", "0");
  if (q.russian === false) params.set("russian", "0");
  return params.toString();
}