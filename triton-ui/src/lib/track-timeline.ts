import type { PositionTrack, TrackPoint } from "./position-tracks";

/** Lagebild route panel — API fetch + slider window choices. */
export const ROUTE_TRACK_WINDOW_HOURS = [24, 48, 72] as const;
export type RouteTrackWindowHours = (typeof ROUTE_TRACK_WINDOW_HOURS)[number];

export const ROUTE_TRACK_PLAY_DURATION_MS = 5000;

export function formatTrackTime(ms: number, locale = "de-DE"): string {
  if (!Number.isFinite(ms)) return "—";
  return new Date(ms).toLocaleString(locale, {
    dateStyle: "short",
    timeStyle: "medium",
  });
}

export function trackTimeRange(tracks: PositionTrack[]): { min: number; max: number } | null {
  let min = Infinity;
  let max = -Infinity;
  for (const t of tracks) {
    if (t.trackPoints.length === 0) continue;
    min = Math.min(min, t.startTimeMs);
    max = Math.max(max, t.endTimeMs);
  }
  if (!Number.isFinite(min) || !Number.isFinite(max)) return null;
  return { min, max };
}

function trimTrackFromTime(track: PositionTrack, minTimeMs: number): PositionTrack {
  const filtered = track.trackPoints.filter((p) => p.timeMs >= minTimeMs);
  if (filtered.length === 0) {
    return {
      ...track,
      trackPoints: [],
      points: [],
      pointCount: 0,
      startTimeMs: 0,
      endTimeMs: 0,
    };
  }
  const sorted = [...filtered].sort((a, b) => a.timeMs - b.timeMs);
  return {
    ...track,
    trackPoints: sorted,
    points: sorted.map((p) => [p.lat, p.lon] as [number, number]),
    pointCount: sorted.length,
    startTimeMs: sorted[0].timeMs,
    endTimeMs: sorted[sorted.length - 1].timeMs,
  };
}

/** Keep only the last `windowHours` before the latest point across all tracks. */
export function clipTracksToDisplayWindow(
  tracks: PositionTrack[],
  windowHours: RouteTrackWindowHours
): PositionTrack[] {
  const range = trackTimeRange(tracks);
  if (!range) return tracks;
  const cutoff = range.max - windowHours * 3_600_000;
  return tracks.map((t) => trimTrackFromTime(t, cutoff));
}

/** Polyline vertices from track start up to (and including) interpolated position at `timeMs`. */
export function trackPathUpToTime(
  track: PositionTrack,
  timeMs: number
): { path: [number, number][]; head: [number, number] | null } {
  const pts = track.trackPoints;
  if (pts.length === 0) return { path: [], head: null };
  if (timeMs < pts[0].timeMs) {
    return { path: [], head: [pts[0].lat, pts[0].lon] };
  }

  const path: [number, number][] = [];
  for (let i = 0; i < pts.length; i += 1) {
    const p = pts[i];
    if (p.timeMs > timeMs) break;
    path.push([p.lat, p.lon]);
  }

  const head = interpolateAtTime(pts, timeMs);
  if (head) {
    const last = path[path.length - 1];
    if (!last || last[0] !== head[0] || last[1] !== head[1]) {
      path.push(head);
    }
  }

  return { path, head: head ?? (path.length ? path[path.length - 1] : null) };
}

function interpolateAtTime(pts: TrackPoint[], timeMs: number): [number, number] | null {
  if (pts.length === 0) return null;
  const last = pts[pts.length - 1];
  if (timeMs >= last.timeMs) return [last.lat, last.lon];

  let i = 0;
  while (i < pts.length - 1 && pts[i + 1].timeMs <= timeMs) i += 1;
  const a = pts[i];
  const b = pts[i + 1];
  if (!b) return [a.lat, a.lon];
  if (b.timeMs <= a.timeMs) return [b.lat, b.lon];

  const frac = (timeMs - a.timeMs) / (b.timeMs - a.timeMs);
  const lat = a.lat + (b.lat - a.lat) * frac;
  const lon = a.lon + (b.lon - a.lon) * frac;
  return [lat, lon];
}