import type { SocmintMessage } from "./socmint";

export type PulsePoint = { t: number; label: string; value: number };

function parseTs(ts: string | undefined): number | null {
  if (!ts) return null;
  const ms = Date.parse(ts.includes("T") ? ts : ts.replace(" ", "T"));
  return Number.isFinite(ms) ? ms : null;
}

/** Bucket width from data span (OpenSearch hit list or Trino window). */
export function pulseBucketMinutes(spanMs: number, windowHours?: number): number {
  if (windowHours != null && windowHours >= 48) return 60;
  if (spanMs <= 3 * 60 * 60 * 1000) return 5;
  if (spanMs <= 24 * 60 * 60 * 1000) return 15;
  if (spanMs <= 72 * 60 * 60 * 1000) return 30;
  return 60;
}

function floorToBucket(ms: number, bucketMinutes: number): number {
  const step = bucketMinutes * 60 * 1000;
  return Math.floor(ms / step) * step;
}

function formatPulseLabel(ms: number, bucketMinutes: number): string {
  const d = new Date(ms);
  const pad = (n: number) => String(n).padStart(2, "0");
  if (bucketMinutes >= 60) {
    return `${pad(d.getUTCDate())}.${pad(d.getUTCMonth() + 1)} ${pad(d.getUTCHours())}:00`;
  }
  return `${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}`;
}

/** Continuous time series with zero-filled gaps (from SOCMINT messages). */
export function pulseSeriesFromMessages(
  messages: SocmintMessage[],
  windowHours?: number
): PulsePoint[] {
  const stamps = messages.map((m) => parseTs(m.ts)).filter((t): t is number => t != null);
  if (!stamps.length) return [];

  const minT = Math.min(...stamps);
  const maxT = Math.max(...stamps);
  const bucketMinutes = pulseBucketMinutes(maxT - minT, windowHours);
  const step = bucketMinutes * 60 * 1000;

  const counts = new Map<number, number>();
  for (const m of messages) {
    const t = parseTs(m.ts);
    if (t == null) continue;
    const b = floorToBucket(t, bucketMinutes);
    counts.set(b, (counts.get(b) ?? 0) + 1);
  }

  const start = floorToBucket(minT, bucketMinutes);
  const end = floorToBucket(maxT, bucketMinutes);
  const out: PulsePoint[] = [];
  for (let t = start; t <= end; t += step) {
    out.push({
      t,
      label: formatPulseLabel(t, bucketMinutes),
      value: counts.get(t) ?? 0,
    });
  }
  return out;
}

/** API rows: hour_bucket or fine time_bucket → pulse points (no gap fill). */
export function pulseSeriesFromRows(
  rows: Record<string, unknown>[] | undefined,
  windowHours?: number
): PulsePoint[] {
  if (!rows?.length) return [];
  const parsed = rows
    .map((r) => {
      const raw = r.time_bucket ?? r.hour_bucket ?? r.Hour_Bucket;
      const ms =
        typeof raw === "number"
          ? raw
          : typeof raw === "string"
            ? parseTs(raw)
            : null;
      if (ms == null) return null;
      return {
        t: ms,
        label: formatPulseLabel(ms, windowHours != null && windowHours >= 48 ? 60 : 15),
        value: Number(r.value ?? r.event_count ?? 0),
      };
    })
    .filter((p): p is PulsePoint => p != null)
    .sort((a, b) => a.t - b.t);

  if (parsed.length >= 2) {
    const span = parsed[parsed.length - 1].t - parsed[0].t;
    const bucketMinutes = pulseBucketMinutes(span, windowHours);
    for (const p of parsed) {
      p.label = formatPulseLabel(p.t, bucketMinutes);
    }
  }
  return parsed;
}