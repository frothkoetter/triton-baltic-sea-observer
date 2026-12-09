import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { tracksForSelection, type PositionTrack } from "../lib/position-tracks";
import {
  ROUTE_TRACK_PLAY_DURATION_MS,
  ROUTE_TRACK_WINDOW_HOURS,
  clipTracksToDisplayWindow,
  formatTrackTime,
  trackTimeRange,
  type RouteTrackWindowHours,
} from "../lib/track-timeline";
import { TRACK_KIND_LABEL } from "../lib/fleet-labels";
import { RouteTrackMap } from "./RouteTrackMap";

type Props = {
  tracks: PositionTrack[];
  /** Track ids to draw (up to 5 on Lagebild); order preserved for legend chips. */
  selectedIds: string[];
  loading?: boolean;
  truncated?: boolean;
  windowHours: RouteTrackWindowHours;
  onWindowHoursChange: (hours: RouteTrackWindowHours) => void;
  onRemoveTrack?: (trackId: string) => void;
};

export function RouteTrackTimeline({
  tracks,
  selectedIds,
  loading,
  truncated,
  windowHours,
  onWindowHoursChange,
  onRemoveTrack,
}: Props) {
  const [cursorMs, setCursorMs] = useState<number | null>(null);
  const [playing, setPlaying] = useState(false);
  const playFrameRef = useRef<number | null>(null);
  const playStartRef = useRef<{ from: number; span: number; t0: number } | null>(null);

  const selectedTracksRaw = useMemo(
    () => tracksForSelection(tracks, selectedIds),
    [tracks, selectedIds]
  );

  const selectedTracks = useMemo(
    () => clipTracksToDisplayWindow(selectedTracksRaw, windowHours),
    [selectedTracksRaw, windowHours]
  );

  const range = useMemo(() => trackTimeRange(selectedTracks), [selectedTracks]);

  const stopPlayback = useCallback(() => {
    if (playFrameRef.current != null) {
      cancelAnimationFrame(playFrameRef.current);
      playFrameRef.current = null;
    }
    playStartRef.current = null;
    setPlaying(false);
  }, []);

  useEffect(() => {
    if (!range) {
      setCursorMs(null);
      return;
    }
    setCursorMs((prev) => {
      if (prev == null || prev < range.min || prev > range.max) return range.max;
      return prev;
    });
  }, [range?.min, range?.max]);

  useEffect(() => {
    stopPlayback();
  }, [windowHours, selectedIds.join(","), stopPlayback]);

  useEffect(() => () => stopPlayback(), [stopPlayback]);

  const runPlayback = useCallback(() => {
    if (!range || range.max <= range.min) return;
    stopPlayback();
    const from = range.min;
    const span = range.max - from;
    setCursorMs(from);
    setPlaying(true);
    playStartRef.current = { from, span, t0: performance.now() };

    const step = (now: number) => {
      const start = playStartRef.current;
      if (!start) return;
      const progress = Math.min(1, (now - start.t0) / ROUTE_TRACK_PLAY_DURATION_MS);
      setCursorMs(start.from + start.span * progress);
      if (progress < 1) {
        playFrameRef.current = requestAnimationFrame(step);
      } else {
        stopPlayback();
      }
    };
    playFrameRef.current = requestAnimationFrame(step);
  }, [range, stopPlayback]);

  const effectiveCursor = range && cursorMs != null ? cursorMs : null;
  const atMin = range && effectiveCursor != null && effectiveCursor <= range.min;
  const atMax = range && effectiveCursor != null && effectiveCursor >= range.max;
  const span = range ? range.max - range.min : 0;
  const sliderStep =
    range && span > 0
      ? Math.max(1, Math.min(60_000, Math.floor(span / 400) || 1))
      : 1;

  const sliderDisabled = !range || loading || selectedTracks.length === 0 || playing;

  return (
    <div className="route-track-timeline">
      {selectedTracks.length > 0 ? (
        <div className="route-track-active-chips" role="list" aria-label="Ausgewählte Routen">
          {selectedTracks.map((t) => (
            <span key={t.id} className="route-track-active-chip" role="listitem">
              <span className="mono">
                {TRACK_KIND_LABEL[t.kind]} · {t.label}
              </span>
              {onRemoveTrack ? (
                <button
                  type="button"
                  className="route-track-active-chip-remove"
                  aria-label={`${t.label} von Routenkarte entfernen`}
                  onClick={() => onRemoveTrack(t.id)}
                >
                  ×
                </button>
              ) : null}
            </span>
          ))}
        </div>
      ) : null}

      <p className="route-track-timeline-hint">
        Zeit mit dem Regler verschieben oder{" "}
        <strong>Abspielen</strong> (5 s vom Beginn bis Ende) — die Route wird bis zum gewählten
        Zeitpunkt gezeichnet. Fenster: {windowHours}h.
        {truncated ? (
          <>
            {" "}
            <strong>Hinweis:</strong> Daten gekürzt — nur ein Teil der Historie aus Trino.
          </>
        ) : null}
      </p>

      <div
        className="route-track-window-toggle"
        role="group"
        aria-label="Zeitfenster für Routenabruf"
      >
        <span className="route-track-window-toggle-label">Fenster</span>
        {ROUTE_TRACK_WINDOW_HOURS.map((h) => (
          <button
            key={h}
            type="button"
            className={`chip chip-sm${windowHours === h ? " on" : ""}`}
            aria-pressed={windowHours === h}
            disabled={loading}
            onClick={() => onWindowHoursChange(h)}
          >
            {h}h
          </button>
        ))}
      </div>

      <div className="route-track-timebar" aria-label="Zeitachse">
        <div className="route-track-timebar-labels mono">
          <span>
            <strong>Beginn</strong>
            <br />
            {range ? formatTrackTime(range.min) : "—"}
          </span>
          <span className="route-track-timebar-now">
            <strong>Zeitpunkt</strong>
            <br />
            {effectiveCursor != null ? formatTrackTime(effectiveCursor) : "—"}
          </span>
          <span style={{ textAlign: "right" }}>
            <strong>Ende</strong>
            <br />
            {range ? formatTrackTime(range.max) : "—"}
          </span>
        </div>
        <input
          type="range"
          className="route-track-slider"
          min={range?.min ?? 0}
          max={range?.max ?? 1}
          step={sliderStep}
          value={effectiveCursor ?? range?.max ?? 0}
          disabled={sliderDisabled}
          onChange={(e) => {
            stopPlayback();
            setCursorMs(Number(e.target.value));
          }}
        />
        <div className="route-track-timebar-actions">
          <button
            type="button"
            className="chip chip-sm route-track-play-btn"
            disabled={!range || loading || selectedTracks.length === 0}
            aria-pressed={playing}
            onClick={() => (playing ? stopPlayback() : runPlayback())}
          >
            {playing ? "⏸ Stopp" : "▶ Abspielen (5 s)"}
          </button>
          <button
            type="button"
            className="chip chip-sm"
            disabled={!range || atMin || playing}
            onClick={() => {
              stopPlayback();
              range && setCursorMs(range.min);
            }}
          >
            Zum Beginn
          </button>
          <button
            type="button"
            className="chip chip-sm"
            disabled={!range || atMax || playing}
            onClick={() => {
              stopPlayback();
              range && setCursorMs(range.max);
            }}
          >
            Zum Ende
          </button>
        </div>
      </div>

      <RouteTrackMap
        tracks={selectedTracks}
        cursorTimeMs={effectiveCursor}
        showStartMarkers={!atMin}
      />

      {!loading && selectedIds.length > 0 && selectedTracks.length === 0 ? (
        <p className="mono" style={{ color: "var(--text-muted)", fontSize: 12, marginTop: 8 }}>
          Keine Zeitpunkte für die Auswahl — MMSI prüfen oder {windowHours}h-Fenster / NiFi-Ingest.
        </p>
      ) : null}
    </div>
  );
}