import { useEffect, useMemo, useState } from "react";
import { tracksForSelection, type PositionTrack } from "../lib/position-tracks";
import { formatTrackTime, trackTimeRange } from "../lib/track-timeline";
import { TRACK_KIND_LABEL } from "../lib/fleet-labels";
import { RouteTrackMap } from "./RouteTrackMap";

type Props = {
  tracks: PositionTrack[];
  /** Track ids to draw (up to 5 on Lagebild); order preserved for legend chips. */
  selectedIds: string[];
  loading?: boolean;
  truncated?: boolean;
  onRemoveTrack?: (trackId: string) => void;
};

export function RouteTrackTimeline({
  tracks,
  selectedIds,
  loading,
  truncated,
  onRemoveTrack,
}: Props) {
  const [cursorMs, setCursorMs] = useState<number | null>(null);

  const selectedTracks = useMemo(
    () => tracksForSelection(tracks, selectedIds),
    [tracks, selectedIds]
  );

  const range = useMemo(() => trackTimeRange(selectedTracks), [selectedTracks]);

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

  const effectiveCursor = range && cursorMs != null ? cursorMs : null;
  const atMin = range && effectiveCursor != null && effectiveCursor <= range.min;
  const atMax = range && effectiveCursor != null && effectiveCursor >= range.max;
  const span = range ? range.max - range.min : 0;
  const sliderStep =
    range && span > 0
      ? Math.max(1, Math.min(60_000, Math.floor(span / 400) || 1))
      : 1;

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
        Zeit mit dem Regler verschieben — die Route wird dynamisch bis zum gewählten Zeitpunkt gezeichnet.
        {truncated ? (
          <>
            {" "}
            <strong>Hinweis:</strong> Daten gekürzt — nur ein Teil der 24h-Historie aus Trino.
          </>
        ) : null}
      </p>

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
          disabled={!range || loading || selectedTracks.length === 0}
          onChange={(e) => setCursorMs(Number(e.target.value))}
        />
        <div className="route-track-timebar-actions">
          <button
            type="button"
            className="chip chip-sm"
            disabled={!range || atMin}
            onClick={() => range && setCursorMs(range.min)}
          >
            Zum Beginn
          </button>
          <button
            type="button"
            className="chip chip-sm"
            disabled={!range || atMax}
            onClick={() => range && setCursorMs(range.max)}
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
          Keine Zeitpunkte für die Auswahl — MMSI prüfen oder 24h-Fenster / NiFi-Ingest.
        </p>
      ) : null}
    </div>
  );
}