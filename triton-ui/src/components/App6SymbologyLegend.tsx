import { APP6_LAGEBILD_LEGEND, APP6_PUBLICATION } from "../lib/nato-app6";

type Props = {
  compact?: boolean;
  className?: string;
};

export function App6SymbologyLegend({ compact = false, className = "" }: Props) {
  return (
    <section
      className={`panel app6-symbology-legend ${compact ? "app6-symbology-legend--compact" : ""} ${className}`.trim()}
      aria-labelledby="app6-legend-title"
    >
      <h2 id="app6-legend-title" className="panel-title" style={{ marginBottom: compact ? 4 : 8 }}>
        {APP6_PUBLICATION.id} · {APP6_PUBLICATION.focusDe}
      </h2>
      {!compact ? (
        <p className="text-muted" style={{ fontSize: 11, marginTop: 0 }}>
          {APP6_PUBLICATION.category} — {APP6_PUBLICATION.title}. Seefahrzeuge werden per{" "}
          <span className="mono">milsymbol</span> aus SIDC-Stammdaten (
          <span className="mono">app6-fleet-sidc.json</span>, Klasse aus{" "}
          <span className="mono">german_navy_fleet.class</span>) gerendert; Fallback auf vereinfachte Rahmen.
        </p>
      ) : (
        <p className="text-muted" style={{ fontSize: 10, marginTop: 0 }}>
          {APP6_PUBLICATION.category} · {APP6_PUBLICATION.id}
        </p>
      )}
      <ul className="app6-legend-list">
        {APP6_LAGEBILD_LEGEND.map((row) => (
          <li key={row.key} className="app6-legend-row">
            <span
              className="app6-legend-swatch"
              style={{
                background: row.swatch,
                boxShadow: `inset 0 0 0 2px ${row.frame}`,
              }}
              aria-hidden
            />
            <span>
              <span className="app6-legend-label">{row.labelDe}</span>
              {!compact ? (
                <span className="text-muted app6-legend-hint"> — {row.app6Hint}</span>
              ) : null}
            </span>
          </li>
        ))}
      </ul>
    </section>
  );
}