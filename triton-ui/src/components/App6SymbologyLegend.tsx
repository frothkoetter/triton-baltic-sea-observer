import {
  APP6_LAGEBILD_INFRA_LEGEND,
  APP6_LAGEBILD_LEGEND,
  APP6_LAGEBILD_ROW_LAYERS,
  APP6_PUBLICATION,
  type LagebildLegendLayers,
} from "../lib/nato-app6";

type Props = {
  compact?: boolean;
  className?: string;
  /** Bottom-right overlay on the map (Lagebild). */
  overlay?: boolean;
  /** Dense two-column legend for map overlay. */
  mini?: boolean;
  /** When set, only rows for enabled layers are shown (plus infra rows). */
  layers?: LagebildLegendLayers;
};

function rowVisible(
  rowKey: (typeof APP6_LAGEBILD_LEGEND)[number]["key"],
  layers: LagebildLegendLayers | undefined
): boolean {
  if (!layers) return true;
  const keys = APP6_LAGEBILD_ROW_LAYERS[rowKey];
  return keys.some((k) => layers[k]);
}

function infraVisible(
  layerKey: (typeof APP6_LAGEBILD_INFRA_LEGEND)[number]["layerKey"],
  layers: LagebildLegendLayers | undefined
): boolean {
  if (!layers) return true;
  return Boolean(layers[layerKey]);
}

export function App6SymbologyLegend({
  compact = false,
  className = "",
  overlay = false,
  mini = false,
  layers,
}: Props) {
  const symRows = APP6_LAGEBILD_LEGEND.filter((row) => rowVisible(row.key, layers));
  const infraRows = APP6_LAGEBILD_INFRA_LEGEND.filter((row) =>
    infraVisible(row.layerKey, layers)
  );
  const allRows = [...symRows, ...infraRows];

  if (layers && allRows.length === 0) return null;

  const dense = mini || overlay;

  return (
    <section
      className={[
        "panel app6-symbology-legend",
        compact ? "app6-symbology-legend--compact" : "",
        dense ? "app6-symbology-legend--mini" : "",
        overlay ? "app6-symbology-legend--overlay" : "",
        className,
      ]
        .filter(Boolean)
        .join(" ")}
      aria-labelledby="app6-legend-title"
    >
      <h2 id="app6-legend-title" className="panel-title" style={{ marginBottom: dense ? 4 : 8 }}>
        {dense ? `${APP6_PUBLICATION.id} · Legende` : `${APP6_PUBLICATION.id} · ${APP6_PUBLICATION.focusDe}`}
      </h2>
      {!compact && !dense ? (
        <p className="text-muted" style={{ fontSize: 11, marginTop: 0 }}>
          {APP6_PUBLICATION.category} — {APP6_PUBLICATION.title}. Seefahrzeuge werden per{" "}
          <span className="mono">milsymbol</span> aus SIDC-Stammdaten (
          <span className="mono">app6-fleet-sidc.json</span>, Klasse aus{" "}
          <span className="mono">german_navy_fleet.class</span>) gerendert; Fallback auf vereinfachte Rahmen.
        </p>
      ) : !dense ? (
        <p className="text-muted" style={{ fontSize: 10, marginTop: 0 }}>
          {APP6_PUBLICATION.category} · {APP6_PUBLICATION.id}
        </p>
      ) : null}
      <ul className="app6-legend-list">
        {symRows.map((row) => (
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
              {!compact && !dense ? (
                <span className="text-muted app6-legend-hint"> — {row.app6Hint}</span>
              ) : null}
            </span>
          </li>
        ))}
        {infraRows.map((row) => (
          <li key={row.key} className="app6-legend-row app6-legend-row--infra">
            <span
              className={`app6-legend-swatch app6-legend-swatch--${row.swatchKind}`}
              style={{
                background: row.swatch,
                ...(row.swatchKind === "area"
                  ? { boxShadow: `inset 0 0 0 1px ${"frame" in row ? row.frame : "#f9a825"}` }
                  : {}),
              }}
              aria-hidden
            />
            <span className="app6-legend-label">{row.labelDe}</span>
          </li>
        ))}
      </ul>
    </section>
  );
}