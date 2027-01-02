import { type ReactNode, useMemo, useState, type MouseEvent } from "react";
import {
  OUTLIER_CATEGORY_META,
  type AisOutlierShowcaseView,
  type OutlierCategory,
  buildAisOutlierShowcase,
  type AisOutlierShowcaseInput,
  LOITER_MAP_SVG,
  loiterMapSvgFromLatLon,
  loiterMapSvgPoint,
  PIPELINE_CORRIDOR_AGENDA,
  pipelineVesselTooltipLines,
  type PipelineVessel,
} from "../lib/ais-outlier-showcase";
import { BalticBasinMapLayer } from "./BalticBasinMapLayer";

type Props = AisOutlierShowcaseInput & {
  source?: string;
  fallbackReason?: string;
};

export function AisOutlierShowcaseVisuals({
  kpi,
  byType,
  topMmsi,
  recent,
  hourly,
  velocity,
  source,
  fallbackReason,
}: Props) {
  const view = useMemo(
    () => buildAisOutlierShowcase({ kpi, byType, topMmsi, recent, hourly, velocity }),
    [kpi, byType, topMmsi, recent, hourly, velocity]
  );
  if (!view) {
    const total = kpi?.total_events != null ? String(kpi.total_events) : "0";
    const recentN = recent?.length ?? 0;
    return (
      <section className="panel ais-outlier-empty">
        <h2 className="ais-outlier-title">AIS outlier detection — 24h Baltic operations</h2>
        <p className="panel-subtitle">
          {recentN === 0
            ? "Keine Outlier-Detailzeilen im Panel `recent` — die Showcase-Karten brauchen Geo/Reason aus den letzten 24h."
            : "Outlier-Zeilen konnten nicht gelesen werden (Spalten MMSI / outlier_type / event_timestamp prüfen)."}
        </p>
        <p className="mono ais-outlier-empty-meta">
          KPI total_events={total} · recent rows={recentN}
          {source ? ` · ${source}` : ""}
          {fallbackReason ? ` · ${fallbackReason}` : ""}
        </p>
        {byType?.length ? (
          <ul className="ais-outlier-legend ais-outlier-empty-types">
            {byType.map((row) => (
              <li key={String(row.name)}>
                <span>{String(row.name)}</span>
                <span className="mono">{String(row.value ?? 0)}</span>
              </li>
            ))}
          </ul>
        ) : null}
      </section>
    );
  }
  const cats = Object.keys(OUTLIER_CATEGORY_META) as OutlierCategory[];
  const maxHourly = Math.max(1, ...view.hourly.map((h) => h.total));

  return (
    <div className="ais-outlier-showcase" aria-label="AIS outlier analytics showcase">
      <header className="ais-outlier-hero panel">
        <div>
          <h2 className="ais-outlier-title">AIS outlier detection — 24h Baltic operations</h2>
          <p className="ais-outlier-sub mono">
            Trino <code>vessel_outliers</code> · n={view.totalEvents} events · {view.uniqueMmsi} MMSI · severity ≥
            70: {view.highSeverity}
            {source ? ` · ${source}` : ""}
            {fallbackReason ? ` (fallback: ${fallbackReason})` : ""}
          </p>
        </div>
        <div className="ais-outlier-kpis">
          <Kpi label="Events (24h)" value={String(view.totalEvents)} />
          <Kpi label="Peak hour" value={view.peakHour ? `${view.peakHour.label} (${view.peakHour.count})` : "—"} />
          <Kpi label="STS events" value={String(view.sts.totalEvents)} tone="cyan" />
          <Kpi label="High severity" value={String(view.highSeverity)} tone="alert" />
        </div>
      </header>

      <section className="panel ais-outlier-panel ais-outlier-wide">
        <h3 className="ais-outlier-panel-title">24-hour temporal surge timeline</h3>
        <p className="ais-outlier-panel-sub mono">Hourly frequency by outlier class · severity pressure in sidebar</p>
        <div className="ais-outlier-temporal-layout">
          <div className="ais-outlier-chart-wrap">
            <svg viewBox="0 0 720 200" className="ais-outlier-svg" role="img" aria-label="Hourly outlier stack">
              {view.hourly.map((h, i) => {
                const barW = Math.max(6, 680 / Math.max(view.hourly.length, 1) - 2);
                const x = 24 + i * (barW + 2);
                let y0 = 170;
                const segs = cats.map((c) => {
                  const n = h.byCategory[c];
                  const hPx = (n / maxHourly) * 140;
                  y0 -= hPx;
                  return { c, n, hPx, y: y0 };
                });
                return (
                  <g key={h.hourStart}>
                    {segs
                      .filter((s) => s.n > 0)
                      .map((s) => (
                        <rect
                          key={s.c}
                          x={x}
                          y={s.y}
                          width={barW}
                          height={Math.max(1, s.hPx)}
                          fill={OUTLIER_CATEGORY_META[s.c].color}
                          fillOpacity={0.9}
                        />
                      ))}
                    <text x={x + barW / 2} y={188} textAnchor="middle" className="ais-outlier-tick">
                      {h.hourLabel.replace(":00", "")}
                    </text>
                  </g>
                );
              })}
            </svg>
            <ul className="ais-outlier-legend">
              {cats.map((c) => (
                <li key={c}>
                  <span className="ais-outlier-swatch" style={{ background: OUTLIER_CATEGORY_META[c].color }} />
                  {OUTLIER_CATEGORY_META[c].short}
                </li>
              ))}
            </ul>
          </div>
          <aside className="ais-outlier-aside">
            <AsideBlock title="Temporal surge metrics">
              <AsideRow label="Peak hour" value={view.peakHour?.label ?? "—"} highlight />
              <AsideRow label="Peak count" value={String(view.peakHour?.count ?? 0)} />
              <AsideRow label="High severity / hr (max)" value={String(Math.max(0, ...view.hourly.map((h) => h.highSeverity)))} alert />
            </AsideBlock>
          </aside>
        </div>
      </section>

      <section className="panel ais-outlier-panel ais-outlier-wide">
        <h3 className="ais-outlier-panel-title">Loitering &amp; prolonged dwell-time anomalies</h3>
        <p className="ais-outlier-panel-sub mono">Low SOG station-keeping in quadkey tiles · n={view.loitering.totalEvents}</p>
        <LoiteringMap view={view} />
      </section>

      <section className="panel ais-outlier-panel ais-outlier-wide">
        <h3 className="ais-outlier-panel-title">Extreme velocity &amp; misreported status outliers</h3>
        <p className="ais-outlier-panel-sub mono">
          {view.velocity.focusName} (MMSI {view.velocity.focusMmsi}) · {view.velocity.compare.length} vessels · extreme ≥
          {view.velocity.extremeThresholdKn} kn: {view.velocity.extremeOverThreshold}
        </p>
        <VelocityPanel view={view} />
      </section>

      <div className="ais-outlier-duo">
        <section className="panel ais-outlier-panel">
          <h3 className="ais-outlier-panel-title">Pipeline &amp; cable corridor crossings</h3>
          <p className="ais-outlier-panel-sub mono">n={view.pipeline.totalEvents} · critical ≥70: {view.pipeline.highSeverity}</p>
          <p className="ais-outlier-pipe-agenda">{PIPELINE_CORRIDOR_AGENDA}</p>
          <PipelineSchematic view={view} />
        </section>
        <section className="panel ais-outlier-panel">
          <h3 className="ais-outlier-panel-title">Ship-to-ship rendezvous clusters</h3>
          <p className="ais-outlier-panel-sub mono">
            Closest encounter {view.sts.closestM} m · n={view.sts.totalEvents}
          </p>
          <StsClusters view={view} />
        </section>
      </div>
    </div>
  );
}

function Kpi({ label, value, tone }: { label: string; value: string; tone?: "alert" | "cyan" }) {
  return (
    <div className={`ais-outlier-kpi ais-outlier-kpi--${tone ?? "neutral"}`}>
      <span className="ais-outlier-kpi-val">{value}</span>
      <span className="ais-outlier-kpi-label">{label}</span>
    </div>
  );
}

function AsideBlock({ title, children }: { title: string; children: ReactNode }) {
  return (
    <div className="ais-outlier-aside-block">
      <p className="ais-outlier-aside-title">{title}</p>
      {children}
    </div>
  );
}

function AsideRow({ label, value, highlight, alert }: { label: string; value: string; highlight?: boolean; alert?: boolean }) {
  return (
    <div className={`ais-outlier-aside-row${highlight ? " ais-outlier-aside-row--hi" : ""}${alert ? " ais-outlier-aside-row--alert" : ""}`}>
      <span>{label}</span>
      <span className="mono">{value}</span>
    </div>
  );
}

function LoiteringMap({ view }: { view: AisOutlierShowcaseView }) {
  const { w, h, pad } = LOITER_MAP_SVG;
  return (
    <div className="ais-outlier-loiter-layout">
      <svg
        viewBox={`0 0 ${w} ${h}`}
        className="ais-outlier-svg ais-outlier-map"
        role="img"
        aria-label="Baltic loitering dwell hotspots map"
      >
        <rect width={w} height={h} className="sanctions-map-bg" />
        <BalticBasinMapLayer
          width={w}
          height={h}
          pad={pad}
          idPrefix="ais-loiter"
          project={loiterMapSvgFromLatLon}
          lonLines={[12, 16, 20]}
        />
        <text x={w / 2} y={22} textAnchor="middle" className="ais-outlier-map-title">
          Baltic dwell hotspots
        </text>
        {view.loitering.pins.map((p) => {
          const { x, y } = loiterMapSvgPoint(p.plotX, p.plotY);
          return (
            <g key={`${p.mmsi}-${p.plotX}-${p.plotY}`} transform={`translate(${x}, ${y})`}>
              <rect x={-14} y={-14} width={28} height={28} className="ais-outlier-tile" />
              <circle r={5} fill="#ff9800" fillOpacity={0.9} />
              <title>
                {p.shipName}: {p.dwellMin} min, {p.speed.toFixed(1)} kn
              </title>
            </g>
          );
        })}
      </svg>
      <aside className="ais-outlier-aside">
        <AsideBlock title="Loitering metrics">
          <AsideRow label="Loitering events" value={String(view.loitering.totalEvents)} />
          <AsideRow label="Peak dwell" value={`${view.loitering.peakDwellMin} min`} highlight />
          <AsideRow label="Single-tile share" value={`${view.loitering.oneTilePct}%`} />
        </AsideBlock>
        <ol className="ais-outlier-pin-list">
          {view.loitering.pins.slice(0, 6).map((p) => (
            <li key={p.mmsi}>
              <strong>{p.shipName}</strong>
              <span className="mono">
                {p.dwellMin} min · {p.speed.toFixed(1)} kn
              </span>
            </li>
          ))}
        </ol>
      </aside>
    </div>
  );
}

function VelocityPanel({ view }: { view: AisOutlierShowcaseView }) {
  const pts = view.velocity.points;
  const compareN = view.velocity.compare.length;
  const compareExtra = Math.max(0, compareN) * 22;
  const w = 520;
  const h = 160;
  return (
    <div className="ais-outlier-velocity-layout">
      <svg viewBox={`0 0 ${w} ${h + 80 + compareExtra}`} className="ais-outlier-svg">
        <text x={16} y={16} className="ais-outlier-map-title">
          High-speed transit corridor
        </text>
        {pts.length > 1 ? (
          <polyline
            points={pts
              .map((p, i) => {
                const x = 30 + (i / (pts.length - 1)) * (w - 60);
                const y = h - 10 - (p.sog / 55) * (h - 30);
                return `${x},${y}`;
              })
              .join(" ")}
            fill="none"
            stroke="#ff7043"
            strokeWidth={2.5}
            className="ais-outlier-velocity-line"
          />
        ) : null}
        {pts.map((p, i) => {
          const x = 30 + (pts.length > 1 ? (i / (pts.length - 1)) * (w - 60) : w / 2);
          const y = h - 10 - (p.sog / 55) * (h - 30);
          return (
            <g key={`${p.label}-${i}`}>
              <circle cx={x} cy={y} r={4} fill="#ffab91" />
              <text x={x} y={y - 8} textAnchor="middle" className="ais-outlier-tick">
                {p.sog.toFixed(1)} kn
              </text>
            </g>
          );
        })}
        {view.velocity.compare.map((row, i) => {
          const y = h + 28 + i * 22;
          const maxKn = 60;
          const bw = ((w - 80) * row.sog) / maxKn;
          const baseW = ((w - 80) * row.baselineP99) / maxKn;
          return (
            <g key={row.mmsi}>
              <text x={8} y={y + 4} className="ais-outlier-bar-label">
                {row.shipName.slice(0, 18)}
              </text>
              <rect x={120} y={y - 8} width={baseW} height={6} fill="#455a64" />
              <rect x={120} y={y - 2} width={bw} height={10} fill="#ff7043" opacity={0.9} />
              <text x={w - 8} y={y + 4} textAnchor="end" className="ais-outlier-tick">
                {row.sog.toFixed(1)} kn (+{row.exceedance.toFixed(1)})
              </text>
            </g>
          );
        })}
      </svg>
      <aside className="ais-outlier-aside">
        <AsideBlock title="Velocity outlier analytics">
          <AsideRow
            label={`Extreme SOG (≥${view.velocity.extremeThresholdKn} kn)`}
            value={String(view.velocity.extremeOverThreshold)}
            alert
          />
          <AsideRow label="P99 exceedances" value={String(view.velocity.baselineExceedances)} />
          <p className="ais-outlier-note">Physical feasibility: flag spoofing / transponder faults when SOG exceeds class envelope.</p>
        </AsideBlock>
      </aside>
    </div>
  );
}

function PipelineSchematic({ view }: { view: AisOutlierShowcaseView }) {
  const vessels = view.pipeline.vessels;
  const [tip, setTip] = useState<{ x: number; y: number; vessel: PipelineVessel } | null>(null);

  const showTip = (vessel: PipelineVessel, e: React.MouseEvent) => {
    const root = (e.currentTarget as SVGGraphicsElement).closest(".ais-outlier-pipe-layout");
    const box = root?.getBoundingClientRect();
    if (!box) return;
    setTip({
      x: e.clientX - box.left + 12,
      y: e.clientY - box.top + 12,
      vessel,
    });
  };

  return (
    <div className="ais-outlier-pipe-layout" onMouseLeave={() => setTip(null)}>
      <svg
        viewBox="0 0 400 220"
        className="ais-outlier-svg"
        role="img"
        aria-label="Pipeline and cable corridor crossing density by vessel hotspot"
      >
        <path
          d="M 20 120 Q 120 40 200 100 T 380 80"
          className="ais-outlier-pipe-line"
          aria-hidden
        />
        <path
          d="M 20 150 Q 140 130 220 140 T 380 160"
          className="ais-outlier-pipe-line ais-outlier-pipe-line--power"
          aria-hidden
        />
        <text x={200} y={24} textAnchor="middle" className="ais-outlier-map-title">
          Corridor crossing density
        </text>
        <text x={52} y={200} className="ais-outlier-pipe-legend">
          Gas corridor
        </text>
        <text x={52} y={212} className="ais-outlier-pipe-legend ais-outlier-pipe-legend--power">
          Power cable
        </text>
        {vessels.length === 0 ? (
          <text x={200} y={115} textAnchor="middle" className="ais-outlier-tick">
            No pipeline crossings in 24h window
          </text>
        ) : (
          vessels.map((v) => {
            const title = pipelineVesselTooltipLines(v).join(" · ");
            return (
              <g
                key={v.mmsi}
                transform={`translate(${v.schematicX - 18}, ${v.schematicY - 11})`}
                className="ais-outlier-crossing-hit"
                tabIndex={0}
                role="button"
                aria-label={title}
                onMouseEnter={(e) => showTip(v, e)}
                onMouseMove={(e) => showTip(v, e)}
                onFocus={(e) => showTip(v, e as unknown as MouseEvent)}
                onBlur={() => setTip(null)}
              >
                <title>{title}</title>
                <rect width={36} height={22} rx={3} className="ais-outlier-crossing-badge" />
                <text x={18} y={15} textAnchor="middle" className="ais-outlier-tick">
                  ×{Math.max(1, v.crossings)}
                </text>
              </g>
            );
          })
        )}
      </svg>
      {tip ? (
        <div
          className="ais-outlier-pipe-tooltip"
          style={{ left: tip.x, top: tip.y }}
          role="tooltip"
        >
          <p className="ais-outlier-pipe-tooltip-vessel">{tip.vessel.shipName}</p>
          <ul className="ais-outlier-pipe-tooltip-lines mono">
            {pipelineVesselTooltipLines(tip.vessel).slice(1).map((line) => (
              <li key={line}>{line}</li>
            ))}
          </ul>
        </div>
      ) : null}
      <ul className="ais-outlier-rank">
        {vessels.map((v) => {
          const title = pipelineVesselTooltipLines(v).join(" · ");
          return (
            <li key={v.mmsi} title={title}>
              <strong>{v.shipName}</strong>
              <span className="mono">
                {v.events} ev · {v.crossings} crossings · min {v.minSog.toFixed(1)} kn
              </span>
            </li>
          );
        })}
      </ul>
    </div>
  );
}

function StsClusters({ view }: { view: AisOutlierShowcaseView }) {
  return (
    <div className="ais-outlier-sts-layout">
      {view.sts.clusters.map((cl) => (
        <div key={cl.id} className="ais-outlier-sts-cluster">
          <p className="ais-outlier-cluster-title">{cl.title}</p>
          <svg viewBox="0 0 200 160" className="ais-outlier-svg">
            <circle cx={100} cy={80} r={70} className="ais-outlier-sts-ring" />
            {cl.nodes.map((n, i) => {
              const a = (i / cl.nodes.length) * Math.PI * 2 - Math.PI / 2;
              const cx = 100 + Math.cos(a) * 52;
              const cy = 80 + Math.sin(a) * 52;
              return (
                <g key={n.mmsi}>
                  <line x1={100} y1={80} x2={cx} y2={cy} stroke="#4dd0e1" strokeOpacity={0.5} />
                  <circle cx={cx} cy={cy} r={i === 0 ? 8 : 6} fill={i === 0 ? "#ffd54f" : "#4fc3f7"} />
                  <title>
                    {n.shipName} · {n.sog.toFixed(1)} kn
                  </title>
                </g>
              );
            })}
          </svg>
        </div>
      ))}
      <ul className="ais-outlier-rank">
        {view.sts.topVessels.slice(0, 5).map((v) => (
          <li key={v.shipName}>
            <strong>{v.shipName}</strong>
            <span className="mono">
              {v.events} events · max sev {v.maxSeverity}
            </span>
          </li>
        ))}
      </ul>
    </div>
  );
}