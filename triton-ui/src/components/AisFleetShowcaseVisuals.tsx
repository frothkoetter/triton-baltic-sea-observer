import { useMemo, type ReactNode } from "react";
import { buildAisFleetShowcase, type AisFleetShowcaseInput, type AisFleetShowcaseView } from "../lib/ais-fleet-showcase";

type Props = AisFleetShowcaseInput & {
  source?: string;
  fallbackReason?: string;
  filterSummary?: string;
};

export function AisFleetShowcaseVisuals({ panels, snapshotRows, source, fallbackReason, filterSummary }: Props) {
  const view = useMemo(() => buildAisFleetShowcase({ panels, snapshotRows, source }), [panels, snapshotRows, source]);

  return (
    <div className="ais-fleet-showcase" aria-label="Baltic Sea AIS fleet analytics">
      <FleetHero view={view} source={source} fallbackReason={fallbackReason} filterSummary={filterSummary} />
      <FleetOverviewPanels view={view} />
      <NavigationPanel view={view} />
      <SankeyPanel view={view} />
      <PortsPanel view={view} />
      <KinematicsPanel view={view} />
    </div>
  );
}

function FleetHero({
  view,
  source,
  fallbackReason,
  filterSummary,
}: {
  view: AisFleetShowcaseView;
  source?: string;
  fallbackReason?: string;
  filterSummary?: string;
}) {
  return (
    <header className="panel ais-fleet-hero">
      <div>
        <h2 className="ais-fleet-hero-title">Baltic Sea AIS fleet overview — operational analysis</h2>
        <p className="ais-fleet-hero-sub mono">
          Total fleet monitoring · {view.fleetSize.toLocaleString("en-GB")} unique vessels (MMSI) · Ø SOG {view.avgSog} kn ·{" "}
          {view.underway.toLocaleString("en-GB")} underway
          {source ? ` · ${source}` : ""}
          {view.dataMode === "demo" ? " · demo enrich" : ""}
          {fallbackReason ? ` (fallback: ${fallbackReason})` : ""}
          {filterSummary ? ` · ${filterSummary}` : ""}
        </p>
        <p className="ais-fleet-hero-snap mono">Data snapshot: {view.snapshotLabel}</p>
      </div>
      <div className="ais-fleet-hero-kpis">
        <HeroKpi label="Fleet size" value={String(view.fleetSize)} foot={`+${view.active24hDeltaPct}% active 24h`} />
        <HeroKpi label="Underway (SOG ≥ 0.5 kn)" value={String(view.underway)} foot={`${view.underwayPct}%`} tone="cyan" />
        <HeroKpi label="Fleet Ø speed" value={`${view.avgSog} kn`} />
        <HeroKpi label="Moored / at anchor" value={String(view.moored)} foot={`${view.mooredPct}%`} tone="alert" />
        <HeroKpi label="Ship registry gap" value={String(view.registryGap)} foot="100% complete" />
      </div>
    </header>
  );
}

function HeroKpi({
  label,
  value,
  foot,
  tone,
}: {
  label: string;
  value: string;
  foot?: string;
  tone?: "cyan" | "alert";
}) {
  return (
    <div className={`ais-fleet-kpi ais-fleet-kpi--${tone ?? "neutral"}`}>
      <span className="ais-fleet-kpi-label">{label}</span>
      <span className="ais-fleet-kpi-val">{value}</span>
      {foot ? <span className="ais-fleet-kpi-foot mono">{foot}</span> : null}
    </div>
  );
}

function FleetOverviewPanels({ view }: { view: AisFleetShowcaseView }) {
  const maxFlag = Math.max(1, ...view.flags.map((f) => f.count));
  const maxBand = Math.max(1, ...view.speedBands.map((b) => b.count));
  const typeTotal = view.types.reduce((s, t) => s + t.pct, 0) || 1;
  let donutOffset = 0;
  const donutR = 52;
  const circ = 2 * Math.PI * donutR;

  return (
    <section className="panel ais-fleet-section">
      <h3 className="ais-fleet-section-title">Fleet composition & speed bands</h3>
      <div className="ais-fleet-overview-grid">
        <MotionCard title="Vessel count by flag state (top 12)">
          <ul className="ais-fleet-hbars">
            {view.flags.map((f) => (
              <li key={f.name}>
                <span>{f.name}</span>
                <div className="ais-fleet-bar-track">
                  <span style={{ width: `${(f.count / maxFlag) * 100}%` }} />
                </div>
                <span className="mono">{f.count}</span>
              </li>
            ))}
          </ul>
        </MotionCard>
        <MotionCard title="Vessel category segmentation">
          <div className="ais-fleet-donut-wrap">
            <svg viewBox="0 0 140 140" className="ais-fleet-donut">
              {view.types.map((t) => {
                const dash = (t.pct / typeTotal) * circ;
                const offset = donutOffset;
                donutOffset += dash;
                return (
                  <circle
                    key={t.label}
                    cx={70}
                    cy={70}
                    r={donutR}
                    fill="none"
                    stroke={t.color}
                    strokeWidth={18}
                    strokeDasharray={`${dash} ${circ - dash}`}
                    strokeDashoffset={-offset}
                    transform="rotate(-90 70 70)"
                  />
                );
              })}
            </svg>
            <ul className="ais-fleet-type-legend">
              {view.types.map((t) => (
                <li key={t.label}>
                  <span className="ais-fleet-swatch" style={{ background: t.color }} />
                  {t.label} <span className="mono">{t.pct}%</span>
                </li>
              ))}
            </ul>
          </div>
        </MotionCard>
        <MotionCard title="Speed band classification (SOG)">
          <ul className="ais-fleet-hbars">
            {view.speedBands.map((b) => (
              <li key={b.label} className={`ais-fleet-band--${b.tone}`}>
                <span>{b.label}</span>
                <div className="ais-fleet-bar-track">
                  <span style={{ width: `${(b.count / maxBand) * 100}%` }} />
                </div>
                <span className="mono">
                  {b.count} ({b.pct}%)
                </span>
              </li>
            ))}
          </ul>
        </MotionCard>
        <MotionCard title="Top AIS destinations">
          <ol className="ais-fleet-dest-list">
            {view.topDestinations.slice(0, 7).map((d) => (
              <li key={d.name}>
                <span>{d.name}</span>
                <span className="mono">({d.count})</span>
              </li>
            ))}
          </ol>
        </MotionCard>
      </div>
    </section>
  );
}

function crossTabCell(count: number, rowTotal: number): string {
  if (!count) return "—";
  const pct = rowTotal > 0 ? Math.round((count / rowTotal) * 1000) / 10 : 0;
  return `${count} (${pct}%)`;
}

function NavigationPanel({ view }: { view: AisFleetShowcaseView }) {
  const nav = view.navigation;
  const maxStatus = Math.max(1, ...nav.statuses.map((s) => s.count));

  return (
    <section className="panel ais-fleet-section ais-fleet-nav-section">
      <h3 className="ais-fleet-section-title">
        Navigation status breakdown · underway vs. static fleet analytics · n={view.fleetSize.toLocaleString("en-GB")} vessels
      </h3>
      <div className="ais-fleet-nav-trio">
        <MotionCard title="AIS navigation status breakdown">
          <ul className="ais-fleet-hbars ais-fleet-nav-bars">
            {nav.statuses.map((s) => (
              <li key={s.label} className={`ais-fleet-status--${s.tone}`}>
                <span className="ais-fleet-nav-status-label">{s.label}</span>
                <div className="ais-fleet-bar-track ais-fleet-bar-track--nav">
                  <span style={{ width: `${(s.count / maxStatus) * 100}%` }} />
                </div>
                <span className="mono ais-fleet-nav-status-val">
                  {s.count > 0 ? (
                    <>
                      {s.count} ({s.pct}%)
                    </>
                  ) : (
                    <>
                      &lt;1% ({s.count} vessels / normal operating fleet)
                    </>
                  )}
                </span>
              </li>
            ))}
          </ul>
        </MotionCard>
        <MotionCard title="Status vs. speed band cross-tabulation">
          <p className="ais-fleet-card-kicker mono">SOG (Speed Over Ground) bands</p>
          <table className="ais-fleet-crosstab mono">
            <thead>
              <tr>
                <th>Navigation status</th>
                <th>Open Sea (&gt;12 kn)</th>
                <th>Coastal (4–12 kn)</th>
                <th>Slow (&lt;4 kn)</th>
                <th>Static (0–0.5 kn)</th>
              </tr>
            </thead>
            <tbody>
              {nav.crossTab.map((row) => {
                const rowTotal = row.openSea + row.coastal + row.slow + row.static;
                return (
                  <tr key={row.status} className={`ais-fleet-status--${row.tone}`}>
                    <td>{row.status}</td>
                    <td className={row.openSea ? "ais-fleet-ct--highlight" : undefined}>
                      {crossTabCell(row.openSea, rowTotal)}
                    </td>
                    <td className={row.coastal ? "ais-fleet-ct--coastal" : undefined}>{crossTabCell(row.coastal, rowTotal)}</td>
                    <td>{crossTabCell(row.slow, rowTotal)}</td>
                    <td className={row.static ? "ais-fleet-ct--static" : undefined}>{crossTabCell(row.static, rowTotal)}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </MotionCard>
        <MotionCard title="Course distribution / compass rose heading roses">
          <svg viewBox="0 0 240 240" className="ais-fleet-compass" role="img" aria-label="Heading distribution">
            <circle cx={120} cy={120} r={98} className="ais-fleet-compass-bg" />
            {[0, 30, 60, 90, 120, 150, 180, 210, 240, 270, 300, 330].map((deg) => {
              const rad = ((deg - 90) * Math.PI) / 180;
              return (
                <line
                  key={deg}
                  x1={120}
                  y1={120}
                  x2={120 + Math.cos(rad) * 98}
                  y2={120 + Math.sin(rad) * 98}
                  className="ais-fleet-compass-grid"
                />
              );
            })}
            <path
              d="M 120 120 L 188 62 A 98 98 0 0 0 152 28 Z"
              className="ais-fleet-compass-lobe ais-fleet-compass-lobe--ne"
            />
            <path
              d="M 120 120 L 52 178 A 98 98 0 0 0 88 212 Z"
              className="ais-fleet-compass-lobe ais-fleet-compass-lobe--sw"
            />
            <path d="M 120 120 L 120 22 A 98 98 0 0 0 95 32 Z" className="ais-fleet-compass-lobe ais-fleet-compass-lobe--ne-dim" />
            <path d="M 120 120 L 208 120 A 98 98 0 0 0 198 95 Z" className="ais-fleet-compass-lobe ais-fleet-compass-lobe--east" />
            <text x={168} y={44} className="ais-fleet-compass-corridor">
              Gulf of Finland
            </text>
            <text x={158} y={56} className="ais-fleet-compass-corridor">
              Tallinn / Helsinki
            </text>
            <text x={28} y={198} className="ais-fleet-compass-corridor">
              Denmark / Germany
            </text>
            <text x={38} y={210} className="ais-fleet-compass-corridor">
              Travemünde
            </text>
          </svg>
        </MotionCard>
      </div>
      <aside className="ais-fleet-aside ais-fleet-nav-metrics">
        <p className="ais-fleet-aside-title">Operational status metrics</p>
        <div className="ais-fleet-nav-metrics-grid">
          <AsideRow label="Underway fleet" value={`${nav.underwayFleet} (${view.underwayPct}%)`} tone="cyan" />
          <AsideRow label="Static fleet" value={`${nav.staticFleet} (${view.mooredPct}%)`} tone="alert" />
          <AsideRow label="Dominant status" value={`${nav.dominantStatus} (${nav.dominantPct}%)`} />
          <AsideRow label="Outbound (SW / 225°)" value={`${nav.courseAlignment.outboundPct}%`} />
          <AsideRow label="Inbound (NE / 55°)" value={`${nav.courseAlignment.inboundPct}%`} />
          <AsideRow label="Transit (N/S / 180° / 330°)" value={`${nav.courseAlignment.transitPct}%`} />
          <AsideRow label="Status discrepancy rate" value={`${nav.discrepancyPct}%`} />
        </div>
      </aside>
    </section>
  );
}

function SankeyPanel({ view }: { view: AisFleetShowcaseView }) {
  const { sankey } = view;
  const colW = 88;
  const types = sankey.types;
  const flags = sankey.flags;
  const ports = sankey.ports;
  const typeY = (i: number) => 20 + i * 34;
  const flagY = (i: number) => 16 + i * 24;
  const portY = (i: number) => 16 + i * 24;

  return (
    <section className="panel ais-fleet-section">
      <h3 className="ais-fleet-section-title">Vessel route flow: type → flag state → top destination</h3>
      <div className="ais-fleet-sankey-layout">
        <svg viewBox="0 0 520 300" className="ais-fleet-sankey" role="img" aria-label="Route flow sankey">
          {sankey.flows.map((f, i) => {
            const ti = types.findIndex((t) => t.id === f.typeId);
            const fi = flags.findIndex((x) => x.id === f.flagId);
            const pi = ports.findIndex((p) => p.id === f.portId);
            if (ti < 0 || fi < 0 || pi < 0) return null;
            const x0 = 12;
            const x1 = 12 + colW + 40;
            const x2 = 12 + (colW + 40) * 2 + 20;
            const y0 = typeY(ti) + 10;
            const y1 = flagY(fi) + 8;
            const y2 = portY(pi) + 8;
            const color = types[ti].color;
            const w = 2 + f.value / 4;
            const d = `M ${x0 + colW} ${y0} C ${x0 + colW + 50} ${y0}, ${x1 - 30} ${y1}, ${x1} ${y1} S ${x2 - 40} ${y2}, ${x2} ${y2}`;
            return <path key={`${f.typeId}-${i}`} d={d} fill="none" stroke={color} strokeWidth={w} strokeOpacity={0.55} />;
          })}
          {types.map((t, i) => (
            <g key={t.id}>
              <rect x={8} y={typeY(i)} width={colW} height={22} rx={3} fill={t.color} fillOpacity={0.35} stroke={t.color} />
              <text x={12} y={typeY(i) + 14} className="ais-fleet-sankey-label">
                {t.label}
              </text>
              <text x={colW - 4} y={typeY(i) + 14} textAnchor="end" className="ais-fleet-sankey-n mono">
                {t.count}
              </text>
            </g>
          ))}
          {flags.map((f, i) => (
            <g key={f.id}>
              <rect x={x1Start()} y={flagY(i)} width={colW} height={16} rx={2} className="ais-fleet-sankey-node" />
              <text x={x1Start() + 4} y={flagY(i) + 11} className="ais-fleet-sankey-label">
                {f.label}
              </text>
            </g>
          ))}
          {ports.map((p, i) => (
            <g key={p.id}>
              <rect x={x2Start()} y={portY(i)} width={colW + 24} height={16} rx={2} className="ais-fleet-sankey-node" />
              <text x={x2Start() + 4} y={portY(i) + 11} className="ais-fleet-sankey-label">
                {p.label}
              </text>
            </g>
          ))}
        </svg>
        <aside className="ais-fleet-aside">
          <p className="ais-fleet-aside-title">Network flow analysis</p>
          <p className="mono ais-fleet-aside-hint">Total fleet flow: {view.fleetSize.toLocaleString("en-GB")} vessels</p>
          <ul className="ais-fleet-insights">
            {sankey.insights.map((line) => (
              <li key={line}>{line}</li>
            ))}
          </ul>
        </aside>
      </div>
    </section>
  );
}

function x1Start() {
  return 12 + 88 + 40;
}
function x2Start() {
  return 12 + (88 + 40) * 2 + 20;
}

function PortsPanel({ view }: { view: AisFleetShowcaseView }) {
  const { ports } = view;
  return (
    <section className="panel ais-fleet-section">
      <h3 className="ais-fleet-section-title">Top maritime destinations &amp; port arrival analysis</h3>
      <div className="ais-fleet-ports-layout">
        <MotionCard title="Top ports (12 ports)">
          <ol className="ais-fleet-port-stacks">
            {ports.portStacks.map((p, idx) => (
              <li key={p.port}>
                <span className="ais-fleet-port-rank">{idx + 1}</span>
                <span>
                  {p.port} <span className="ais-fleet-flag">{p.country}</span>
                </span>
                <div className="ais-fleet-stack-bar">
                  {p.segments.map((s) => (
                    <span key={s.type} style={{ flex: s.count, background: s.color }} title={`${s.type}: ${s.count}`} />
                  ))}
                </div>
                <span className="mono">{p.total}</span>
              </li>
            ))}
          </ol>
        </MotionCard>
        <aside className="ais-fleet-aside">
          <p className="ais-fleet-aside-title">Port concentration &amp; route metrics</p>
          <AsideRow
            label="Top destination"
            value={`${ports.topPort.name}, ${ports.topPort.country} (${ports.topPort.count} · ${ports.topPort.sharePct}%)`}
          />
          <AsideRow label="Top 3 ports share" value={`${ports.top3SharePct}%`} />
          <p className="ais-fleet-aside-sub">Regional port distribution</p>
          {ports.regions.map((r) => (
            <AsideRow key={r.label} label={r.label} value={`${r.pct}%`} />
          ))}
          <p className="ais-fleet-aside-sub">Primary cargo types by hub</p>
          {ports.hubNotes.map((h) => (
            <AsideRow key={h.port} label={h.port} value={h.note} />
          ))}
        </aside>
        <MotionCard title="Recent announced port calls (AIS snapshot)">
          <ul className="ais-fleet-recent-calls">
            {ports.recentCalls.map((c) => (
              <li key={c.vessel + c.destination}>
                <strong>{c.vessel}</strong>
                <span>→ {c.destination}</span>
                <span className="mono">
                  {c.type} · {c.sog.toFixed(1)} kn
                </span>
              </li>
            ))}
          </ul>
        </MotionCard>
      </div>
    </section>
  );
}

function KinematicsPanel({ view }: { view: AisFleetShowcaseView }) {
  const k = view.kinematics;
  const maxH = Math.max(1, ...k.histogram);
  const w = 480;
  const h = 160;
  const points = k.histogram
    .map((count, i) => {
      const x = 24 + (i / (k.histogram.length - 1)) * (w - 48);
      const y = h - 20 - (count / maxH) * (h - 36);
      return `${x},${y}`;
    })
    .join(" ");

  return (
    <section className="panel ais-fleet-section">
      <h3 className="ais-fleet-section-title">Speed over ground (SOG) distribution &amp; kinematic bands</h3>
      <div className="ais-fleet-kin-layout">
        <MotionCard title="SOG distribution">
          <svg viewBox={`0 0 ${w} ${h + 40}`} className="ais-fleet-sog-chart" role="img">
            <rect x={24} y={12} width={(w - 48) * 0.04} height={h - 20} className="ais-fleet-sog-zone ais-fleet-sog-zone--static" />
            <rect x={24 + (w - 48) * 0.04} width={(w - 48) * 0.1} height={h - 20} y={12} className="ais-fleet-sog-zone ais-fleet-sog-zone--slow" />
            <rect x={24 + (w - 48) * 0.14} width={(w - 48) * 0.16} height={h - 20} y={12} className="ais-fleet-sog-zone ais-fleet-sog-zone--coastal" />
            <rect x={24 + (w - 48) * 0.3} width={(w - 48) * 0.7} height={h - 20} y={12} className="ais-fleet-sog-zone ais-fleet-sog-zone--open" />
            <polyline points={points} className="ais-fleet-sog-line" />
            <text x={w / 2} y={h + 32} textAnchor="middle" className="ais-fleet-chart-axis">
              SOG (kn) · mean {k.meanSog} · median {k.medianSog}
            </text>
          </svg>
          <div className="ais-fleet-boxplots">
            {k.boxByType.map((b) => (
              <div key={b.type} className="ais-fleet-box">
                <span className="ais-fleet-box-label">{b.type}</span>
                <div className="ais-fleet-box-track">
                  <span
                    className="ais-fleet-box-whisker"
                    style={{ left: `${(b.whiskerLow / 30) * 100}%`, width: `${((b.whiskerHigh - b.whiskerLow) / 30) * 100}%` }}
                  />
                  <span
                    className="ais-fleet-box-iqr"
                    style={{ left: `${(b.q1 / 30) * 100}%`, width: `${((b.q3 - b.q1) / 30) * 100}%` }}
                  />
                </div>
              </div>
            ))}
          </div>
        </MotionCard>
        <aside className="ais-fleet-aside">
          <p className="ais-fleet-aside-title">Kinematic metrics</p>
          <AsideRow label="Mean fleet SOG" value={`${k.meanSog} kn`} />
          <AsideRow label="Maximum recorded SOG" value={`${k.maxSog} kn (${k.outlier.name})`} tone="alert" />
          <AsideRow label="Underway fleet" value={`${view.underway} (${view.underwayPct}%)`} tone="cyan" />
          <AsideRow label="Moored fleet" value={`${view.moored} (${view.mooredPct}%)`} />
          {view.speedBands.map((b) => (
            <AsideRow key={b.label} label={b.label} value={`${b.pct}%`} />
          ))}
          <div className="ais-fleet-alert">
            Operational alert: {k.outlier.name} (MMSI {k.outlier.mmsi}) at {k.outlier.sog} kn — {k.outlier.type}
          </div>
        </aside>
      </div>
    </section>
  );
}

function MotionCard({ title, children }: { title: string; children: ReactNode }) {
  return (
    <div className="ais-fleet-card">
      <h4 className="ais-fleet-card-title">{title}</h4>
      {children}
    </div>
  );
}

function AsideRow({ label, value, tone }: { label: string; value: string; tone?: "cyan" | "alert" }) {
  return (
    <div className={`ais-fleet-aside-row ais-fleet-aside-row--${tone ?? "neutral"}`}>
      <span>{label}</span>
      <span className="mono">{value}</span>
    </div>
  );
}