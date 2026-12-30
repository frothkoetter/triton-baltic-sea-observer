import { type ReactNode, useMemo } from "react";
import {
  balticPlot,
  buildSanctionedShowcase,
  type SanctionedShowcaseInput,
  type SanctionedShowcaseView,
} from "../lib/sanctioned-showcase";

type Props = SanctionedShowcaseInput & { source?: string; fallbackReason?: string };

export function SanctionedShowcaseVisuals({ kpi, registry, destinationHistory, topRoutes, byFlag, source, fallbackReason }: Props) {
  const view = useMemo(
    () => buildSanctionedShowcase({ kpi, registry, destinationHistory, topRoutes, byFlag }),
    [kpi, registry, destinationHistory, topRoutes, byFlag]
  );
  if (!view) {
    return (
      <section className="panel sanctions-showcase-empty">
        <p className="panel-subtitle">Keine Sanktionsdaten für die Showcase-Visualisierung.</p>
      </section>
    );
  }
  const maxPort = Math.max(1, ...view.ports.map((p) => p.volume));

  return (
    <div className="sanctions-showcase" aria-label="Sanctioned fleet analytics showcase">
      <header className="panel sanctions-showcase-hero">
        <div>
          <h2 className="sanctions-showcase-title">Geospatial intelligence — sanctioned fleet port calls &amp; tracks</h2>
          <p className="sanctions-showcase-sub mono">
            {view.totalListed} sanctioned MMSI · EU / OFAC registry ⋈ AIS
            {source ? ` · ${source}` : ""}
            {fallbackReason ? ` (fallback: ${fallbackReason})` : ""}
          </p>
        </div>
        <div className="sanctions-showcase-kpis">
          <HeroKpi label="Active AIS" value={`${view.activePct}%`} tone="cyan" />
          <HeroKpi label="Dark fleet" value={`${view.darkPct}%`} tone="alert" />
          <HeroKpi label="With AIS match" value={String(view.withAis)} />
        </div>
      </header>

      <section className="panel sanctions-showcase-panel sanctions-showcase-wide">
        <h3 className="sanctions-panel-title">Historical port calls &amp; active tracks</h3>
        <GeoMap view={view} maxPort={maxPort} />
      </section>

      <section className="panel sanctions-showcase-panel sanctions-showcase-wide">
        <h3 className="sanctions-panel-title">Port-to-port transit flow</h3>
        <RouteSankey view={view} />
      </section>

      <section className="panel sanctions-showcase-panel sanctions-showcase-wide">
        <h3 className="sanctions-panel-title">AIS reporting status — active vs. dark ghost fleet</h3>
        <ReportingGrid view={view} />
      </section>

      <div className="sanctions-showcase-duo">
        <section className="panel sanctions-showcase-panel">
          <h3 className="sanctions-panel-title">Flag state &amp; registry analysis</h3>
          <FlagPanel view={view} />
        </section>
        <section className="panel sanctions-showcase-panel">
          <h3 className="sanctions-panel-title">AIS timeline &amp; signal gap analysis</h3>
          <GapPanel view={view} />
        </section>
      </div>

      <section className="panel sanctions-showcase-panel sanctions-showcase-wide">
        <h3 className="sanctions-panel-title">Port exposure ranking &amp; regional risk</h3>
        <PortExposure view={view} maxPort={maxPort} />
      </section>

      <section className="panel sanctions-showcase-panel sanctions-showcase-wide">
        <h3 className="sanctions-panel-title">Vessel type &amp; operational capability segmentation</h3>
        <TypeSegments view={view} />
      </section>
    </div>
  );
}

function HeroKpi({ label, value, tone }: { label: string; value: string; tone?: "cyan" | "alert" }) {
  return (
    <div className={`sanctions-hero-kpi sanctions-hero-kpi--${tone ?? "neutral"}`}>
      <span className="sanctions-hero-kpi-val">{value}</span>
      <span className="sanctions-hero-kpi-label">{label}</span>
    </div>
  );
}

function GeoMap({ view, maxPort }: { view: SanctionedShowcaseView; maxPort: number }) {
  return (
    <div className="sanctions-geo-layout">
      <ol className="sanctions-port-rank">
        {view.ports.slice(0, 8).map((p) => (
          <li key={p.port}>
            <span>{p.port}</span>
            <div className="sanctions-port-bar-track">
              <span style={{ width: `${(p.volume / maxPort) * 100}%` }} />
            </div>
            <span className="mono">{p.volume.toLocaleString("en-GB")}</span>
          </li>
        ))}
      </ol>
      <svg viewBox="0 0 520 300" className="sanctions-svg sanctions-map" role="img">
        <rect width="520" height="300" className="sanctions-map-bg" />
        <text x={260} y={18} textAnchor="middle" className="sanctions-map-title">
          Baltic basin — destination heat &amp; last known position
        </text>
        {view.activeVessels.map((v) => {
          if (v.lat == null || v.lon == null) return null;
          const { plotX, plotY } = balticPlot(v.lat, v.lon);
          const cx = 24 + plotX * 4.72;
          const cy = 36 + plotY * 2.4;
          return (
            <g key={v.mmsi}>
              <line x1={cx - 20} y1={cy} x2={cx + 20} y2={cy} className="sanctions-track" />
              <circle cx={cx} cy={cy} r={7} className="sanctions-active-dot" />
              <title>
                {v.name} → {v.destination}
              </title>
            </g>
          );
        })}
        {view.ports.slice(0, 6).map((p, i) => {
          const cx = 80 + i * 70;
          const cy = 220 - (p.volume / maxPort) * 80;
          return (
            <g key={p.port}>
              <circle cx={cx} cy={cy} r={8 + (p.volume / maxPort) * 14} className="sanctions-heat" />
              <text x={cx} y={cy + 24} textAnchor="middle" className="sanctions-map-label">
                {p.port}
              </text>
            </g>
          );
        })}
      </svg>
    </div>
  );
}

function RouteSankey({ view }: { view: SanctionedShowcaseView }) {
  const flows = view.routes.slice(0, 8);
  const max = Math.max(1, ...flows.map((f) => f.value));
  return (
    <div className="sanctions-route-layout">
      <svg viewBox="0 0 640 220" className="sanctions-svg">
        {flows.map((f, i) => {
          const y = 24 + i * 22;
          const w = 40 + (f.value / max) * 320;
          return (
            <g key={`${f.from}-${f.to}`}>
              <text x={8} y={y + 4} className="sanctions-flow-label">
                {f.from}
              </text>
              <path d={`M 120 ${y} C 260 ${y - 10}, 380 ${y + 10}, ${120 + w} ${y}`} className="sanctions-flow-path" />
              <text x={480} y={y + 4} className="sanctions-flow-label">
                {f.to}
              </text>
              <text x={600} y={y + 4} className="sanctions-flow-n mono">
                n={f.value}
              </text>
            </g>
          );
        })}
      </svg>
      <ol className="sanctions-route-rank">
        {view.routes.slice(0, 10).map((r, i) => (
          <li key={r.from + r.to}>
            <span className="sanctions-route-num">{i + 1}</span>
            <span>
              {r.from} → {r.to}
            </span>
            <span className="mono">n={r.value}</span>
          </li>
        ))}
      </ol>
    </div>
  );
}

function ReportingGrid({ view }: { view: SanctionedShowcaseView }) {
  const activePct = view.activePct;
  return (
    <div className="sanctions-reporting-layout">
      <div className="sanctions-reporting-active">
        <p className="sanctions-aside-title">
          Active AIS ({activePct}% · {view.activeVessels.length} vessels)
        </p>
        {view.activeVessels.map((v) => (
          <div key={v.mmsi} className="sanctions-active-card">
            <strong>{v.name}</strong>
            <span className="mono">MMSI {v.mmsi}</span>
            <span>{v.vesselType}</span>
            <span>→ {v.destination}</span>
          </div>
        ))}
      </div>
      <div className="sanctions-donut-wrap">
        <svg viewBox="0 0 120 120" className="sanctions-donut">
          <circle cx={60} cy={60} r={48} className="sanctions-donut-bg" />
          <circle
            cx={60}
            cy={60}
            r={48}
            className="sanctions-donut-active"
            strokeDasharray={`${(activePct / 100) * 301} 301`}
          />
          <text x={60} y={58} textAnchor="middle" className="sanctions-donut-label">
            {view.darkPct}%
          </text>
          <text x={60} y={72} textAnchor="middle" className="sanctions-donut-sub">
            ghost
          </text>
        </svg>
      </div>
      <div className="sanctions-dark-grid">
        <p className="sanctions-aside-title">Dark / non-reporting ({view.darkCount})</p>
        <div className="sanctions-dark-tiles">
          {view.darkVessels.slice(0, 24).map((v) => (
            <div key={v.mmsi} className="sanctions-dark-tile">
              <span>{v.name}</span>
              <span className="sanctions-dark-badge">NO AIS</span>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}

function FlagPanel({ view }: { view: SanctionedShowcaseView }) {
  return (
    <div className="sanctions-flag-layout">
      {view.flags.map((f) => (
        <div key={f.flag} className="sanctions-flag-block">
          <h4>
            {f.flag} ({f.code}) — {f.count} vessels ({f.pct}%)
          </h4>
          <p className="mono">{f.authority}</p>
          <div className="sanctions-flag-bar">
            <span style={{ width: `${(f.activeAis / f.count) * 100}%` }} className="sanctions-flag-active" />
          </div>
          <p className="sanctions-flag-meta mono">
            {f.activeAis} reporting · {f.dark} dark
          </p>
        </div>
      ))}
      <div className="sanctions-matrix">
        <div className="sanctions-matrix-cell sanctions-matrix-cell--ru">RU × EU · {view.matrix.ruEu}</div>
        <div className="sanctions-matrix-cell sanctions-matrix-cell--lr">LR × OFAC · {view.matrix.lrOfac}</div>
      </div>
    </div>
  );
}

function GapPanel({ view }: { view: SanctionedShowcaseView }) {
  return (
    <div className="sanctions-gap-layout">
      <ul className="sanctions-gap-buckets">
        {view.gapBuckets.map((b) => (
          <li key={b.label} className={`sanctions-gap-bucket sanctions-gap-bucket--${b.tone}`}>
            <span>{b.label}</span>
            <strong>{b.count}</strong>
          </li>
        ))}
      </ul>
      <aside className="sanctions-gap-aside">
        <Aside title="Signal disconnection audit">
          <Row label="Total fleet" value={String(view.totalListed)} />
          <Row label="Non-reporting &gt;30d" value={`${view.darkPct}%`} alert />
          <Row label="Median disconnect" value="&gt;240 days" />
        </Aside>
      </aside>
    </div>
  );
}

function PortExposure({ view, maxPort }: { view: SanctionedShowcaseView; maxPort: number }) {
  return (
    <div className="sanctions-exposure-layout">
      <ol className="sanctions-exposure-bars">
        {view.ports.slice(0, 16).map((p) => (
          <li key={p.port} className={`sanctions-exposure-row sanctions-exposure-row--${p.risk}`}>
            <span>{p.port}</span>
            <div className="sanctions-exposure-track">
              <span style={{ width: `${(p.volume / maxPort) * 100}%` }} />
            </div>
            <span className="mono">{p.volume}</span>
          </li>
        ))}
      </ol>
      <ul className="sanctions-country-exposure">
        {view.countryExposure.map((c) => (
          <li key={c.country}>
            <strong>{c.country}</strong>
            <span className="mono">
              {c.signals.toLocaleString("en-GB")} signals ({c.pct}%)
            </span>
          </li>
        ))}
      </ul>
    </div>
  );
}

function TypeSegments({ view }: { view: SanctionedShowcaseView }) {
  return (
    <div className="sanctions-type-layout">
      {view.typeSegments.map((s) => (
        <div key={s.label} className="sanctions-type-row">
          <span className="sanctions-type-swatch" style={{ background: s.color }} />
          <div className="sanctions-type-body">
            <div className="sanctions-type-head">
              <strong>{s.label}</strong>
              <span className="mono">
                {s.count} ({s.pct}%)
              </span>
            </div>
            <div className="sanctions-type-track">
              <span style={{ width: `${s.pct}%`, background: s.color }} />
            </div>
            <p className="sanctions-type-examples mono">{s.examples.join(", ")}</p>
          </div>
        </div>
      ))}
    </div>
  );
}

function Aside({ title, children }: { title: string; children: ReactNode }) {
  return (
    <div>
      <p className="sanctions-aside-title">{title}</p>
      {children}
    </div>
  );
}

function Row({ label, value, alert }: { label: string; value: string; alert?: boolean }) {
  return (
    <div className={`sanctions-aside-row${alert ? " sanctions-aside-row--alert" : ""}`}>
      <span>{label}</span>
      <span className="mono">{value}</span>
    </div>
  );
}