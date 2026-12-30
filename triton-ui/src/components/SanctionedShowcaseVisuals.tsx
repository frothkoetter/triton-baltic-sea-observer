import { type ReactNode, useMemo } from "react";
import {
  buildSanctionedShowcase,
  lookupBalticPort,
  sanctionsMapSvgPoint,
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

const MAP_W = 520;
const MAP_H = 300;
const MAP_PAD = { l: 28, t: 28, r: 16, b: 22 };

function BalticBasinMapLayer() {
  const innerW = MAP_W - MAP_PAD.l - MAP_PAD.r;
  const innerH = MAP_H - MAP_PAD.t - MAP_PAD.b;
  const x0 = MAP_PAD.l;
  const y0 = MAP_PAD.t;
  const x1 = x0 + innerW;
  const y1 = y0 + innerH;

  const latLines = [54, 56, 58, 60];
  const lonLines = [12, 16, 20, 24, 28];

  return (
    <g className="sanctions-map-layer" aria-hidden>
      <defs>
        <linearGradient id="sanctions-sea-fill" x1="0%" y1="0%" x2="100%" y2="100%">
          <stop offset="0%" stopColor="#0d2840" />
          <stop offset="55%" stopColor="#123a55" />
          <stop offset="100%" stopColor="#0a1f33" />
        </linearGradient>
        <radialGradient id="sanctions-heat-glow">
          <stop offset="0%" stopColor="#ff9800" stopOpacity={0.55} />
          <stop offset="100%" stopColor="#ff9800" stopOpacity={0} />
        </radialGradient>
      </defs>
      <rect x={x0} y={y0} width={innerW} height={innerH} className="sanctions-map-sea" fill="url(#sanctions-sea-fill)" />
      <path
        className="sanctions-map-land"
        d={`M ${x0} ${y1} L ${x0 + innerW * 0.42} ${y1} ${x0 + innerW * 0.38} ${y0 + innerH * 0.72} ${x0 + innerW * 0.22} ${y0 + innerH * 0.55} ${x0} ${y0 + innerH * 0.48} Z`}
      />
      <path
        className="sanctions-map-land"
        d={`M ${x0 + innerW * 0.55} ${y0} L ${x1} ${y0} ${x1} ${y0 + innerH * 0.45} ${x0 + innerW * 0.78} ${y0 + innerH * 0.38} ${x0 + innerW * 0.62} ${y0 + innerH * 0.12} Z`}
      />
      <path
        className="sanctions-map-land sanctions-map-land--dim"
        d={`M ${x0 + innerW * 0.48} ${y0 + innerH * 0.88} L ${x1} ${y1} ${x1} ${y0 + innerH * 0.62} ${x0 + innerW * 0.72} ${y0 + innerH * 0.55} Z`}
      />
      {latLines.map((lat) => {
        const y = sanctionsMapSvgPoint(lat, 18).y;
        return (
          <line key={`lat-${lat}`} x1={x0} x2={x1} y1={y} y2={y} className="sanctions-map-grid" />
        );
      })}
      {lonLines.map((lon) => {
        const x = sanctionsMapSvgPoint(56, lon).x;
        return (
          <line key={`lon-${lon}`} x1={x} x2={x} y1={y0} y2={y1} className="sanctions-map-grid" />
        );
      })}
      <text x={x0 + 4} y={y0 + 10} className="sanctions-map-graticule">
        60°N
      </text>
      <text x={x1 - 22} y={y1 - 4} className="sanctions-map-graticule">
        30°E
      </text>
    </g>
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
      <svg viewBox={`0 0 ${MAP_W} ${MAP_H}`} className="sanctions-svg sanctions-map" role="img" aria-label="Baltic sanctions map">
        <rect width={MAP_W} height={MAP_H} className="sanctions-map-bg" />
        <BalticBasinMapLayer />
        <text x={MAP_W / 2} y={18} textAnchor="middle" className="sanctions-map-title">
          Baltic basin — destination heat &amp; last known position
        </text>
        {view.ports.slice(0, 16).map((p) => {
          const geo = lookupBalticPort(p.port);
          if (!geo) return null;
          const { x: cx, y: cy } = sanctionsMapSvgPoint(geo.lat, geo.lon);
          const r = 6 + (p.volume / maxPort) * 18;
          return (
            <g key={p.port} className="sanctions-map-port">
              <circle cx={cx} cy={cy} r={r * 1.8} fill="url(#sanctions-heat-glow)" />
              <circle cx={cx} cy={cy} r={r} className={`sanctions-heat sanctions-heat--${p.risk}`} />
              <text x={cx} y={cy + r + 10} textAnchor="middle" className="sanctions-map-label">
                {p.port}
              </text>
              <title>
                {p.port} ({geo.country}) — {p.volume.toLocaleString("en-GB")} AIS destination reports
              </title>
            </g>
          );
        })}
        {view.activeVessels.map((v) => {
          const lat = v.lat ?? lookupBalticPort(v.destination)?.lat;
          const lon = v.lon ?? lookupBalticPort(v.destination)?.lon;
          if (lat == null || lon == null) return null;
          const { x: cx, y: cy } = sanctionsMapSvgPoint(lat, lon);
          const dest = lookupBalticPort(v.destination);
          const destPt = dest ? sanctionsMapSvgPoint(dest.lat, dest.lon) : null;
          return (
            <g key={v.mmsi} className="sanctions-map-vessel">
              {destPt ? (
                <line x1={cx} y1={cy} x2={destPt.x} y2={destPt.y} className="sanctions-track sanctions-track--dest" />
              ) : (
                <line x1={cx - 14} x2={cx + 14} y1={cy} y2={cy} className="sanctions-track" />
              )}
              <circle cx={cx} cy={cy} r={9} className="sanctions-active-halo" />
              <circle cx={cx} cy={cy} r={5.5} className="sanctions-active-dot" />
              <text x={cx + 10} y={cy - 6} className="sanctions-vessel-label">
                {v.name}
              </text>
              <title>
                {v.name} (MMSI {v.mmsi}) → {v.destination}
                {v.lat != null ? ` · ${v.lat.toFixed(2)}°N ${v.lon!.toFixed(2)}°E` : " · inferred from destination"}
              </title>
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