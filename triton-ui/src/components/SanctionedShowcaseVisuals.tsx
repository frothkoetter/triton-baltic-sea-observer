import { type ReactNode, useMemo } from "react";
import {
  buildSanctionedShowcase,
  lookupBalticPort,
  sanctionsMapFlowArc,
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
        <RouteFlowMap view={view} />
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

function RouteFlowMap({ view }: { view: SanctionedShowcaseView }) {
  const flows = view.routes.slice(0, 10);
  const mappable = flows
    .map((f) => {
      const a = lookupBalticPort(f.from);
      const b = lookupBalticPort(f.to);
      if (!a || !b) return null;
      return { ...f, a, b };
    })
    .filter(Boolean) as Array<{
    from: string;
    to: string;
    value: number;
    a: { lat: number; lon: number };
    b: { lat: number; lon: number };
  }>;
  const max = Math.max(1, ...flows.map((f) => f.value));
  const totalObserved = flows.reduce((s, f) => s + f.value, 0) || 1;

  const portLoad = new Map<string, number>();
  for (const f of mappable) {
    portLoad.set(f.from, (portLoad.get(f.from) ?? 0) + f.value);
    portLoad.set(f.to, (portLoad.get(f.to) ?? 0) + f.value);
  }

  return (
    <div className="sanctions-route-layout sanctions-route-layout--map">
      <svg viewBox={`0 0 ${MAP_W} ${MAP_H}`} className="sanctions-svg sanctions-route-map" role="img" aria-label="Baltic port-to-port transit corridors">
        <rect width={MAP_W} height={MAP_H} className="sanctions-map-bg" />
        <BalticBasinMapLayer />
        <text x={MAP_W / 2} y={18} textAnchor="middle" className="sanctions-map-title">
          Observable transit corridors (AIS destination pairs)
        </text>
        <defs>
          <marker id="sanctions-flow-arrow" viewBox="0 0 6 6" refX={5} refY={3} markerWidth={5} markerHeight={5} orient="auto">
            <path d="M 0 0 L 6 3 L 0 6 Z" className="sanctions-flow-arrowhead" />
          </marker>
        </defs>
        {mappable.map((f, i) => {
          const p0 = sanctionsMapSvgPoint(f.a.lat, f.a.lon);
          const p1 = sanctionsMapSvgPoint(f.b.lat, f.b.lon);
          const d = sanctionsMapFlowArc(p0, p1, 0.18 + (i % 3) * 0.04);
          const w = 1.5 + (f.value / max) * 7;
          const mx = (p0.x + p1.x) / 2;
          const my = (p0.y + p1.y) / 2 - 6;
          return (
            <g key={`${f.from}-${f.to}`} className="sanctions-flow-arc">
              <path
                d={d}
                className="sanctions-flow-path sanctions-flow-path--geo"
                strokeWidth={w}
                markerEnd="url(#sanctions-flow-arrow)"
                opacity={0.35 + (f.value / max) * 0.55}
              />
              <text x={mx} y={my - 4} textAnchor="middle" className="sanctions-flow-n-badge mono">
                n={f.value}
              </text>
              <title>
                {f.from} → {f.to}: {f.value} paired destination reports ({Math.round((f.value / totalObserved) * 100)}% of top corridors)
              </title>
            </g>
          );
        })}
        {[...portLoad.entries()].map(([port, load]) => {
          const geo = lookupBalticPort(port);
          if (!geo) return null;
          const { x, y } = sanctionsMapSvgPoint(geo.lat, geo.lon);
          const r = 4 + (load / max) * 5;
          return (
            <g key={`node-${port}`}>
              <circle cx={x} cy={y} r={r + 2} className="sanctions-flow-node-halo" />
              <circle cx={x} cy={y} r={r} className="sanctions-flow-node" />
              <text x={x} y={y + r + 9} textAnchor="middle" className="sanctions-map-label">
                {port}
              </text>
            </g>
          );
        })}
      </svg>
      <aside className="sanctions-flow-aside">
        <p className="sanctions-aside-title">Corridor intensity</p>
        <p className="sanctions-flow-aside-hint mono">
          {mappable.length}/{flows.length} legs geocoded · {totalObserved.toLocaleString("en-GB")} paired reports (top {flows.length})
        </p>
        <ol className="sanctions-flow-rank">
          {flows.map((r, i) => {
            const geoOk = lookupBalticPort(r.from) && lookupBalticPort(r.to);
            const pct = Math.round((r.value / totalObserved) * 1000) / 10;
            return (
              <li key={r.from + r.to} className={geoOk ? "" : "sanctions-flow-rank--muted"}>
                <span className="sanctions-route-num">{i + 1}</span>
                <span className="sanctions-flow-rank-label">
                  {r.from} → {r.to}
                </span>
                <span className="mono sanctions-flow-rank-meta">
                  n={r.value} · {pct}%
                </span>
              </li>
            );
          })}
        </ol>
        {flows.length > mappable.length ? (
          <p className="sanctions-flow-aside-hint">Unmappable legs omitted from map (add port coords).</p>
        ) : null}
      </aside>
    </div>
  );
}

function ReportingGrid({ view }: { view: SanctionedShowcaseView }) {
  const activePct = view.activePct;
  const darkPct = view.darkPct;
  const chronic = view.gapBuckets.find((b) => b.label.includes("180"))?.count ?? 0;
  const dark30 = view.gapBuckets.find((b) => b.label.includes(">30 d") && !b.label.includes("180"))?.count ?? 0;

  return (
    <div className="sanctions-reporting-wrap">
      <div className="sanctions-reporting-summary">
        <div className="sanctions-reporting-stack" role="img" aria-label={`${activePct}% active AIS, ${darkPct}% dark`}>
          <span className="sanctions-reporting-stack-active" style={{ width: `${activePct}%` }} title={`Active ${activePct}%`} />
          <span className="sanctions-reporting-stack-dark" style={{ width: `${darkPct}%` }} title={`Dark ${darkPct}%`} />
        </div>
        <div className="sanctions-reporting-kpis mono">
          <span>
            <strong className="sanctions-reporting-kpi-active">{view.activeVessels.length}</strong> reporting
          </span>
          <span>
            <strong className="sanctions-reporting-kpi-dark">{view.darkCount}</strong> dark
          </span>
          <span>
            <strong>{chronic}</strong> chronic (&gt;180d)
          </span>
        </div>
      </div>
      <div className="sanctions-reporting-layout">
        <div className="sanctions-reporting-active">
          <p className="sanctions-aside-title">
            Active AIS ({activePct}% · {view.activeVessels.length} vessels)
          </p>
          <div className="sanctions-reporting-mini-map">
            <svg viewBox={`0 0 ${MAP_W} ${MAP_H}`} className="sanctions-svg sanctions-reporting-map" aria-hidden>
              <rect width={MAP_W} height={MAP_H} className="sanctions-map-bg" />
              <BalticBasinMapLayer />
              {view.activeVessels.map((v) => {
                const lat = v.lat ?? lookupBalticPort(v.destination)?.lat;
                const lon = v.lon ?? lookupBalticPort(v.destination)?.lon;
                if (lat == null || lon == null) return null;
                const { x, y } = sanctionsMapSvgPoint(lat, lon);
                return <circle key={v.mmsi} cx={x} cy={y} r={6} className="sanctions-active-dot" />;
              })}
            </svg>
          </div>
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
          <svg viewBox="0 0 140 140" className="sanctions-donut">
            <circle cx={70} cy={70} r={52} className="sanctions-donut-bg" />
            <circle
              cx={70}
              cy={70}
              r={52}
              className="sanctions-donut-active"
              strokeDasharray={`${(activePct / 100) * 327} 327`}
            />
            <text x={70} y={66} textAnchor="middle" className="sanctions-donut-label">
              {darkPct}%
            </text>
            <text x={70} y={82} textAnchor="middle" className="sanctions-donut-sub">
              ghost fleet
            </text>
            <text x={70} y={98} textAnchor="middle" className="sanctions-donut-foot mono">
              {dark30} silent &gt;30d
            </text>
          </svg>
        </div>
        <div className="sanctions-dark-grid">
          <p className="sanctions-aside-title">Dark / non-reporting ({view.darkCount})</p>
          <div className="sanctions-dark-tiles">
            {view.darkVessels.slice(0, 42).map((v) => (
              <div key={v.mmsi} className="sanctions-dark-tile">
                <span>{v.name}</span>
                <span className="sanctions-dark-badge">NO AIS</span>
              </div>
            ))}
          </div>
          {view.darkCount > 42 ? <p className="sanctions-dark-more mono">+{view.darkCount - 42} additional dark MMSI in registry</p> : null}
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