import { useMemo } from "react";
import type { RedFleetUnit } from "../lib/red-fleet-showcase";
import {
  buildKinematicOutlierView,
  buildSogBoxplotView,
  distancePlotX,
  type KinematicOutlierPoint,
  type KinematicOutlierView,
  type SogBoxCategoryRow,
  type SogBoxUnit,
  type SogBoxplotView,
} from "../lib/red-fleet-kinematic-outliers";
import { titleCategory } from "../lib/red-fleet-showcase";
import { RedFleetOutlierPlot, useOutlierTip } from "./RedFleetOutlierTooltip";

const DIST_TICKS = [
  { km: 0, label: "0" },
  { km: 10, label: "10" },
  { km: 20, label: "20" },
  { km: 50, label: "50" },
  { km: 100, label: "100" },
  { km: 200, label: "200" },
  { km: 500, label: "500" },
  { km: 1000, label: "1000" },
  { km: 1200, label: "1200" },
];

const SOG_MAX = 35;

function sogToX(sog: number, innerW: number): number {
  return (Math.min(SOG_MAX, Math.max(0, sog)) / SOG_MAX) * innerW;
}

function plotYToSvg(yPct: number, innerH: number): number {
  return innerH - (yPct / 100) * innerH;
}

function plotXToSvg(xPct: number, innerW: number): number {
  return (xPct / 100) * innerW;
}

function kinematicTipLines(p: KinematicOutlierPoint, zThreshold: number): string[] {
  const lines = [
    p.name,
    `MMSI ${p.mmsi} · ${titleCategory(p.category)}`,
    `${p.distKm.toFixed(1)} km from home · ${p.maxSog.toFixed(1)} kn (24h max SOG)`,
    `z distance ${p.zDist.toFixed(2)} · z SOG ${p.zSog.toFixed(2)}`,
    `Combined anomaly score ${p.anomalyScore.toFixed(1)}`,
  ];
  if (p.reasons.length) lines.push(p.reasons.join(" · "));
  lines.push(p.isOutlier ? `Flagged outlier (>${zThreshold}σ)` : "Within normal cluster");
  return lines;
}

function boxCategoryTipLines(row: SogBoxCategoryRow): string[] {
  const iqr = row.q3 - row.q1;
  const upper = row.q3 + 1.5 * iqr;
  const lower = Math.max(0, row.q1 - 1.5 * iqr);
  const outN = row.units.filter((u) => u.isOutlier).length;
  return [
    row.label,
    `n = ${row.n} units in category`,
    `Range ${row.min.toFixed(1)}–${row.max.toFixed(1)} kn`,
    `Q1 ${row.q1.toFixed(1)} · Median ${row.median.toFixed(1)} · Q3 ${row.q3.toFixed(1)} kn`,
    `IQR ${iqr.toFixed(1)} · 1.5× fences ${lower.toFixed(1)}–${upper.toFixed(1)} kn`,
    `${outN} speed outlier${outN === 1 ? "" : "s"} above upper fence`,
  ];
}

function boxUnitTipLines(u: SogBoxUnit, row: SogBoxCategoryRow): string[] {
  const iqr = row.q3 - row.q1;
  const upper = row.q3 + 1.5 * iqr;
  const lines = [
    u.name,
    `MMSI ${u.mmsi} · ${row.label}`,
    `24h max SOG ${u.sog.toFixed(1)} kn`,
    `Category median ${row.median.toFixed(1)} kn · upper fence ${upper.toFixed(1)} kn`,
  ];
  if (u.isOutlier) {
    lines.push(`IQR outlier (+${(u.sog - upper).toFixed(1)} kn above fence)`);
  } else {
    lines.push("Within category IQR fence");
  }
  return lines;
}

type Props = {
  units: RedFleetUnit[];
};

export function RedFleetKinematicOutliers({ units }: Props) {
  const kinematic = useMemo(() => buildKinematicOutlierView(units), [units]);
  const boxplot = useMemo(() => buildSogBoxplotView(units), [units]);

  if (!kinematic || !boxplot) return null;

  return (
    <>
      <section className="panel red-fleet-showcase-panel red-fleet-showcase-wide red-fleet-outlier-panel">
        <header className="red-fleet-outlier-header">
          <div>
            <h3 className="red-fleet-panel-title">Red Fleet outlier detection — kinematic &amp; distance anomalies</h3>
            <p className="red-fleet-panel-sub mono">
              Combined z-score on distance &amp; 24h max SOG · {kinematic.zThreshold}σ threshold · n=
              {kinematic.totalUnits} units
            </p>
          </div>
        </header>
        <KinematicScatter view={kinematic} />
      </section>

      <section className="panel red-fleet-showcase-panel red-fleet-showcase-wide red-fleet-outlier-panel">
        <header className="red-fleet-outlier-header">
          <div>
            <h3 className="red-fleet-panel-title">Kinematic speed anomalies — boxplot &amp; IQR outlier breakdown</h3>
            <p className="red-fleet-panel-sub mono">
              Statistical distribution of 24h max SOG (kn) by vessel category · 1.5×IQR outlier identification
            </p>
          </div>
        </header>
        <SogBoxplotPanel view={boxplot} />
      </section>
    </>
  );
}

function KinematicScatter({ view }: { view: KinematicOutlierView }) {
  const w = 560;
  const h = 300;
  const pad = { l: 44, r: 12, t: 24, b: 36 };
  const innerW = w - pad.l - pad.r;
  const innerH = h - pad.t - pad.b;

  const normals = view.points.filter((p) => !p.isOutlier);
  const outliers = view.points.filter((p) => p.isOutlier);
  const byMmsi = useMemo(() => new Map(view.points.map((p) => [p.mmsi, p])), [view.points]);

  return (
    <RedFleetOutlierPlot>
      <div className="red-fleet-outlier-layout">
        <KinematicScatterSvg
          view={view}
          w={w}
          h={h}
          pad={pad}
          innerW={innerW}
          innerH={innerH}
          normals={normals}
          outliers={outliers}
        />
        <KinematicAside view={view} byMmsi={byMmsi} />
      </div>
    </RedFleetOutlierPlot>
  );
}

function KinematicScatterSvg({
  view,
  w,
  h,
  pad,
  innerW,
  innerH,
  normals,
  outliers,
}: {
  view: KinematicOutlierView;
  w: number;
  h: number;
  pad: { l: number; r: number; t: number; b: number };
  innerW: number;
  innerH: number;
  normals: KinematicOutlierPoint[];
  outliers: KinematicOutlierPoint[];
}) {
  const { showTip } = useOutlierTip();

  const bindPoint = (p: KinematicOutlierPoint) => ({
    className: "red-fleet-outlier-hit",
    onMouseEnter: (e: React.MouseEvent) => showTip(e, kinematicTipLines(p, view.zThreshold)),
    onMouseMove: (e: React.MouseEvent) => showTip(e, kinematicTipLines(p, view.zThreshold)),
  });

  return (
    <div>
      <svg viewBox={`0 0 ${w} ${h}`} className="red-fleet-outlier-svg" role="img" aria-label="Kinematic outlier scatter">
        <rect x={pad.l} y={pad.t} width={innerW} height={innerH} className="red-fleet-outlier-plot-bg" />
        {DIST_TICKS.map(({ km, label }) => {
          const x = pad.l + plotXToSvg(distancePlotX(km), innerW);
          return (
            <g key={km}>
              <line x1={x} x2={x} y1={pad.t} y2={pad.t + innerH} className="red-fleet-outlier-grid" />
              <text x={x} y={h - 8} textAnchor="middle" className="red-fleet-outlier-tick">
                {label}
              </text>
            </g>
          );
        })}
        {[0, 10, 20, 30].map((kn) => {
          const y = pad.t + plotYToSvg((kn / SOG_MAX) * 100, innerH);
          return (
            <g key={kn}>
              <line x1={pad.l} x2={pad.l + innerW} y1={y} y2={y} className="red-fleet-outlier-grid" />
              <text x={pad.l - 6} y={y + 3} textAnchor="end" className="red-fleet-outlier-tick">
                {kn}
              </text>
            </g>
          );
        })}
        <text x={pad.l + innerW / 2} y={h - 22} textAnchor="middle" className="red-fleet-outlier-axis-label">
          Distance to home base (km, log-scaled)
        </text>
        <text
          x={14}
          y={pad.t + innerH / 2}
          textAnchor="middle"
          transform={`rotate(-90 14 ${pad.t + innerH / 2})`}
          className="red-fleet-outlier-axis-label"
        >
          24h max SOG (kn)
        </text>

        {view.ellipse ? (
          <ellipse
            cx={pad.l + plotXToSvg(view.ellipse.cx, innerW)}
            cy={pad.t + plotYToSvg(view.ellipse.cy, innerH)}
            rx={view.ellipse.rx * (innerW / 100)}
            ry={view.ellipse.ry * (innerH / 100)}
            className="red-fleet-outlier-ellipse red-fleet-outlier-hit"
            onMouseEnter={(e) =>
              showTip(e, [
                "Normal fleet cluster envelope",
                "~2σ ellipse on log distance & SOG",
                `${view.normalCount} units (${view.normalPct}%) inside baseline`,
              ])
            }
            onMouseMove={(e) =>
              showTip(e, [
                "Normal fleet cluster envelope",
                "~2σ ellipse on log distance & SOG",
                `${view.normalCount} units (${view.normalPct}%) inside baseline`,
              ])
            }
          />
        ) : null}

        {normals.map((p) => {
          const cx = pad.l + plotXToSvg(p.plotX, innerW);
          const cy = pad.t + plotYToSvg(p.plotY, innerH);
          const bind = bindPoint(p);
          return (
            <g key={p.mmsi}>
              <circle cx={cx} cy={cy} r={9} fill="transparent" {...bind} />
              <circle cx={cx} cy={cy} r={4} fill={p.color} fillOpacity={0.75} pointerEvents="none" />
            </g>
          );
        })}
        {outliers.map((p) => (
          <OutlierDot key={p.mmsi} p={p} pad={pad} innerW={innerW} innerH={innerH} zThreshold={view.zThreshold} />
        ))}
      </svg>
      <p className="red-fleet-outlier-legend mono">
        Normal cluster: {view.normalCount} units ({view.normalPct}%) · Outliers: {view.outlierCount} (
        {view.outlierPct}%) · Hover points for detail
      </p>
    </div>
  );
}

function KinematicAside({
  view,
  byMmsi,
}: {
  view: KinematicOutlierView;
  byMmsi: Map<string, KinematicOutlierPoint>;
}) {
  const { showTip, hideTip } = useOutlierTip();

  return (
    <aside className="red-fleet-outlier-aside">
      <p className="red-fleet-aside-title">Anomaly detection metrics</p>
      <div className="red-fleet-outlier-metrics">
        <div className="red-fleet-outlier-metric red-fleet-outlier-metric--alert">
          <span>Outliers detected</span>
          <strong>
            {view.outlierCount} / {view.totalUnits}
          </strong>
          <span className="mono">{view.outlierPct}%</span>
        </div>
        <div className="red-fleet-outlier-metric red-fleet-outlier-metric--ok">
          <span>Normal baseline</span>
          <strong>
            {view.normalCount} / {view.totalUnits}
          </strong>
          <span className="mono">{view.normalPct}%</span>
        </div>
      </div>
      <ul className="red-fleet-summary-list mono red-fleet-outlier-drivers">
        <li>
          <span>Velocity spike driver</span>
          <span>{view.speedOutlierPct}%</span>
        </li>
        <li>
          <span>Deep distance driver</span>
          <span>{view.deepDistancePct}%</span>
        </li>
      </ul>
      <p className="red-fleet-aside-title">Top {view.topOutliers.length} anomaly ranking</p>
      <ol className="red-fleet-outlier-rank">
        {view.topOutliers.map((row) => {
          const point = byMmsi.get(row.mmsi);
          const tip = point ? kinematicTipLines(point, view.zThreshold) : [row.name, row.reason];
          return (
            <li
              key={row.mmsi}
              className="red-fleet-outlier-rank-item"
              onMouseEnter={(e) => showTip(e, tip)}
              onMouseMove={(e) => showTip(e, tip)}
              onMouseLeave={hideTip}
            >
              <div className="red-fleet-outlier-rank-head">
                <span className="red-fleet-outlier-rank-num">{row.rank}</span>
                <span className="red-fleet-outlier-rank-name">
                  {row.name}
                  <span className="red-fleet-outlier-rank-cat"> ({titleCategory(row.category)})</span>
                </span>
                <span className="mono red-fleet-outlier-rank-score">{row.score.toFixed(1)}</span>
              </div>
              <div className="red-fleet-outlier-rank-track" aria-hidden>
                <span style={{ width: `${Math.min(100, row.score)}%` }} />
              </div>
              <p className="red-fleet-outlier-rank-reason mono">{row.reason}</p>
            </li>
          );
        })}
      </ol>
    </aside>
  );
}

function OutlierDot({
  p,
  pad,
  innerW,
  innerH,
  zThreshold,
}: {
  p: KinematicOutlierPoint;
  pad: { l: number; t: number };
  innerW: number;
  innerH: number;
  zThreshold: number;
}) {
  const { showTip } = useOutlierTip();
  const cx = pad.l + plotXToSvg(p.plotX, innerW);
  const cy = pad.t + plotYToSvg(p.plotY, innerH);
  const lines = kinematicTipLines(p, zThreshold);
  const bind = {
    className: "red-fleet-outlier-hit",
    onMouseEnter: (e: React.MouseEvent) => showTip(e, lines),
    onMouseMove: (e: React.MouseEvent) => showTip(e, lines),
  };

  return (
    <g className="red-fleet-outlier-target">
      <circle cx={cx} cy={cy} r={11} fill="transparent" {...bind} />
      <circle cx={cx} cy={cy} r={7} fill="none" stroke="#ff5252" strokeWidth={1.5} pointerEvents="none" />
      <line x1={cx - 10} x2={cx + 10} y1={cy} y2={cy} stroke="#ff5252" strokeWidth={1} pointerEvents="none" />
      <line x1={cx} x2={cx} y1={cy - 10} y2={cy + 10} stroke="#ff5252" strokeWidth={1} pointerEvents="none" />
      <circle cx={cx} cy={cy} r={4} fill={p.color} pointerEvents="none" />
    </g>
  );
}

function SogBoxplotPanel({ view }: { view: SogBoxplotView }) {
  const w = 640;
  const rowH = 42;
  const pad = { l: 108, r: 16, t: 20, b: 28 };
  const innerW = w - pad.l - pad.r;
  const h = pad.t + pad.b + view.rows.length * rowH;

  return (
    <RedFleetOutlierPlot>
      <div className="red-fleet-outlier-layout">
        <SogBoxplotSvg view={view} w={w} h={h} pad={pad} innerW={innerW} rowH={rowH} />
        <aside className="red-fleet-outlier-aside">
          <p className="red-fleet-aside-title">Fleet-wide SOG distribution</p>
          <ul className="red-fleet-summary-list mono">
            <li>
              <span>Minimum</span>
              <span>
                {view.fleetSog.min.toFixed(1)} kn · {view.fleetSog.minName}
              </span>
            </li>
            <li>
              <span>Median (50%)</span>
              <span>{view.fleetSog.median.toFixed(1)} kn</span>
            </li>
            <li>
              <span>Mean SOG</span>
              <span>{view.fleetSog.mean.toFixed(1)} kn</span>
            </li>
            <li>
              <span>Maximum</span>
              <span>
                {view.fleetSog.max.toFixed(1)} kn · {view.fleetSog.maxName}
              </span>
            </li>
            <li>
              <span>Upper outlier threshold</span>
              <span>&gt;{view.fleetSog.upperOutlierKn} kn</span>
            </li>
          </ul>
          <p className="red-fleet-aside-title">Outlier detector metrics</p>
          <div className="red-fleet-outlier-metrics">
            <div className="red-fleet-outlier-metric red-fleet-outlier-metric--alert">
              <span>Speed outliers</span>
              <strong>{view.speedOutlierCount}</strong>
              <span className="mono">{view.speedOutlierPct}%</span>
            </div>
          </div>
          <p className="red-fleet-outlier-note mono">p &lt; 0.05 · IQR fences per category · hover box or dot</p>
        </aside>
      </div>
    </RedFleetOutlierPlot>
  );
}

function SogBoxplotSvg({
  view,
  w,
  h,
  pad,
  innerW,
  rowH,
}: {
  view: SogBoxplotView;
  w: number;
  h: number;
  pad: { l: number; r: number; t: number; b: number };
  innerW: number;
  rowH: number;
}) {
  const { showTip } = useOutlierTip();

  return (
    <div className="red-fleet-boxplot-plot">
      <svg viewBox={`0 0 ${w} ${h}`} className="red-fleet-outlier-svg" role="img" aria-label="SOG boxplot by category">
        <text x={pad.l + innerW / 2} y={14} textAnchor="middle" className="red-fleet-outlier-axis-label">
          24h max SOG (kn)
        </text>
        {[0, 10, 20, 30].map((kn) => {
          const x = pad.l + sogToX(kn, innerW);
          return (
            <g key={kn}>
              <line x1={x} x2={x} y1={pad.t} y2={h - pad.b} className="red-fleet-outlier-grid" />
              <text x={x} y={h - 8} textAnchor="middle" className="red-fleet-outlier-tick">
                {kn}
              </text>
            </g>
          );
        })}
        {view.rows.map((row, i) => {
          const y = pad.t + i * rowH + rowH / 2;
          const xMin = pad.l + sogToX(row.min, innerW);
          const xQ1 = pad.l + sogToX(row.q1, innerW);
          const xMed = pad.l + sogToX(row.median, innerW);
          const xQ3 = pad.l + sogToX(row.q3, innerW);
          const xMax = pad.l + sogToX(row.max, innerW);
          const catTip = boxCategoryTipLines(row);
          return (
            <g key={row.category}>
              <text x={pad.l - 8} y={y + 4} textAnchor="end" className="red-fleet-boxplot-cat">
                {row.label} (n={row.n})
              </text>
              <rect
                x={pad.l}
                y={y - 18}
                width={innerW}
                height={36}
                fill="transparent"
                className="red-fleet-outlier-hit"
                onMouseEnter={(e) => showTip(e, catTip)}
                onMouseMove={(e) => showTip(e, catTip)}
              />
              <line x1={xMin} x2={xMax} y1={y} y2={y} stroke={row.color} strokeOpacity={0.5} strokeWidth={1} pointerEvents="none" />
              <rect
                x={Math.min(xQ1, xQ3)}
                y={y - 10}
                width={Math.max(2, Math.abs(xQ3 - xQ1))}
                height={20}
                className="red-fleet-boxplot-box"
                fill={row.color}
                fillOpacity={0.25}
                stroke={row.color}
                strokeWidth={1}
                pointerEvents="none"
              />
              <line x1={xMed} x2={xMed} y1={y - 12} y2={y + 12} stroke="#e6edf3" strokeWidth={2} pointerEvents="none" />
              {row.units.map((u) => {
                const ux = pad.l + sogToX(u.sog, innerW);
                const unitTip = boxUnitTipLines(u, row);
                return (
                  <g key={u.mmsi}>
                    <circle
                      cx={ux}
                      cy={y}
                      r={u.isOutlier ? 12 : 8}
                      fill="transparent"
                      className="red-fleet-outlier-hit"
                      onMouseEnter={(e) => showTip(e, unitTip)}
                      onMouseMove={(e) => showTip(e, unitTip)}
                    />
                    {u.isOutlier ? (
                      <>
                        <circle cx={ux} cy={y} r={9} fill="none" stroke="#ff5252" strokeWidth={1.2} pointerEvents="none" />
                        <line x1={ux - 12} x2={ux + 12} y1={y} y2={y} stroke="#ff5252" strokeWidth={1} pointerEvents="none" />
                        <line x1={ux} x2={ux} y1={y - 12} y2={y + 12} stroke="#ff5252" strokeWidth={1} pointerEvents="none" />
                      </>
                    ) : (
                      <circle cx={ux} cy={y} r={3.5} fill={row.color} fillOpacity={0.9} pointerEvents="none" />
                    )}
                  </g>
                );
              })}
            </g>
          );
        })}
      </svg>
      <p className="red-fleet-outlier-legend mono">Statistical outliers marked with red target reticles · hover for IQR detail</p>
    </div>
  );
}