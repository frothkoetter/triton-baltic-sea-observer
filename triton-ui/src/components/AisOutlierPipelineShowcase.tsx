import { useMemo, useState, type MouseEvent } from "react";
import {
  PIPELINE_MAP_SVG,
  type AisOutlierShowcaseView,
  pipelineMapFromLatLon,
  pipelineVesselTooltipLines,
  type PipelineVessel,
} from "../lib/ais-outlier-showcase";
import { BalticBasinMapLayer } from "./BalticBasinMapLayer";

type Props = {
  view: AisOutlierShowcaseView;
};

type TipState = {
  x: number;
  y: number;
  title: string;
  lines: string[];
};

function polylinePath(points: { x: number; y: number }[]): string {
  return points.map((p, i) => `${i === 0 ? "M" : "L"} ${p.x} ${p.y}`).join(" ");
}

function trackColor(severity: number): string {
  if (severity >= 70) return "#ef5350";
  if (severity >= 55) return "#ff9800";
  return "#ffb74d";
}

export function AisOutlierPipelineShowcase({ view }: Props) {
  const { pipeline } = view;
  const { w, h, pad } = PIPELINE_MAP_SVG;
  const [tip, setTip] = useState<TipState | null>(null);
  const [hoverMmsi, setHoverMmsi] = useState<string | null>(null);

  const vesselByMmsi = useMemo(() => {
    const m = new Map<string, PipelineVessel>();
    for (const v of pipeline.vessels) m.set(v.mmsi, v);
    return m;
  }, [pipeline.vessels]);

  const showTip = (evt: MouseEvent, title: string, lines: string[], mmsi?: string) => {
    const root = (evt.currentTarget as Element).closest(".ais-outlier-pipe-showcase");
    if (!root) return;
    const box = root.getBoundingClientRect();
    setHoverMmsi(mmsi ?? null);
    setTip({
      x: evt.clientX - box.left + 12,
      y: evt.clientY - box.top + 12,
      title,
      lines,
    });
  };

  const hideTip = () => {
    setTip(null);
    setHoverMmsi(null);
  };

  return (
    <div className="ais-outlier-pipe-showcase">
      <p className="ais-outlier-panel-sub mono ais-outlier-pipe-lead">
        Multiple corridor crossings &amp; slow-speed anomalies · n={pipeline.totalEvents} events · Trino
        pipeline detection · Cloudera Triton
      </p>
      <div className="ais-outlier-pipe-main">
        <div className="ais-outlier-pipe-map-wrap">
          <svg
            viewBox={`0 0 ${w} ${h}`}
            className="ais-outlier-svg ais-outlier-pipe-map"
            role="img"
            aria-label="Pipeline and power cable corridor crossings with vessel tracks"
            onMouseLeave={hideTip}
          >
            <defs>
              <pattern
                id="ais-pipe-hatch"
                width="6"
                height="6"
                patternUnits="userSpaceOnUse"
                patternTransform="rotate(45)"
              >
                <line x1="0" y1="0" x2="0" y2="6" stroke="#e53935" strokeWidth="1.2" strokeOpacity={0.9} />
              </pattern>
              <marker
                id="ais-pipe-arrow"
                markerWidth="8"
                markerHeight="8"
                refX="6"
                refY="4"
                orient="auto"
                markerUnits="strokeWidth"
              >
                <path d="M0,0 L8,4 L0,8 z" fill="#ff7043" />
              </marker>
            </defs>
            <rect width={w} height={h} className="sanctions-map-bg" />
            <BalticBasinMapLayer
              width={w}
              height={h}
              pad={pad}
              idPrefix="ais-pipe"
              project={pipelineMapFromLatLon}
              latLines={[54, 56, 58]}
              lonLines={[12, 16, 20]}
            />
            {pipeline.corridors.map((corridor) => {
              const pts = corridor.points.map(([lat, lon]) => pipelineMapFromLatLon(lat, lon));
              const path = polylinePath(pts);
              const mid = pts[Math.floor(pts.length / 2)] ?? pts[0];
              return (
                <g key={corridor.id}>
                  <path
                    d={path}
                    className={
                      corridor.style === "power"
                        ? "ais-outlier-pipe-corridor ais-outlier-pipe-corridor--power"
                        : "ais-outlier-pipe-corridor"
                    }
                    fill="none"
                  />
                  {mid ? (
                    <text
                      x={mid.x}
                      y={mid.y - 8}
                      className="ais-outlier-pipe-corridor-label"
                      textAnchor="middle"
                    >
                      {corridor.label}
                    </text>
                  ) : null}
                </g>
              );
            })}
            {pipeline.tracks.map((track) => {
              const dim = hoverMmsi != null && hoverMmsi !== track.mmsi;
              const path = polylinePath(track.points);
              return (
                <path
                  key={`track-${track.mmsi}`}
                  d={path}
                  className="ais-outlier-pipe-track"
                  stroke={trackColor(track.maxSeverity)}
                  strokeOpacity={dim ? 0.25 : 0.9}
                  markerEnd="url(#ais-pipe-arrow)"
                />
              );
            })}
            {pipeline.vessels.map((v) => {
              const active = hoverMmsi == null || hoverMmsi === v.mmsi;
              const badge = Math.max(1, v.crossings);
              return (
                <g
                  key={v.mmsi}
                  transform={`translate(${v.schematicX}, ${v.schematicY})`}
                  className="ais-outlier-crossing-hit"
                  opacity={active ? 1 : 0.35}
                  tabIndex={0}
                  role="button"
                  onMouseEnter={(e) => showTip(e, v.shipName, pipelineVesselTooltipLines(v).slice(1), v.mmsi)}
                  onMouseMove={(e) => showTip(e, v.shipName, pipelineVesselTooltipLines(v).slice(1), v.mmsi)}
                  onFocus={(e) =>
                    showTip(
                      e as unknown as MouseEvent,
                      v.shipName,
                      pipelineVesselTooltipLines(v).slice(1),
                      v.mmsi
                    )
                  }
                  onBlur={hideTip}
                >
                  <rect
                    x={-22}
                    y={-16}
                    width={44}
                    height={32}
                    rx={4}
                    className="ais-outlier-pipe-hotzone"
                    fill="url(#ais-pipe-hatch)"
                  />
                  <rect x={-14} y={-10} width={28} height={18} rx={3} className="ais-outlier-crossing-badge" />
                  <text x={0} y={2} textAnchor="middle" className="ais-outlier-pipe-badge-label">
                    ×{badge}
                  </text>
                </g>
              );
            })}
            {pipeline.tracks.map((track) => {
              const end = track.points[track.points.length - 1];
              const v = vesselByMmsi.get(track.mmsi);
              if (!end || !v) return null;
              const dim = hoverMmsi != null && hoverMmsi !== track.mmsi;
              return (
                <circle
                  key={`head-${track.mmsi}`}
                  cx={end.x}
                  cy={end.y}
                  r={5}
                  className="ais-outlier-pipe-track-head"
                  fill={trackColor(track.maxSeverity)}
                  opacity={dim ? 0.3 : 1}
                />
              );
            })}
          </svg>
          {tip ? (
            <div
              className="ais-outlier-pipe-tooltip ais-outlier-pipe-floating-tip"
              style={{ left: tip.x, top: tip.y }}
              role="tooltip"
            >
              <p className="ais-outlier-pipe-tooltip-vessel">{tip.title}</p>
              <ul className="ais-outlier-pipe-tooltip-lines mono">
                {tip.lines.map((line) => (
                  <li key={line}>{line}</li>
                ))}
              </ul>
            </div>
          ) : null}
        </div>
        <aside className="ais-outlier-pipe-telemetry" aria-label="Infrastructure crossing telemetry">
          <div className="ais-outlier-pipe-metric ais-outlier-pipe-metric--total">
            <span className="ais-outlier-pipe-metric-label">Total events</span>
            <strong className="ais-outlier-pipe-metric-value">{pipeline.totalEvents}</strong>
            <span className="mono ais-outlier-pipe-metric-sub">{pipeline.sharePct}% of all outliers</span>
          </div>
          <div className="ais-outlier-pipe-metric ais-outlier-pipe-metric--alert">
            <span className="ais-outlier-pipe-metric-label">Critical alerts (≥ 70)</span>
            <strong className="ais-outlier-pipe-metric-value">{pipeline.highSeverity}</strong>
            <span className="mono ais-outlier-pipe-metric-sub">high severity crossings</span>
          </div>
          <div className="ais-outlier-pipe-metric">
            <span className="ais-outlier-pipe-metric-label">Most crossed asset</span>
            <strong className="ais-outlier-pipe-metric-value ais-outlier-pipe-metric-value--sm">
              {pipeline.mostCrossedAsset.label}
            </strong>
            <span className="mono ais-outlier-pipe-metric-sub">({pipeline.mostCrossedAsset.events} events)</span>
          </div>
          <ul className="ais-outlier-pipe-asset-list mono">
            {pipeline.byAsset.map((a) => (
              <li key={a.id}>
                <span>{a.label}</span>
                <span>{a.events}</span>
              </li>
            ))}
          </ul>
          <div className="ais-outlier-pipe-top">
            <span className="ais-outlier-pipe-metric-label">Top crossed vessels</span>
            <ul className="ais-outlier-rank">
              {pipeline.vessels.map((v) => (
                <li key={v.mmsi} title={pipelineVesselTooltipLines(v).join(" · ")}>
                  <strong>{v.shipName}</strong>
                  <span className="mono">
                    {v.events} ev · {v.crossings} crossings
                    {v.minSog <= 12 ? ` · min ${v.minSog.toFixed(1)} kn` : ""}
                  </span>
                </li>
              ))}
            </ul>
          </div>
        </aside>
      </div>
    </div>
  );
}