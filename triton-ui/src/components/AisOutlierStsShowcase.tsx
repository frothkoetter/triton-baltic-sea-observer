import { useState, type MouseEvent } from "react";
import type { AisOutlierShowcaseView, StsClusterNode } from "../lib/ais-outlier-showcase";
import { stsDistanceTooltipLines, stsVesselTooltipLines } from "../lib/ais-outlier-showcase";

type Props = {
  view: AisOutlierShowcaseView;
};

type TipState = {
  x: number;
  y: number;
  title: string;
  lines: string[];
};

function nodeFill(n: StsClusterNode): string {
  if (n.isHub) return n.severity >= 70 ? "#e53935" : "#ffd54f";
  if (n.status.toLowerCase().includes("moor")) return "#ffb74d";
  return n.severity >= 70 ? "#ff8a65" : "#4fc3f7";
}

function shortShipName(name: string): string {
  if (name.length <= 16) return name;
  return `${name.slice(0, 14)}…`;
}

export function AisOutlierStsShowcase({ view }: Props) {
  const { sts } = view;
  const [tip, setTip] = useState<TipState | null>(null);

  const showTip = (evt: MouseEvent, title: string, lines: string[]) => {
    const root = (evt.currentTarget as SVGGraphicsElement).closest(".ais-outlier-sts-showcase");
    if (!root) return;
    const box = root.getBoundingClientRect();
    setTip({
      x: evt.clientX - box.left + 12,
      y: evt.clientY - box.top + 12,
      title,
      lines,
    });
  };

  const hideTip = () => setTip(null);

  return (
    <div className="ais-outlier-sts-showcase">
      <p className="ais-outlier-panel-sub mono ais-outlier-sts-lead">
        STS candidates: vessels &lt;500 m proximity, SOG &lt; 4 kn · n={sts.totalEvents} events · top
        affected MMSI · Cloudera Triton
      </p>
      <div className="ais-outlier-sts-main">
        <div className="ais-outlier-sts-clusters">
          {sts.clusters.length === 0 ? (
            <p className="ais-outlier-note">No rendezvous clusters in the last 24h window.</p>
          ) : (
            sts.clusters.map((cl) => (
              <article key={cl.id} className="ais-outlier-sts-cluster">
                <h4 className="ais-outlier-cluster-title">{cl.title}</h4>
                <svg viewBox="0 0 280 200" className="ais-outlier-svg ais-outlier-sts-svg">
                  <circle cx={140} cy={100} r={78} className="ais-outlier-sts-ring" />
                  {(() => {
                    const hub = cl.nodes.find((x) => x.isHub) ?? cl.nodes[0]!;
                    const satellites = cl.nodes.filter((n) => n.mmsi !== hub.mmsi);
                    return (
                      <>
                        {satellites.map((n, i) => {
                          const angle = (i / Math.max(1, satellites.length)) * Math.PI * 2 - Math.PI / 2;
                          const cx = 140 + Math.cos(angle) * 64;
                          const cy = 100 + Math.sin(angle) * 64;
                          const dist = n.distanceToHubM;
                          const mx = (140 + cx) / 2;
                          const my = (100 + cy) / 2;
                          return (
                            <g key={`link-${n.mmsi}`}>
                              <line x1={140} y1={100} x2={cx} y2={cy} className="ais-outlier-sts-link" />
                              {dist != null ? (
                                <g
                                  className="ais-outlier-sts-dist"
                                  onMouseEnter={(e) =>
                                    showTip(
                                      e,
                                      `${dist} m`,
                                      stsDistanceTooltipLines(dist, hub.shipName, n.shipName)
                                    )
                                  }
                                  onMouseMove={(e) =>
                                    showTip(
                                      e,
                                      `${dist} m`,
                                      stsDistanceTooltipLines(dist, hub.shipName, n.shipName)
                                    )
                                  }
                                  onMouseLeave={hideTip}
                                >
                                  <rect
                                    x={mx - 22}
                                    y={my - 9}
                                    width={44}
                                    height={16}
                                    rx={8}
                                    className="ais-outlier-sts-dist-pill"
                                  />
                                  <text
                                    x={mx}
                                    y={my + 4}
                                    textAnchor="middle"
                                    className="ais-outlier-sts-dist-label"
                                  >
                                    {dist} m
                                  </text>
                                </g>
                              ) : null}
                            </g>
                          );
                        })}
                        {[hub, ...satellites].map((n) => {
                          const isHub = n.mmsi === hub.mmsi;
                          const satIdx = satellites.findIndex((s) => s.mmsi === n.mmsi);
                          const angle =
                            satIdx >= 0
                              ? (satIdx / Math.max(1, satellites.length)) * Math.PI * 2 - Math.PI / 2
                              : 0;
                          const cx = isHub ? 140 : 140 + Math.cos(angle) * 64;
                          const cy = isHub ? 100 : 100 + Math.sin(angle) * 64;
                          return (
                            <g
                              key={n.mmsi}
                              className="ais-outlier-sts-vessel"
                              onMouseEnter={(e) => showTip(e, n.shipName, stsVesselTooltipLines(n))}
                              onMouseMove={(e) => showTip(e, n.shipName, stsVesselTooltipLines(n))}
                              onMouseLeave={hideTip}
                            >
                              <circle cx={cx} cy={cy} r={isHub ? 10 : 7} fill={nodeFill(n)} />
                              <text
                                x={cx}
                                y={cy + (isHub ? 22 : 18)}
                                textAnchor="middle"
                                className="ais-outlier-sts-ship-label"
                              >
                                {shortShipName(n.shipName)}
                              </text>
                              <text
                                x={cx}
                                y={cy + (isHub ? 32 : 28)}
                                textAnchor="middle"
                                className="ais-outlier-sts-meta"
                              >
                                {isHub ? `MMSI ${n.mmsi}` : `SOG ${n.sog.toFixed(1)} kn`}
                              </text>
                            </g>
                          );
                        })}
                      </>
                    );
                  })()}
                </svg>
              </article>
            ))
          )}
        </div>
        <aside className="ais-outlier-sts-aside" aria-label="STS rendezvous metrics">
          <div className="ais-outlier-sts-metric ais-outlier-sts-metric--total">
            <span className="ais-outlier-sts-metric-label">Total STS events</span>
            <strong className="ais-outlier-sts-metric-value">{sts.totalEvents}</strong>
            <span className="mono ais-outlier-sts-metric-sub">
              {sts.sharePct}% of all outliers
            </span>
          </div>
          <div className="ais-outlier-sts-metric ais-outlier-sts-metric--alert">
            <span className="ais-outlier-sts-metric-label">High severity rendezvous (≥ 70)</span>
            <strong className="ais-outlier-sts-metric-value">{sts.highSeverity}</strong>
            <span className="mono ais-outlier-sts-metric-sub">critical alerts</span>
          </div>
          <motionlessMetric
            label="Closest encounter"
            value={`${sts.closestM} m`}
            sub={`${sts.closestVessel}, ${sts.closestTimeLabel}`}
          />
          <motionlessMetric label="Average STS distance" value={`${sts.avgDistanceM} m`} />
          <div className="ais-outlier-sts-top">
            <span className="ais-outlier-sts-metric-label">Top STS vessels</span>
            <ul className="ais-outlier-rank">
              {sts.topVessels.map((v) => (
                <li key={v.shipName} title={`${v.shipName} · ${v.events} events · max sev ${v.maxSeverity}`}>
                  <strong>{v.shipName}</strong>
                  <span className="mono">
                    {v.events} events{v.maxSeverity >= 70 ? ` · Max Sev ${v.maxSeverity}` : ""}
                  </span>
                </li>
              ))}
            </ul>
          </div>
        </aside>
      </div>
      {tip ? (
        <div
          className="ais-outlier-pipe-tooltip ais-outlier-sts-tooltip"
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
  );
}

function motionlessMetric({
  label,
  value,
  sub,
}: {
  label: string;
  value: string;
  sub?: string;
}) {
  return (
    <div className="ais-outlier-sts-metric">
      <span className="ais-outlier-sts-metric-label">{label}</span>
      <strong className="ais-outlier-sts-metric-value ais-outlier-sts-metric-value--sm">{value}</strong>
      {sub ? <span className="mono ais-outlier-sts-metric-sub">{sub}</span> : null}
    </div>
  );
}