import {
  createContext,
  useCallback,
  useContext,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from "react";
import type { FleetMessageRow } from "../lib/fleet-message-analytics";
import {
  SUBJECT_META,
  UNIT_CLASS_COLORS,
  buildCommMatrix,
  buildMessageStream,
  buildSankeyFlows,
  formatZulu,
  normalizeFleetMessages,
  timeSpanLabel,
  type MessageSubjectCode,
  STREAM_LANES,
  type StreamItem,
  type StreamLaneId,
} from "../lib/fleet-message-analytics";

type StreamTipState = { x: number; y: number; lines: string[] };

type StreamTipCtx = {
  showTip: (e: React.MouseEvent, lines: string[]) => void;
  hideTip: () => void;
};

const FleetStreamTipContext = createContext<StreamTipCtx | null>(null);

function useFleetStreamTip(): StreamTipCtx {
  const ctx = useContext(FleetStreamTipContext);
  if (!ctx) throw new Error("useFleetStreamTip outside FleetMessageStreamTooltip");
  return ctx;
}

function FleetMessageStreamTooltip({ children }: { children: ReactNode }) {
  const ref = useRef<HTMLDivElement>(null);
  const [tip, setTip] = useState<StreamTipState | null>(null);

  const showTip = useCallback((e: React.MouseEvent, lines: string[]) => {
    const el = ref.current;
    if (!el || !lines.length) return;
    const box = el.getBoundingClientRect();
    const pad = 12;
    let x = e.clientX - box.left + pad;
    let y = e.clientY - box.top + pad;
    const maxW = 260;
    const estH = lines.length * 15 + 12;
    if (x + maxW > box.width) x = e.clientX - box.left - maxW - pad;
    if (y + estH > box.height) y = e.clientY - box.top - estH - pad;
    setTip({ x: Math.max(4, x), y: Math.max(4, y), lines });
  }, []);

  const hideTip = useCallback(() => setTip(null), []);

  return (
    <FleetStreamTipContext.Provider value={{ showTip, hideTip }}>
      <div ref={ref} className="fleet-stream-tooltip-wrap" onMouseLeave={hideTip}>
        {children}
        {tip ? (
          <div className="fleet-stream-tooltip" style={{ left: tip.x, top: tip.y }} role="tooltip">
            {tip.lines.map((line, i) => (
              <div key={`${line}-${i}`} className="fleet-stream-tooltip-line">
                {line}
              </div>
            ))}
          </div>
        ) : null}
      </div>
    </FleetStreamTipContext.Provider>
  );
}

function streamPillTipLines(m: StreamItem): string[] {
  const meta = SUBJECT_META[m.subject];
  const zulu = m.ts ? formatZulu(m.ts) : null;
  const lines = [
    m.unitName,
    `${m.unitClass} · ${meta.short}`,
    meta.label,
    `From ${m.from} → ${m.to}`,
    `Destination: ${m.destLabel} (${m.destBucket === "peer" ? "peer-to-peer" : "command"})`,
    `DTG ${m.dtgLabel}${zulu ? ` · ${zulu}` : ""}`,
  ];
  return lines;
}

function streamLaneTipLines(laneId: StreamLaneId, count: number): string[] {
  const lane = STREAM_LANES.find((l) => l.id === laneId);
  return [
    lane?.label ?? laneId,
    `${count} message${count === 1 ? "" : "s"} on this lane`,
    "Hover pills for sender, subject, and routing detail",
  ];
}

type Props = {
  rows: FleetMessageRow[] | undefined;
};

export function BlueFleetMessageVisuals({ rows }: Props) {
  const messages = useMemo(() => normalizeFleetMessages(rows), [rows]);
  const matrix = useMemo(() => buildCommMatrix(messages), [messages]);
  const sankey = useMemo(() => buildSankeyFlows(messages), [messages]);
  const stream = useMemo(() => buildMessageStream(messages), [messages]);

  if (!messages.length) {
    return (
      <section className="panel fleet-msg-empty">
        <p className="panel-subtitle">Keine STANAG-Meldungen für die Visualisierungen (Panel recentMessages leer).</p>
      </section>
    );
  }

  const flowSpan =
    stream.tMin && stream.tMax
      ? `${formatZulu(stream.tMin)}–${formatZulu(stream.tMax)} · n=${messages.length}`
      : `n=${messages.length}`;

  return (
    <div className="fleet-msg-visuals">
      <section className="panel fleet-msg-panel fleet-msg-sankey-panel">
        <header className="fleet-msg-head">
          <h2 className="panel-title">Maritime message flow</h2>
          <p className="panel-subtitle">
            Class → subject → destination · {flowSpan}
          </p>
        </header>
        <FleetSankey
          classTotals={sankey.classTotals}
          subjectTotals={sankey.subjectTotals}
          destTotals={sankey.destTotals}
          links01={sankey.links01}
          links12={sankey.links12}
        />
      </section>

      <section className="panel fleet-msg-panel fleet-msg-matrix-panel">
        <header className="fleet-msg-head">
          <h2 className="panel-title">Fleet communication matrix</h2>
          <p className="panel-subtitle">Message subject by unit class · n={matrix.total}</p>
        </header>
        <FleetCommMatrix matrix={matrix} />
      </section>
    </div>
  );
}

/** Full-width stream — render at page bottom (below Stammdaten tables) on Analysen. */
export function BlueFleetChronologicalStream({ rows }: Props) {
  const messages = useMemo(() => normalizeFleetMessages(rows), [rows]);
  const stream = useMemo(() => buildMessageStream(messages), [messages]);

  if (!messages.length) return null;

  const spanLabel = timeSpanLabel(stream.tMin, stream.tMax);

  return (
    <section className="panel fleet-msg-panel fleet-msg-stream-panel fleet-msg-stream-panel--page-bottom">
      <header className="fleet-msg-head">
        <h2 className="panel-title">Chronological message stream</h2>
        <p className="panel-subtitle">
          n={messages.length} · {spanLabel} · {Math.round(stream.spanMinutes)} min ·{" "}
          {stream.ratePerMin.toFixed(1)} msg/min
        </p>
      </header>
      <FleetMessageStream stream={stream} messages={messages} />
    </section>
  );
}

type StackNode = { id: string; y0: number; y1: number; color?: string; label: string; sub?: string };

function stackNodes(
  totals: Map<string, number>,
  height: number,
  labelFor: (id: string) => { label: string; sub?: string; color?: string }
): StackNode[] {
  const entries = [...totals.entries()].sort((a, b) => b[1] - a[1]);
  const sum = entries.reduce((s, [, v]) => s + v, 0) || 1;
  let y = 4;
  const nodes: StackNode[] = [];
  for (const [id, value] of entries) {
    const h = (value / sum) * (height - 8);
    const meta = labelFor(id);
    nodes.push({ id, y0: y, y1: y + h, ...meta });
    y += h;
  }
  return nodes;
}

function FleetSankey({
  classTotals,
  subjectTotals,
  destTotals,
  links01,
  links12,
}: ReturnType<typeof buildSankeyFlows>) {
  const height = 200;
  const width = 360;
  const colW = 22;
  const x0 = 16;
  const x1 = 142;
  const x2 = 268;

  const classNodes = stackNodes(classTotals, height, (id) => ({
    label: id,
    sub: `${classTotals.get(id)} msgs`,
    color: UNIT_CLASS_COLORS[id] ?? "#8B9CAB",
  }));
  const subjectNodes = stackNodes(subjectTotals, height, (id) => ({
    label: SUBJECT_META[id as MessageSubjectCode]?.short ?? id,
    sub: `${subjectTotals.get(id)}`,
    color: SUBJECT_META[id as MessageSubjectCode]?.color ?? "#4DA3FF",
  }));
  const destNodes = stackNodes(destTotals, height, (id) => ({
    label: id.length > 22 ? `${id.slice(0, 20)}…` : id,
    sub: `${destTotals.get(id)}`,
    color: id.toLowerCase().includes("peer") ? "#4DA3FF" : "#5C6BC0",
  }));

  const nodeY = (nodes: StackNode[], id: string, frac: number) => {
    const n = nodes.find((x) => x.id === id);
    if (!n) return height / 2;
    return n.y0 + (n.y1 - n.y0) * frac;
  };

  const linkPath = (xA: number, yA: number, xB: number, yB: number, thick: number) => {
    const mx = (xA + xB) / 2;
    return `M ${xA} ${yA} C ${mx} ${yA}, ${mx} ${yB}, ${xB} ${yB}
      L ${xB} ${yB + thick} C ${mx} ${yB + thick}, ${mx} ${yA + thick}, ${xA} ${yA + thick} Z`;
  };

  const linkOffsets = new Map<string, number>();
  const offsetKey = (layer: string, side: string, id: string) => `${layer}:${side}:${id}`;
  const nextOffset = (key: string, value: number, total: number) => {
    const used = linkOffsets.get(key) ?? 0;
    const frac = used / total;
    linkOffsets.set(key, used + value);
    return frac;
  };

  const columnLegend = [
    { title: "Sender unit class", nodes: classNodes, totals: classTotals },
    { title: "Message subject", nodes: subjectNodes, totals: subjectTotals },
    { title: "Destination", nodes: destNodes, totals: destTotals },
  ];

  return (
    <div className="fleet-sankey-wrap">
      <div className="fleet-sankey-svg-wrap">
        <svg
          className="fleet-sankey"
          viewBox={`0 0 ${width} ${height}`}
          preserveAspectRatio="none"
          role="img"
          aria-label="Sankey message flow"
        >
      {links01.map((l) => {
        const totalS = classTotals.get(l.source) ?? 1;
        const totalT = subjectTotals.get(l.target) ?? 1;
        const fracS = nextOffset(offsetKey("01", "s", l.source), l.value, totalS);
        const fracT = nextOffset(offsetKey("01", "t", l.target), l.value, totalT);
        const yA = nodeY(classNodes, l.source, fracS + l.value / totalS / 2);
        const yB = nodeY(subjectNodes, l.target, fracT + l.value / totalT / 2);
        const thick = (l.value / messagesTotal(classTotals)) * (height - 8);
        const color = UNIT_CLASS_COLORS[l.source] ?? "#4DA3FF";
        return (
          <path
            key={`${l.source}-${l.target}-${fracS}`}
            d={linkPath(x0 + colW, yA, x1, yB, Math.max(thick * 0.85, 1.2))}
            fill={color}
            fillOpacity={0.72}
          />
        );
      })}
      {links12.map((l) => {
        const totalS = subjectTotals.get(l.source) ?? 1;
        const totalT = destTotals.get(l.target) ?? 1;
        const fracS = nextOffset(offsetKey("12", "s", l.source), l.value, totalS);
        const fracT = nextOffset(offsetKey("12", "t", l.target), l.value, totalT);
        const yA = nodeY(subjectNodes, l.source, fracS + l.value / totalS / 2);
        const yB = nodeY(destNodes, l.target, fracT + l.value / totalT / 2);
        const thick = (l.value / messagesTotal(subjectTotals)) * (height - 8);
        const color = SUBJECT_META[l.source as MessageSubjectCode]?.color ?? "#4DA3FF";
        return (
          <path
            key={`${l.source}-${l.target}-b-${fracS}`}
            d={linkPath(x1 + colW, yA, x2, yB, Math.max(thick * 0.85, 1.2))}
            fill={color}
            fillOpacity={0.65}
          />
        );
      })}
      {[
        { nodes: classNodes, x: x0, title: "Sender class" },
        { nodes: subjectNodes, x: x1, title: "Subject" },
        { nodes: destNodes, x: x2, title: "Destination" },
      ].map((col) => (
        <g key={col.title}>
          {col.nodes.map((n) => (
            <rect
              key={n.id}
              x={col.x}
              y={n.y0}
              width={colW}
              height={Math.max(n.y1 - n.y0, 2)}
              fill={n.color ?? "#4DA3FF"}
              rx={1}
            />
          ))}
        </g>
      ))}
        </svg>
      </div>
      <div className="fleet-sankey-legend">
        {columnLegend.map((col) => (
          <div key={col.title} className="fleet-sankey-legend-col">
            <span className="fleet-sankey-legend-title">{col.title}</span>
            <ul>
              {[...col.totals.entries()]
                .sort((a, b) => b[1] - a[1])
                .map(([id, count]) => (
                  <li key={id}>
                    <span
                      className="fleet-sankey-legend-swatch"
                      style={{
                        background:
                          col.title === "Message subject"
                            ? SUBJECT_META[id as MessageSubjectCode]?.color
                            : col.title === "Sender unit class"
                              ? UNIT_CLASS_COLORS[id]
                              : "#5C6BC0",
                      }}
                    />
                    <span className="fleet-sankey-legend-label">{id}</span>
                    <span className="mono">{count}</span>
                  </li>
                ))}
            </ul>
          </div>
        ))}
      </div>
    </div>
  );
}

function messagesTotal(totals: Map<string, number>) {
  return [...totals.values()].reduce((a, b) => a + b, 0) || 1;
}

function FleetCommMatrix({ matrix }: { matrix: ReturnType<typeof buildCommMatrix> }) {
  const cellMap = new Map(matrix.cells.map((c) => [`${c.unitClass}\0${c.subject}`, c.count]));
  return (
    <div className="fleet-comm-matrix-wrap">
      <table className="fleet-comm-matrix">
        <thead>
          <tr>
            <th scope="col">Unit class</th>
            {matrix.subjects.map((s) => (
              <th key={s} scope="col" style={{ color: SUBJECT_META[s].color }}>
                <span className="fleet-matrix-col-title">{SUBJECT_META[s].short}</span>
                <span className="fleet-matrix-col-total mono">{matrix.colTotals.get(s) ?? 0}</span>
              </th>
            ))}
            <th scope="col">Σ</th>
          </tr>
        </thead>
        <tbody>
          {matrix.unitClasses.map((uc) => (
            <tr key={uc}>
              <th scope="row">
                <span className="fleet-matrix-row-label" style={{ borderColor: UNIT_CLASS_COLORS[uc] }}>
                  {uc}
                </span>
                <span className="fleet-matrix-row-bar">
                  <span
                    style={{
                      width: `${((matrix.rowTotals.get(uc) ?? 0) / matrix.total) * 100}%`,
                      background: UNIT_CLASS_COLORS[uc],
                    }}
                  />
                </span>
              </th>
              {matrix.subjects.map((s) => {
                const count = cellMap.get(`${uc}\0${s}`) ?? 0;
                const intensity = matrix.maxCell ? count / matrix.maxCell : 0;
                return (
                  <td key={s}>
                    {count > 0 ? (
                      <span
                        className="fleet-matrix-cell"
                        style={{
                          borderColor: SUBJECT_META[s].color,
                          boxShadow: intensity > 0.5 ? `0 0 12px ${SUBJECT_META[s].color}55` : undefined,
                        }}
                      >
                        {count}
                      </span>
                    ) : (
                      <span className="fleet-matrix-cell fleet-matrix-cell--empty">·</span>
                    )}
                  </td>
                );
              })}
              <td className="mono fleet-matrix-row-sum">{matrix.rowTotals.get(uc) ?? 0}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <div className="fleet-matrix-footer">
        <div className="fleet-matrix-recipient">
          <span className="fleet-matrix-footer-title">Recipient breakdown</span>
          <div className="fleet-matrix-recipient-bar">
            <span style={{ width: `${(matrix.command / matrix.total) * 100}%` }} className="cmd" />
            <span style={{ width: `${(matrix.peer / matrix.total) * 100}%` }} className="peer" />
          </div>
          <p className="mono">
            Command {matrix.command} ({Math.round((matrix.command / matrix.total) * 100)}%) · Peer{" "}
            {matrix.peer} ({Math.round((matrix.peer / matrix.total) * 100)}%)
          </p>
        </div>
        <div className="fleet-matrix-pills">
          {matrix.subjects.map((s) => (
            <span key={s} className="fleet-subject-pill" style={{ borderColor: SUBJECT_META[s].color }}>
              {SUBJECT_META[s].short} {matrix.colTotals.get(s) ?? 0}
            </span>
          ))}
        </div>
      </div>
    </div>
  );
}

const STREAM_PILL_MIN_PX = 68;
const STREAM_TRACK_PAD_PX = 20;
const STREAM_LANE_STEP_PX = 22;
const STREAM_LABEL_COL_PX = 88;
const STREAM_PX_PER_MIN = 6;
const STREAM_MAX_TRACK_PX = 720;

function streamTimeTicks(
  tMin: Date | null,
  tMax: Date | null,
  segments = 5
): { frac: number; label: string }[] {
  if (!tMin || !tMax || segments < 2) return [];
  const t0 = tMin.getTime();
  const span = tMax.getTime() - t0;
  return Array.from({ length: segments }, (_, i) => {
    const frac = i / (segments - 1);
    return { frac, label: formatZulu(new Date(t0 + frac * span)) };
  });
}

function FleetMessageStream({
  stream,
  messages,
  dense = false,
}: {
  stream: ReturnType<typeof buildMessageStream>;
  messages: ReturnType<typeof normalizeFleetMessages>;
  dense?: boolean;
}) {
  const laneCounts = useMemo(() => {
    const map = new Map<string, number>();
    for (const item of stream.items) {
      map.set(item.lane, (map.get(item.lane) ?? 0) + 1);
    }
    return map;
  }, [stream.items]);

  const trackMinWidth = useMemo(() => {
    const byTime = Math.round(stream.spanMinutes * STREAM_PX_PER_MIN) + STREAM_TRACK_PAD_PX * 2;
    const packByMessages = messages.length * 18 + STREAM_TRACK_PAD_PX * 2 + 96;
    const sparse = stream.ratePerMin > 0 && stream.ratePerMin < 1.25;
    let trackCore = byTime;
    if (dense || sparse) {
      trackCore = Math.min(byTime, STREAM_MAX_TRACK_PX, Math.max(packByMessages, 280));
    } else {
      trackCore = Math.min(byTime, STREAM_MAX_TRACK_PX * 1.6);
    }
    return STREAM_LABEL_COL_PX + 8 + Math.max(300, trackCore);
  }, [stream.spanMinutes, stream.ratePerMin, messages.length, dense]);

  const innerWidth = trackMinWidth - STREAM_LABEL_COL_PX - 12;
  const trackSpan = Math.max(innerWidth - STREAM_TRACK_PAD_PX * 2, STREAM_PILL_MIN_PX);
  const xForFrac = (frac: number) => STREAM_TRACK_PAD_PX + frac * trackSpan;

  const timeTicks = useMemo(
    () => streamTimeTicks(stream.tMin, stream.tMax),
    [stream.tMin, stream.tMax]
  );

  const activeLanes = STREAM_LANES.filter((lane) => (laneCounts.get(lane.id) ?? 0) > 0);

  return (
    <FleetMessageStreamTooltip>
      <div className="fleet-stream-scroll">
        <div className="fleet-stream-inner" style={{ minWidth: trackMinWidth }}>
          <FleetStreamLanes
            dense={dense}
            activeLanes={activeLanes}
            stream={stream}
            laneCounts={laneCounts}
            timeTicks={timeTicks}
            innerWidth={innerWidth}
            xForFrac={xForFrac}
          />
        </div>
      </div>
    </FleetMessageStreamTooltip>
  );
}

function FleetStreamLanes({
  dense,
  activeLanes,
  stream,
  laneCounts,
  timeTicks,
  innerWidth,
  xForFrac,
}: {
  dense: boolean;
  activeLanes: (typeof STREAM_LANES)[number][];
  stream: ReturnType<typeof buildMessageStream>;
  laneCounts: Map<string, number>;
  timeTicks: { frac: number; label: string }[];
  innerWidth: number;
  xForFrac: (frac: number) => number;
}) {
  const { showTip, hideTip } = useFleetStreamTip();

  return (
    <>
      {(dense ? activeLanes : STREAM_LANES).map((lane) => {
          const laneItems = stream.items.filter((m) => m.lane === lane.id);
          const count = laneCounts.get(lane.id) ?? 0;
          if (dense && count === 0) return null;
          const trackHeight = Math.max(dense ? 22 : 40, 6 + count * STREAM_LANE_STEP_PX);
          const laneTip = streamLaneTipLines(lane.id, count);
          return (
            <div key={lane.id} className="fleet-stream-lane">
              <div
                className="fleet-stream-lane-label fleet-stream-hit"
                onMouseEnter={(e) => showTip(e, laneTip)}
                onMouseMove={(e) => showTip(e, laneTip)}
                onMouseLeave={hideTip}
              >
                {lane.label}
                {count > 0 ? <span className="mono fleet-stream-lane-count"> · {count}</span> : null}
              </div>
              <div
                className="fleet-stream-lane-track"
                style={{ minHeight: trackHeight, width: innerWidth }}
              >
                {timeTicks.map((tick) => (
                  <span
                    key={tick.frac}
                    className="fleet-stream-grid-line"
                    style={{ left: xForFrac(tick.frac) }}
                    aria-hidden
                  />
                ))}
                {laneItems.map((m, idx) => {
                  const top = 3 + idx * STREAM_LANE_STEP_PX;
                  return (
                    <StreamPill
                      key={`${m.from}-${m.dtgLabel}-${idx}`}
                      m={m}
                      leftPx={xForFrac(m.xFrac)}
                      top={top}
                      dense={dense}
                    />
                  );
                })}
              </div>
            </div>
          );
        })}
      <div className="fleet-stream-lane fleet-stream-time-axis">
        <div className="fleet-stream-lane-label">Timeline (Z)</div>
        <div className="fleet-stream-axis-track" style={{ width: innerWidth }}>
          {timeTicks.map((tick) => (
            <span
              key={tick.frac}
              className="fleet-stream-axis-tick"
              style={{ left: xForFrac(tick.frac) }}
            >
              <span className="fleet-stream-axis-mark" aria-hidden />
              <span className="mono">{tick.label}</span>
            </span>
          ))}
        </div>
      </div>
    </>
  );
}

function StreamPill({
  m,
  leftPx,
  top,
  dense = false,
}: {
  m: ReturnType<typeof normalizeFleetMessages>[number] & { xFrac: number };
  leftPx: number;
  top: number;
  dense?: boolean;
}) {
  const { showTip, hideTip } = useFleetStreamTip();
  const color = SUBJECT_META[m.subject].color;
  const ts = m.ts ? formatZulu(m.ts) : m.dtgLabel.slice(0, 5);
  const tipLines = streamPillTipLines(m);
  const bindTip = {
    onMouseEnter: (e: React.MouseEvent) => showTip(e, tipLines),
    onMouseMove: (e: React.MouseEvent) => showTip(e, tipLines),
    onMouseLeave: hideTip,
  };
  return (
    <div
      className={`fleet-stream-pill fleet-stream-hit${dense ? " fleet-stream-pill--dense" : ""}`}
      style={{ left: leftPx, top, borderColor: color, background: `${color}22` }}
      {...bindTip}
    >
      {dense ? (
        <span className="fleet-stream-pill-line mono">
          <span className="fleet-stream-pill-ts">{ts}</span>{" "}
          <span className="fleet-stream-pill-subj">{SUBJECT_META[m.subject].short}</span>
        </span>
      ) : (
        <>
          <span className="fleet-stream-pill-ts mono">{ts}</span>
          <span className="fleet-stream-pill-subj">{SUBJECT_META[m.subject].short}</span>
          <span className="fleet-stream-pill-route">
            {m.from.length > 12 ? `${m.from.slice(0, 10)}…` : m.from} →{" "}
            {m.to.length > 16 ? `${m.to.slice(0, 14)}…` : m.to}
          </span>
        </>
      )}
    </div>
  );
}
