import { useMemo } from "react";
import type { FleetMessageRow } from "../lib/fleet-message-analytics";
import {
  SUBJECT_META,
  UNIT_CLASS_COLORS,
  buildC2Network,
  buildCommMatrix,
  buildMessageStream,
  buildSankeyFlows,
  formatZulu,
  normalizeFleetMessages,
  timeSpanLabel,
  type MessageSubjectCode,
  STREAM_LANES,
} from "../lib/fleet-message-analytics";

type Props = {
  rows: FleetMessageRow[] | undefined;
};

export function BlueFleetMessageVisuals({ rows }: Props) {
  const messages = useMemo(() => normalizeFleetMessages(rows), [rows]);
  const matrix = useMemo(() => buildCommMatrix(messages), [messages]);
  const sankey = useMemo(() => buildSankeyFlows(messages), [messages]);
  const stream = useMemo(() => buildMessageStream(messages), [messages]);
  const c2 = useMemo(() => buildC2Network(messages), [messages]);

  if (!messages.length) {
    return (
      <section className="panel fleet-msg-empty">
        <p className="panel-subtitle">Keine STANAG-Meldungen für die Visualisierungen (Panel recentMessages leer).</p>
      </section>
    );
  }

  const spanLabel = timeSpanLabel(stream.tMin, stream.tMax);

  return (
    <div className="fleet-msg-visuals">
      <section className="panel fleet-msg-panel fleet-msg-sankey-panel">
        <header className="fleet-msg-head">
          <h2 className="panel-title">Maritime message flow</h2>
          <p className="panel-subtitle">
            Sender unit class → message subject → destination · {spanLabel} · n={messages.length}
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

      <section className="panel fleet-msg-panel fleet-msg-stream-panel">
        <header className="fleet-msg-head">
          <h2 className="panel-title">Chronological message stream</h2>
          <p className="panel-subtitle">
            Operational sequence · {spanLabel} · {Math.round(stream.spanMinutes)} min ·{" "}
            {stream.ratePerMin.toFixed(2)} msgs/min
          </p>
        </header>
        <FleetMessageStream stream={stream} messages={messages} />
      </section>

      <section className="panel fleet-msg-panel fleet-msg-matrix-panel">
        <header className="fleet-msg-head">
          <h2 className="panel-title">Fleet communication matrix</h2>
          <p className="panel-subtitle">Message subject by unit class · n={matrix.total}</p>
        </header>
        <FleetCommMatrix matrix={matrix} />
      </section>

      <section className="panel fleet-msg-panel fleet-msg-c2-panel">
        <header className="fleet-msg-head">
          <h2 className="panel-title">Baltic Sea C2 network</h2>
          <p className="panel-subtitle">Command cells &amp; fleet message traffic · n={messages.length}</p>
        </header>
        <FleetC2Graph nodes={c2.nodes} edges={c2.edges} messages={messages} />
      </section>
    </div>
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
  const height = 320;
  const width = 100;
  const colW = 14;
  const x0 = 4;
  const x1 = 42;
  const x2 = 80;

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
      <div className="fleet-sankey-col-headers" aria-hidden>
        <span>Sender unit class</span>
        <span>Message subject</span>
        <span>Destination</span>
      </div>
      <svg
      className="fleet-sankey"
      viewBox={`0 0 ${width} ${height}`}
      preserveAspectRatio="xMidYMid meet"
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

function FleetMessageStream({
  stream,
  messages,
}: {
  stream: ReturnType<typeof buildMessageStream>;
  messages: ReturnType<typeof normalizeFleetMessages>;
}) {
  const laneCounts = useMemo(() => {
    const map = new Map<string, number>();
    for (const item of stream.items) {
      map.set(item.lane, (map.get(item.lane) ?? 0) + 1);
    }
    return map;
  }, [stream.items]);

  return (
    <div className="fleet-stream">
      {STREAM_LANES.map((lane) => {
        const laneItems = stream.items.filter((m) => m.lane === lane.id);
        const count = laneCounts.get(lane.id) ?? 0;
        const trackHeight = Math.max(72, 12 + count * 38);
        return (
        <div key={lane.id} className="fleet-stream-lane">
          <div className="fleet-stream-lane-label">
            {lane.label}
            {count > 0 ? <span className="mono fleet-stream-lane-count"> · {count}</span> : null}
          </div>
          <div className="fleet-stream-lane-track" style={{ minHeight: trackHeight }}>
            {laneItems.map((m, idx) => {
                const top = 6 + idx * 38;
                return (
                  <StreamPill
                    key={`${m.from}-${m.dtgLabel}-${idx}`}
                    m={m}
                    leftPct={m.xFrac * 92 + 4}
                    top={top}
                  />
                );
              })}
          </div>
        </div>
        );
      })}
      <p className="fleet-stream-foot mono">
        Peak density window derived from {messages.length} transmissions · scroll horizontally on narrow viewports
      </p>
    </div>
  );
}

function StreamPill({
  m,
  leftPct,
  top,
}: {
  m: ReturnType<typeof normalizeFleetMessages>[number] & { xFrac: number };
  leftPct: number;
  top: number;
}) {
  const color = SUBJECT_META[m.subject].color;
  const ts = m.ts ? formatZulu(m.ts) : m.dtgLabel.slice(0, 5);
  return (
    <div
      className="fleet-stream-pill"
      style={{ left: `${leftPct}%`, top, borderColor: color, background: `${color}22` }}
      title={`${m.from} → ${m.to}`}
    >
      <span className="fleet-stream-pill-ts mono">{ts}</span>
      <span className="fleet-stream-pill-subj">{SUBJECT_META[m.subject].short}</span>
      <span className="fleet-stream-pill-route">
        {m.from} → {m.to.length > 24 ? `${m.to.slice(0, 22)}…` : m.to}
      </span>
    </div>
  );
}

function FleetC2Graph({
  nodes,
  edges,
  messages,
}: {
  nodes: ReturnType<typeof buildC2Network>["nodes"];
  edges: ReturnType<typeof buildC2Network>["edges"];
  messages: ReturnType<typeof normalizeFleetMessages>;
}) {
  const subjects = useMemo(() => {
    const map = new Map<MessageSubjectCode, number>();
    for (const m of messages) map.set(m.subject, (map.get(m.subject) ?? 0) + 1);
    return [...map.entries()].sort((a, b) => b[1] - a[1]);
  }, [messages]);

  const nodeById = new Map(nodes.map((n) => [n.id, n]));
  return (
    <div className="fleet-c2-layout">
      <svg className="fleet-c2-graph" viewBox="0 0 100 100" role="img" aria-label="C2 network">
        {edges.map((e, i) => {
          const a = nodeById.get(e.from);
          const b = nodeById.get(e.to);
          if (!a || !b) return null;
          const color = SUBJECT_META[e.subject].color;
          return (
            <line
              key={`${e.from}-${e.to}-${i}`}
              x1={a.x}
              y1={a.y}
              x2={b.x}
              y2={b.y}
              stroke={color}
              strokeWidth={0.35}
              strokeOpacity={0.35}
            />
          );
        })}
        {nodes.map((n) => (
          <g key={n.id}>
            <circle
              cx={n.x}
              cy={n.y}
              r={n.kind === "command" ? 3.2 : 2.4}
              fill={n.kind === "command" ? "#5C6BC0" : UNIT_CLASS_COLORS[n.unitClass ?? ""] ?? "#4DA3FF"}
              stroke="#E6EDF3"
              strokeWidth={0.25}
            />
            <text x={n.x} y={n.y + 4.5} textAnchor="middle" className="fleet-c2-label">
              {n.label.length > 14 ? n.label.slice(0, 12) + "…" : n.label}
            </text>
          </g>
        ))}
      </svg>
      <aside className="fleet-c2-aside">
        <p className="fleet-c2-aside-title">Message subject mix</p>
        <ul className="fleet-c2-subject-list">
          {subjects.map(([code, n]) => (
            <li key={code}>
              <span className="fleet-subject-dot" style={{ background: SUBJECT_META[code].color }} />
              <span>{SUBJECT_META[code].short}</span>
              <span className="mono">{n}</span>
            </li>
          ))}
        </ul>
        <p className="fleet-c2-aside-foot mono">
          {nodes.filter((n) => n.kind === "command").length} command nodes ·{" "}
          {nodes.filter((n) => n.kind === "unit").length} fleet senders
        </p>
      </aside>
    </div>
  );
}