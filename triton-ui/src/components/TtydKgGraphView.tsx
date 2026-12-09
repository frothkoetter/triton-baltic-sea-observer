import { useMemo, useRef, useState } from "react";
import type { KgVizEntity, KgVizModel } from "../lib/semantica-kg-graph";

const EVIDENCE_TYPE_ORDER = ["OntologyClass", "SemanticEntity", "DatabaseTable"];
const FULL_TYPE_ORDER = [
  "ExternalOntology",
  "JC3IEDMClass",
  "KdmDefenseClass",
  "IncidentConcept",
  "SemanticEntity",
  "TrinoTable",
  "RulebookRef",
];

const TYPE_LABELS: Record<string, string> = {
  OntologyClass: "Ontologie",
  SemanticEntity: "Semantik",
  DatabaseTable: "Trino",
  IncidentConcept: "Konzept",
  TrinoTable: "Trino",
  RulebookRef: "Regelwerk",
  JC3IEDMClass: "JC3IEDM",
  KdmDefenseClass: "KDM",
  ExternalOntology: "DISO",
};

const MIN_ZOOM = 0.5;
const MAX_ZOOM = 2.8;

type Props = {
  graph: KgVizModel;
  layout?: "evidence" | "full";
  onSelectNode?: (entity: KgVizEntity) => void;
};

function bucketIndex(type: string, order: string[]) {
  const idx = order.indexOf(type);
  return idx >= 0 ? idx : order.length;
}

export function TtydKgGraphView({ graph, layout = "evidence", onSelectNode }: Props) {
  const [zoom, setZoom] = useState(layout === "full" ? 0.85 : 1);
  const [offset, setOffset] = useState({ x: 0, y: 0 });
  const dragRef = useRef<{ x: number; y: number; moved: boolean } | null>(null);
  const suppressClickRef = useRef(false);

  const typeOrder = layout === "full" ? FULL_TYPE_ORDER : EVIDENCE_TYPE_ORDER;

  const entities = useMemo(
    () =>
      [...graph.entities].sort(
        (a, b) =>
          bucketIndex(a.type, typeOrder) - bucketIndex(b.type, typeOrder) ||
          a.label.localeCompare(b.label)
      ),
    [graph.entities, typeOrder]
  );

  const highlightedNodes = new Set(graph.highlighted_node_ids ?? []);
  const highlightedEdges = new Set(graph.highlighted_edge_ids ?? []);
  const columns = typeOrder.map((type) => entities.filter((entity) => entity.type === type));
  const overflow = entities.filter((entity) => !typeOrder.includes(entity.type));
  if (overflow.length) columns.push(overflow);

  const maxColumnLen = Math.max(...columns.map((c) => c.length), 1);
  const width = layout === "full" ? 920 : 780;
  const height = Math.max(300, Math.min(640, 48 + maxColumnLen * 34));
  const xStep = columns.length > 1 ? (width - 80) / (columns.length - 1) : width;
  const positions = new Map<string, { x: number; y: number }>();

  columns.forEach((column, columnIndex) => {
    const x = 40 + columnIndex * xStep;
    const innerH = height - 56;
    const yStep = column.length > 1 ? innerH / (column.length - 1) : 0;
    column.forEach((entity, rowIndex) => {
      const y = column.length > 1 ? 40 + rowIndex * yStep : height / 2;
      positions.set(entity.id, { x, y });
    });
  });

  function clampZoom(value: number) {
    return Math.max(MIN_ZOOM, Math.min(MAX_ZOOM, value));
  }

  return (
    <>
      <div className="dsc-graph-toolbar">
        <button type="button" className="linkish" onClick={() => setZoom((value) => clampZoom(value * 1.15))}>
          Zoom +
        </button>
        <button type="button" className="linkish" onClick={() => setZoom((value) => clampZoom(value / 1.15))}>
          Zoom −
        </button>
        <button
          type="button"
          className="linkish"
          onClick={() => {
            setZoom(layout === "full" ? 0.85 : 1);
            setOffset({ x: 0, y: 0 });
          }}
        >
          Reset
        </button>
        <span className="text-muted" style={{ fontSize: 10 }}>
          {Math.round(zoom * 100)}%
        </span>
      </div>
      <div className="text-muted" style={{ fontSize: 10, marginBottom: 8 }}>
        Knoten anklicken für Folgefrage · Ziehen zum Verschieben · Mausrad zum Zoomen
      </div>

      <svg
        className="dsc-graph-svg"
        viewBox={`0 0 ${width + 80} ${height + 20}`}
        role="img"
        aria-label="Semantica Knowledge Graph"
        onWheel={(event) => {
          event.preventDefault();
          setZoom((value) => clampZoom(event.deltaY < 0 ? value * 1.08 : value / 1.08));
        }}
        onPointerDown={(event) => {
          dragRef.current = { x: event.clientX, y: event.clientY, moved: false };
          suppressClickRef.current = false;
        }}
        onPointerMove={(event) => {
          if (!dragRef.current) return;
          const dx = event.clientX - dragRef.current.x;
          const dy = event.clientY - dragRef.current.y;
          if (Math.abs(dx) > 2 || Math.abs(dy) > 2) {
            dragRef.current.moved = true;
            suppressClickRef.current = true;
          }
          dragRef.current = { x: event.clientX, y: event.clientY, moved: dragRef.current.moved };
          setOffset((current) => ({ x: current.x + dx, y: current.y + dy }));
        }}
        onPointerUp={() => {
          dragRef.current = null;
        }}
        onPointerLeave={() => {
          dragRef.current = null;
        }}
      >
        <g transform={`translate(${offset.x}, ${offset.y}) scale(${zoom})`}>
          {columns.map((column, index) => (
            <g key={`label-${index}`}>
              <text x={40 + index * xStep} y={16} textAnchor="middle" className="dsc-graph-col-label">
                {TYPE_LABELS[column[0]?.type ?? "other"] ?? column[0]?.type ?? "Weitere"}
              </text>
            </g>
          ))}

          {graph.relationships.map((edge, index) => {
            const from = positions.get(edge.source);
            const to = positions.get(edge.target);
            if (!from || !to) return null;
            const highlighted = highlightedEdges.has(edge.id || "");
            return (
              <g key={edge.id ?? `${edge.source}-${edge.target}-${index}`}>
                <line
                  x1={from.x}
                  y1={from.y}
                  x2={to.x}
                  y2={to.y}
                  className={highlighted ? "dsc-graph-edge dsc-graph-edge--active" : "dsc-graph-edge"}
                />
                {layout === "full" ? null : (
                  <text
                    x={(from.x + to.x) / 2}
                    y={(from.y + to.y) / 2 - 6}
                    textAnchor="middle"
                    className="dsc-graph-edge-label"
                  >
                    {edge.label}
                  </text>
                )}
              </g>
            );
          })}

          {entities.map((entity) => {
            const pos = positions.get(entity.id);
            if (!pos) return null;
            const active = highlightedNodes.has(entity.id);
            const clickable = Boolean(onSelectNode);
            const short =
              entity.label.length > (layout === "full" ? 14 : 16)
                ? `${entity.label.slice(0, layout === "full" ? 13 : 15)}…`
                : entity.label;
            return (
              <g
                key={entity.id}
                transform={`translate(${pos.x}, ${pos.y})`}
                className={clickable ? "dsc-graph-node-hit" : undefined}
                onClick={() => {
                  if (suppressClickRef.current) {
                    suppressClickRef.current = false;
                    return;
                  }
                  onSelectNode?.(entity);
                }}
                role={clickable ? "button" : undefined}
                tabIndex={clickable ? 0 : undefined}
                onKeyDown={(event) => {
                  if (!clickable) return;
                  if (event.key === "Enter" || event.key === " ") {
                    event.preventDefault();
                    onSelectNode?.(entity);
                  }
                }}
              >
                <circle className={active ? "dsc-graph-node dsc-graph-node--active" : "dsc-graph-node"} r="18" />
                <text textAnchor="middle" y="4" className="dsc-graph-node-text">
                  {short}
                </text>
                <title>{`${entity.type}: ${entity.label}`}</title>
              </g>
            );
          })}
        </g>
      </svg>

      {graph.highlight_path?.length ? (
        <div className="dsc-graph-path text-muted">
          Highlight: {graph.highlight_path.map((id) => id.split("#").pop()?.split(":").pop() ?? id).join(" → ")}
        </div>
      ) : null}
    </>
  );
}