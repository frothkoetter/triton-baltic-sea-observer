import { useMemo, useRef, useState } from "react";

type GraphEntity = {
  id: string;
  label: string;
  type: string;
  metadata?: Record<string, unknown>;
};

type GraphRelationship = {
  id?: string;
  source: string;
  target: string;
  label: string;
};

type GraphVizPayload = {
  ok?: boolean;
  entities?: GraphEntity[];
  relationships?: GraphRelationship[];
  highlighted_node_ids?: string[];
  highlighted_edge_ids?: string[];
  highlight_path?: string[];
};

type Props = {
  graph?: GraphVizPayload | null;
  onSelectNode?: (entity: GraphEntity) => void;
};

const TYPE_ORDER = ["OntologyClass", "SemanticEntity", "DatabaseTable"];
const TYPE_LABELS: Record<string, string> = {
  OntologyClass: "Ontologie",
  SemanticEntity: "Semantik",
  DatabaseTable: "Trino",
};
const MIN_ZOOM = 0.7;
const MAX_ZOOM = 2.4;

function bucketIndex(type: string) {
  const idx = TYPE_ORDER.indexOf(type);
  return idx >= 0 ? idx : TYPE_ORDER.length;
}

export function TtydKnowledgeGraphPanel({ graph, onSelectNode }: Props) {
  const [zoom, setZoom] = useState(1);
  const [offset, setOffset] = useState({ x: 0, y: 0 });
  const dragRef = useRef<{ x: number; y: number; moved: boolean } | null>(null);
  const suppressClickRef = useRef(false);
  const graphEntities = graph?.entities ?? [];
  const entities = useMemo(
    () =>
      [...graphEntities].sort(
        (a, b) => bucketIndex(a.type) - bucketIndex(b.type) || a.label.localeCompare(b.label)
      ),
    [graphEntities]
  );

  if (!graph?.ok || !graph.entities?.length) {
    return (
      <section className="dsc-graph panel">
        <div className="text-muted" style={{ fontSize: 12 }}>
          Kein visualisierbarer KG-Subgraph für diese Antwort.
        </div>
      </section>
    );
  }

  const highlightedNodes = new Set(graph.highlighted_node_ids ?? []);
  const highlightedEdges = new Set(graph.highlighted_edge_ids ?? []);
  const columns = TYPE_ORDER.map((type) => entities.filter((entity) => entity.type === type));
  const overflow = entities.filter((entity) => !TYPE_ORDER.includes(entity.type));
  if (overflow.length) columns.push(overflow);

  const width = 780;
  const height = 320;
  const xStep = columns.length > 1 ? width / (columns.length - 1) : width;
  const positions = new Map<string, { x: number; y: number }>();

  columns.forEach((column, columnIndex) => {
    const x = 40 + columnIndex * xStep;
    const yStep = column.length > 1 ? (height - 60) / (column.length - 1) : 0;
    column.forEach((entity, rowIndex) => {
      const y = column.length > 1 ? 36 + rowIndex * yStep : height / 2;
      positions.set(entity.id, { x, y });
    });
  });

  function clampZoom(value: number) {
    return Math.max(MIN_ZOOM, Math.min(MAX_ZOOM, value));
  }

  return (
    <section className="dsc-graph panel">
      <div className="dsc-graph-head">
        <div>
          <h2 className="panel-title" style={{ marginBottom: 4 }}>
            KG-Evidenz
          </h2>
          <p className="text-muted" style={{ margin: 0, fontSize: 11 }}>
            Semantica-Subgraph für Mapper-Klassen und Evidence-Tabellen
          </p>
        </div>
        <div className="text-muted" style={{ fontSize: 11 }}>
          {graph.entities.length} Knoten · {graph.relationships?.length ?? 0} Kanten
        </div>
      </div>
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
            setZoom(1);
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
        Knoten anklicken, um eine passende Folgefrage vorzubelegen. Mit Maus ziehen zum Verschieben, Mausrad zum Zoomen.
      </div>

      <svg
        className="dsc-graph-svg"
        viewBox={`0 0 ${width + 80} ${height + 20}`}
        role="img"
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
                {TYPE_LABELS[column[0]?.type ?? "other"] ?? "Weitere"}
              </text>
            </g>
          ))}

          {(graph.relationships ?? []).map((edge, index) => {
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
                <text
                  x={(from.x + to.x) / 2}
                  y={(from.y + to.y) / 2 - 6}
                  textAnchor="middle"
                  className="dsc-graph-edge-label"
                >
                  {edge.label}
                </text>
              </g>
            );
          })}

          {entities.map((entity) => {
            const pos = positions.get(entity.id);
            if (!pos) return null;
            const active = highlightedNodes.has(entity.id);
            const clickable = Boolean(onSelectNode);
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
                  {entity.label.length > 16 ? `${entity.label.slice(0, 15)}…` : entity.label}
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
    </section>
  );
}
