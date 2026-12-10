import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type { KgVizEntity, KgVizModel, KgVizRelationship } from "../../lib/semantica-kg-graph";
import {
  bucketIndex,
  computeLayeredLayout,
  refineForcePositions,
} from "../../lib/kg-graph-layout";
import {
  edgeStroke,
  KG_LEGEND_TYPES,
  KG_TYPE_LABELS,
  nodeColors,
} from "../../lib/kg-viz-theme";
import { KgInspectorPanel, type KgSelection } from "./KgInspectorPanel";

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

const MIN_ZOOM = 0.35;
const MAX_ZOOM = 3.2;

type LayoutMode = "layered" | "force";

type Props = {
  graph: KgVizModel;
  layoutPreset?: "evidence" | "full";
  onAskTtyd?: (text: string) => void;
  onSelectNodeLegacy?: (entity: KgVizEntity) => void;
  showInspector?: boolean;
  compact?: boolean;
  stackInspector?: boolean;
};

function entityMap(entities: KgVizEntity[]) {
  return new Map(entities.map((e) => [e.id, e]));
}

export function KgExplorerView({
  graph,
  layoutPreset = "evidence",
  onAskTtyd,
  onSelectNodeLegacy,
  showInspector = true,
  compact = false,
  stackInspector = false,
}: Props) {
  const [layoutMode, setLayoutMode] = useState<LayoutMode>(layoutPreset === "full" ? "force" : "layered");
  const [zoom, setZoom] = useState(layoutPreset === "full" ? 0.75 : 1);
  const [offset, setOffset] = useState({ x: 0, y: 0 });
  const [search, setSearch] = useState("");
  const [hiddenTypes, setHiddenTypes] = useState<Set<string>>(() => new Set());
  const [pathOnly, setPathOnly] = useState(false);
  const [hoverId, setHoverId] = useState<string | null>(null);
  const [selection, setSelection] = useState<KgSelection>({ kind: "none" });
  const dragRef = useRef<{ x: number; y: number; moved: boolean } | null>(null);
  const suppressClickRef = useRef(false);
  const searchRef = useRef<HTMLInputElement | null>(null);

  const typeOrder = layoutPreset === "full" ? FULL_TYPE_ORDER : EVIDENCE_TYPE_ORDER;
  const highlightedNodes = useMemo(() => new Set(graph.highlighted_node_ids ?? []), [graph.highlighted_node_ids]);
  const highlightedEdges = useMemo(() => new Set(graph.highlighted_edge_ids ?? []), [graph.highlighted_edge_ids]);
  const pathSet = useMemo(() => new Set(graph.highlight_path ?? []), [graph.highlight_path]);

  const entities = useMemo(() => {
    const q = search.trim().toLowerCase();
    return [...graph.entities]
      .filter((e) => !hiddenTypes.has(e.type))
      .filter((e) => {
        if (pathOnly && pathSet.size && !pathSet.has(e.id) && !highlightedNodes.has(e.id)) return false;
        if (!q) return true;
        return `${e.label} ${e.id} ${e.type}`.toLowerCase().includes(q);
      })
      .sort(
        (a, b) =>
          bucketIndex(a.type, typeOrder) - bucketIndex(b.type, typeOrder) || a.label.localeCompare(b.label)
      );
  }, [graph.entities, hiddenTypes, search, pathOnly, pathSet, highlightedNodes, typeOrder]);

  const entityById = useMemo(() => entityMap(graph.entities), [graph.entities]);

  const relationships = useMemo(() => {
    const ids = new Set(entities.map((e) => e.id));
    return graph.relationships.filter((r) => ids.has(r.source) && ids.has(r.target));
  }, [graph.relationships, entities]);

  const layered = useMemo(
    () =>
      computeLayeredLayout(entities, typeOrder, {
        width: layoutPreset === "full" ? 900 : 760,
        height: 400,
        full: layoutPreset === "full",
      }),
    [entities, typeOrder, layoutPreset]
  );

  const positions = useMemo(() => {
    if (layoutMode === "layered") return layered.positions;
    const links = relationships.map((r) => ({ source: r.source, target: r.target }));
    return refineForcePositions(
      entities.map((e) => e.id),
      links,
      layered.positions,
      entities.length > 180 ? 24 : 56
    );
  }, [layoutMode, layered.positions, relationships, entities]);

  const neighborIds = useMemo(() => {
    if (!hoverId && selection.kind !== "node") return null;
    const center =
      selection.kind === "node" ? selection.entity.id : hoverId;
    if (!center) return null;
    const set = new Set<string>([center]);
    for (const r of relationships) {
      if (r.source === center) set.add(r.target);
      if (r.target === center) set.add(r.source);
    }
    return set;
  }, [hoverId, selection, relationships]);

  const width = layered.width + 80;
  const height = layered.height + 20;

  function clampZoom(value: number) {
    return Math.max(MIN_ZOOM, Math.min(MAX_ZOOM, value));
  }

  const selectNode = useCallback(
    (entity: KgVizEntity) => {
      setSelection({ kind: "node", entity });
      onSelectNodeLegacy?.(entity);
    },
    [onSelectNodeLegacy]
  );

  const selectEdge = useCallback(
    (edge: KgVizRelationship) => {
      setSelection({
        kind: "edge",
        edge,
        source: entityById.get(edge.source),
        target: entityById.get(edge.target),
      });
    },
    [entityById]
  );

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") setSelection({ kind: "none" });
      if (e.key === "/" && !(e.target instanceof HTMLInputElement)) {
        e.preventDefault();
        searchRef.current?.focus();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  function toggleType(type: string) {
    setHiddenTypes((prev) => {
      const next = new Set(prev);
      if (next.has(type)) next.delete(type);
      else next.add(type);
      return next;
    });
  }

  const graphBody = (
    <>
      <div className="kg-explorer-toolbar">
        <input
          ref={searchRef}
          type="search"
          className="kg-explorer-search"
          placeholder="Suche Knoten…"
          value={search}
          onChange={(e) => setSearch(e.target.value)}
          aria-label="KG Suche"
        />
        <div className="kg-explorer-chips">
          <button
            type="button"
            className={`chip chip-sm ${layoutMode === "layered" ? "chip--active" : ""}`}
            onClick={() => setLayoutMode("layered")}
          >
            Spalten
          </button>
          <button
            type="button"
            className={`chip chip-sm ${layoutMode === "force" ? "chip--active" : ""}`}
            onClick={() => setLayoutMode("force")}
          >
            Force
          </button>
          {graph.highlight_path?.length ? (
            <button
              type="button"
              className={`chip chip-sm ${pathOnly ? "chip--active" : ""}`}
              onClick={() => setPathOnly((v) => !v)}
            >
              Nur Highlight
            </button>
          ) : null}
        </div>
        <motionZoomControls
          zoom={zoom}
          onZoom={(z) => setZoom(clampZoom(z))}
          onReset={() => {
            setZoom(layoutPreset === "full" ? 0.75 : 1);
            setOffset({ x: 0, y: 0 });
          }}
        />
        <span className="text-muted" style={{ fontSize: 10 }}>
          {entities.length} Knoten · {relationships.length} Kanten
        </span>
      </div>

      <div className="kg-legend">
        {KG_LEGEND_TYPES.map((type) => (
          <button
            key={type}
            type="button"
            className={`kg-legend-item ${hiddenTypes.has(type) ? "kg-legend-item--off" : ""}`}
            onClick={() => toggleType(type)}
            title={hiddenTypes.has(type) ? "Einblenden" : "Ausblenden"}
          >
            <span className="kg-legend-swatch" style={{ background: nodeColors(type).fill }} />
            {KG_TYPE_LABELS[type] ?? type}
          </button>
        ))}
      </div>

      <svg
        className="dsc-graph-svg kg-explorer-svg"
        viewBox={`0 0 ${width} ${height}`}
        role="img"
        aria-label="Knowledge Graph"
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
          {layoutMode === "layered"
            ? layered.columns.map((column, index) => (
                <text
                  key={`label-${index}`}
                  x={40 + index * layered.xStep}
                  y={16}
                  textAnchor="middle"
                  className="dsc-graph-col-label"
                >
                  {KG_TYPE_LABELS[column[0]?.type ?? ""] ?? column[0]?.type ?? "Weitere"}
                </text>
              ))
            : null}

          {relationships.map((edge, index) => {
            const from = positions.get(edge.source);
            const to = positions.get(edge.target);
            if (!from || !to) return null;
            const active =
              highlightedEdges.has(edge.id || "") ||
              (selection.kind === "edge" && selection.edge.id === edge.id);
            const dim =
              neighborIds &&
              !neighborIds.has(edge.source) &&
              !neighborIds.has(edge.target) &&
              !(selection.kind === "edge" && selection.edge.id === edge.id);
            const style = edgeStroke(edge.label, active);
            const midX = (from.x + to.x) / 2;
            const midY = (from.y + to.y) / 2;
            return (
              <g
                key={edge.id ?? `${edge.source}-${edge.target}-${index}`}
                opacity={dim ? 0.12 : 1}
                style={{ transition: "opacity 150ms ease" }}
              >
                <line
                  x1={from.x}
                  y1={from.y}
                  x2={to.x}
                  y2={to.y}
                  stroke={style.stroke}
                  strokeWidth={style.width}
                  strokeOpacity={style.opacity}
                  strokeDasharray={style.dash || undefined}
                  markerEnd="url(#kg-arrow)"
                />
                <line
                  x1={from.x}
                  y1={from.y}
                  x2={to.x}
                  y2={to.y}
                  stroke="transparent"
                  strokeWidth={14}
                  className="kg-edge-hit"
                  onClick={(event) => {
                    event.stopPropagation();
                    if (suppressClickRef.current) {
                      suppressClickRef.current = false;
                      return;
                    }
                    selectEdge(edge);
                  }}
                />
                {(zoom > 0.9 || active || selection.kind === "edge") && (
                  <text x={midX} y={midY - 6} textAnchor="middle" className="dsc-graph-edge-label">
                    {edge.label}
                  </text>
                )}
              </g>
            );
          })}

          <defs>
            <marker id="kg-arrow" markerWidth="6" markerHeight="6" refX="5" refY="3" orient="auto">
              <path d="M0,0 L6,3 L0,6 Z" fill="#8b9cab" />
            </marker>
          </defs>

          {entities.map((entity) => {
            const pos = positions.get(entity.id);
            if (!pos) return null;
            const colors = nodeColors(entity.type);
            const active = highlightedNodes.has(entity.id);
            const selected = selection.kind === "node" && selection.entity.id === entity.id;
            const dim = neighborIds && !neighborIds.has(entity.id);
            const short =
              entity.label.length > (layoutPreset === "full" ? 14 : 16)
                ? `${entity.label.slice(0, layoutPreset === "full" ? 13 : 15)}…`
                : entity.label;
            return (
              <g
                key={entity.id}
                transform={`translate(${pos.x}, ${pos.y})`}
                opacity={dim ? 0.2 : 1}
                className="dsc-graph-node-hit"
                onMouseEnter={() => setHoverId(entity.id)}
                onMouseLeave={() => setHoverId((id) => (id === entity.id ? null : id))}
                onClick={() => {
                  if (suppressClickRef.current) {
                    suppressClickRef.current = false;
                    return;
                  }
                  selectNode(entity);
                }}
                role="button"
                tabIndex={0}
                onKeyDown={(event) => {
                  if (event.key === "Enter" || event.key === " ") {
                    event.preventDefault();
                    selectNode(entity);
                  }
                }}
              >
                <circle
                  r="18"
                  fill={colors.fill}
                  stroke={selected ? "#4da3ff" : active ? "#ffb020" : colors.stroke}
                  strokeWidth={selected || active ? 2.6 : 1.4}
                />
                <text textAnchor="middle" y="4" className="dsc-graph-node-text">
                  {short}
                </text>
              </g>
            );
          })}
        </g>
      </svg>

      {graph.highlight_path?.length ? (
        <div className="dsc-graph-path text-muted">
          Highlight:{" "}
          {graph.highlight_path.map((id) => id.split("#").pop()?.split(":").pop() ?? id).join(" → ")}
        </div>
      ) : null}
    </>
  );

  if (compact || !showInspector) {
    return <div className="kg-explorer kg-explorer--compact">{graphBody}</div>;
  }

  return (
    <div className={`kg-explorer${stackInspector ? " kg-explorer--stack" : ""}`}>
      <div className="kg-explorer-canvas">{graphBody}</div>
      <KgInspectorPanel
        selection={selection}
        onAskTtyd={onAskTtyd}
        onClear={() => setSelection({ kind: "none" })}
      />
    </div>
  );
}

function motionZoomControls({
  zoom,
  onZoom,
  onReset,
}: {
  zoom: number;
  onZoom: (z: number) => void;
  onReset: () => void;
}) {
  return (
    <div className="dsc-graph-toolbar" style={{ marginBottom: 0 }}>
      <button type="button" className="linkish" onClick={() => onZoom(zoom * 1.15)}>
        +
      </button>
      <button type="button" className="linkish" onClick={() => onZoom(zoom / 1.15)}>
        −
      </button>
      <button type="button" className="linkish" onClick={onReset}>
        Reset
      </button>
      <span className="text-muted" style={{ fontSize: 10 }}>
        {Math.round(zoom * 100)}%
      </span>
    </div>
  );
}