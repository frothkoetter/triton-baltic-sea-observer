/** Normalize `/api/agents/kg-graph` and TTYD `graph_viz` for shared SVG rendering. */

export type KgGraphNodeKind =
  | "IncidentConcept"
  | "SemanticEntity"
  | "TrinoTable"
  | "RulebookRef"
  | "JC3IEDMClass"
  | "KdmDefenseClass"
  | "ExternalOntology"
  | string;

export type KgVizEntity = {
  id: string;
  label: string;
  type: KgGraphNodeKind;
  metadata?: Record<string, unknown>;
};

export type KgVizRelationship = {
  id?: string;
  source: string;
  target: string;
  label: string;
  metadata?: Record<string, unknown>;
};

export type KgVizModel = {
  ok: boolean;
  entities: KgVizEntity[];
  relationships: KgVizRelationship[];
  highlighted_node_ids?: string[];
  highlighted_edge_ids?: string[];
  highlight_path?: string[];
};

export type SemanticaKgApiNode = {
  id: string;
  kind: string;
  label: string;
  iri?: string;
  table?: string;
  role?: string;
  jc3iedm_id?: string;
  kdm_class?: string;
};

export type SemanticaKgApiEdge = {
  from: string;
  to: string;
  relation: string;
};

export type SemanticaKgApiGraph = {
  nodes?: SemanticaKgApiNode[];
  edges?: SemanticaKgApiEdge[];
  ontology_version?: string;
  namespace?: string;
};

export function normalizeSemanticaKgGraph(graph: SemanticaKgApiGraph | null | undefined): KgVizModel {
  const nodes = graph?.nodes ?? [];
  const edges = graph?.edges ?? [];
  return {
    ok: nodes.length > 0,
    entities: nodes.map((n) => ({
      id: n.id,
      label: n.label,
      type: n.kind,
      metadata: {
        iri: n.iri,
        table_name: n.table,
        role: n.role,
        jc3iedm_id: n.jc3iedm_id,
        kdm_class: n.kdm_class,
      },
    })),
    relationships: edges.map((e, i) => ({
      id: `${e.from}|${e.relation}|${e.to}|${i}`,
      source: e.from,
      target: e.to,
      label: e.relation,
    })),
  };
}

export function normalizeTtydGraphViz(
  graph:
    | {
        ok?: boolean;
        entities?: {
          id: string;
          label: string;
          type: string;
          metadata?: Record<string, unknown>;
        }[];
        relationships?: { id?: string; source: string; target: string; label: string }[];
        highlighted_node_ids?: string[];
        highlighted_edge_ids?: string[];
        highlight_path?: string[];
      }
    | null
    | undefined
): KgVizModel | null {
  if (!graph?.ok || !graph.entities?.length) return null;
  return {
    ok: true,
    entities: graph.entities.map((e) => ({
      id: e.id,
      label: e.label,
      type: e.type,
      metadata: e.metadata,
    })),
    relationships: (graph.relationships ?? []).map((r) => ({
      id: r.id,
      source: r.source,
      target: r.target,
      label: r.label,
    })),
    highlighted_node_ids: graph.highlighted_node_ids,
    highlighted_edge_ids: graph.highlighted_edge_ids,
    highlight_path: graph.highlight_path,
  };
}