import type { KgGraphNodeKind } from "./semantica-kg-graph";

export const KG_TYPE_LABELS: Record<string, string> = {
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

export const KG_NODE_COLORS: Record<string, { fill: string; stroke: string }> = {
  OntologyClass: { fill: "#3949ab", stroke: "#9fa8da" },
  ExternalOntology: { fill: "#3949ab", stroke: "#9fa8da" },
  IncidentConcept: { fill: "#3949ab", stroke: "#9fa8da" },
  SemanticEntity: { fill: "#00838f", stroke: "#4dd0e1" },
  DatabaseTable: { fill: "#f57c00", stroke: "#ffb020" },
  TrinoTable: { fill: "#f57c00", stroke: "#ffb020" },
  JC3IEDMClass: { fill: "#6a1b9a", stroke: "#ce93d8" },
  KdmDefenseClass: { fill: "#1565c0", stroke: "#64b5f6" },
  RulebookRef: { fill: "#455a64", stroke: "#90a4ae" },
  default: { fill: "#233242", stroke: "#7a8ca1" },
};

export function nodeColors(type: KgGraphNodeKind) {
  return KG_NODE_COLORS[type] ?? KG_NODE_COLORS.default;
}

export function edgeStroke(relation: string, active: boolean) {
  if (active) return { stroke: "#ffb020", width: 2.8, opacity: 1, dash: "" };
  if (relation === "mapsTo" || relation === "mapsToPhysicalTable" || relation === "evidenceIn") {
    return { stroke: "#ffb020", width: 1.4, opacity: 0.75, dash: "" };
  }
  if (relation === "subClassOf" || relation === "definedIn") {
    return { stroke: "#9575cd", width: 1, opacity: 0.45, dash: "" };
  }
  if (relation === "evidence" || relation === "hasLatestTrack") {
    return { stroke: "#26c6da", width: 1.2, opacity: 0.65, dash: "4 3" };
  }
  if (relation === "alignedWithJC3IEDM" || relation === "groundedIn") {
    return { stroke: "#64b5f6", width: 1.3, opacity: 0.7, dash: "" };
  }
  return { stroke: "#5f6f81", width: 1.2, opacity: 0.55, dash: "" };
}

export const KG_LEGEND_TYPES = [
  "IncidentConcept",
  "SemanticEntity",
  "TrinoTable",
  "JC3IEDMClass",
  "KdmDefenseClass",
  "ExternalOntology",
  "RulebookRef",
] as const;