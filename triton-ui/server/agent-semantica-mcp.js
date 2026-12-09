/**
 * Bridge to frothkoetter/semantica MCP (ontology load, graph summary, business rules → SQL).
 * Falls back to bundled KG snapshot + YAML when Python semantica is not installed.
 */

import fs from "node:fs";
import path from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = process.env.TRITON_REPO_ROOT
  ? path.resolve(process.env.TRITON_REPO_ROOT)
  : path.resolve(__dirname, "..", "..");

const ONTOLOGY_DIR = path.join(REPO_ROOT, "cdw-analyse", "ontology");
const DEFAULT_PATHS = {
  kg: path.join(ONTOLOGY_DIR, "data", "triton_defense_graph.json"),
  mapping: path.join(ONTOLOGY_DIR, "defense_r2rml_db_mapping.yaml"),
  business_rules: path.join(ONTOLOGY_DIR, "defense_business_rules.yaml"),
  invoke: path.join(ONTOLOGY_DIR, "semantica_mcp_invoke.py"),
};

export function semanticaEnvPaths() {
  return {
    SEMANTICA_KG_PATH: process.env.SEMANTICA_KG_PATH || DEFAULT_PATHS.kg,
    SEMANTICA_MAPPING_CONFIG: process.env.SEMANTICA_MAPPING_CONFIG || DEFAULT_PATHS.mapping,
    SEMANTICA_BUSINESS_RULES: process.env.SEMANTICA_BUSINESS_RULES || DEFAULT_PATHS.business_rules,
    semantica_repo: "https://github.com/frothkoetter/semantica.git",
  };
}

function localName(uri) {
  const s = String(uri || "");
  if (s.includes("#")) return s.split("#").pop();
  return s.split("/").pop();
}

/** Same shape as semantica.mcp_server.kg_snapshot.snapshot_kg_file */
export function snapshotKgFile(kgPath) {
  if (!fs.existsSync(kgPath)) {
    return { graph_ready: false, error: `KG not found: ${kgPath}` };
  }
  const data = JSON.parse(fs.readFileSync(kgPath, "utf8"));
  const nodes = data.nodes || [];
  const typeCounts = {};
  for (const n of nodes) {
    const t = n.type || "entity";
    typeCounts[t] = (typeCounts[t] || 0) + 1;
  }
  const ontologyNodes = nodes.filter((n) => n.type === "OntologyClass");
  const dbTables = nodes.filter((n) => n.type === "DatabaseTable");
  const label = (n) => {
    const p = n.properties || {};
    return p.label || p.content || p.table_name || localName(p.uri || n.id);
  };
  return {
    node_count: nodes.length,
    edge_count: (data.edges || []).length,
    ontology_class_count: typeCounts.OntologyClass || 0,
    database_table_count: typeCounts.DatabaseTable || 0,
    ontology_classes: ontologyNodes.slice(0, 50).map(label),
    database_tables: dbTables.slice(0, 50).map(label),
    graph_ready: nodes.length > 0,
    source: "kg_file_snapshot",
  };
}

function parseSimpleYamlBusinessRules(yamlPath) {
  if (!fs.existsSync(yamlPath)) return null;
  const text = fs.readFileSync(yamlPath, "utf8");
  const sqlHints = [];
  let inHints = false;
  for (const line of text.split("\n")) {
    if (line.startsWith("sql_agent_hints:")) {
      inHints = true;
      continue;
    }
    if (inHints) {
      if (line.match(/^\S/) && !line.startsWith(" ")) break;
      const m = line.match(/^\s+(\w+):\s*(.*)$/);
      if (m) sqlHints.push({ key: m[1], value: m[2].trim() });
    }
  }
  return {
    rules_path: yamlPath,
    rules_path_exists: true,
    sql_agent_hints_parsed: sqlHints,
    source: "yaml_fallback",
  };
}

function invokePythonTool(tool, args = {}) {
  const script = DEFAULT_PATHS.invoke;
  if (!fs.existsSync(script)) {
    return { ok: false, error: "semantica_mcp_invoke.py missing" };
  }
  const paths = semanticaEnvPaths();
  const env = {
    ...process.env,
    SEMANTICA_KG_PATH: paths.SEMANTICA_KG_PATH,
    SEMANTICA_MAPPING_CONFIG: paths.SEMANTICA_MAPPING_CONFIG,
    SEMANTICA_BUSINESS_RULES: paths.SEMANTICA_BUSINESS_RULES,
    SEMANTICA_MCP_DISABLE_ML: process.env.SEMANTICA_MCP_DISABLE_ML || "1",
  };
  const proc = spawnSync("python3", [script, tool, JSON.stringify(args)], {
    encoding: "utf8",
    env,
    timeout: 120_000,
  });
  if (proc.error) return { ok: false, error: proc.error.message, backend: "python" };
  const stdout = (proc.stdout || "").trim();
  if (!stdout) {
    return { ok: false, error: proc.stderr || "empty stdout", backend: "python" };
  }
  try {
    const parsed = JSON.parse(stdout);
    return { ...parsed, backend: "semantica-mcp-python" };
  } catch {
    return { ok: false, error: "invalid json from semantica invoke", raw: stdout.slice(0, 500) };
  }
}

export function getSemanticaGraphSummary() {
  const paths = semanticaEnvPaths();
  const py = invokePythonTool("get_graph_summary", {});
  if (py.node_count != null || py.graph_ready != null) {
    return {
      ok: true,
      ...py,
      paths,
      tool: "get_graph_summary",
    };
  }
  const snapshot = snapshotKgFile(paths.SEMANTICA_KG_PATH);
  const mappingExists = fs.existsSync(paths.SEMANTICA_MAPPING_CONFIG);
  const rulesExists = fs.existsSync(paths.SEMANTICA_BUSINESS_RULES);
  snapshot.graph_ready_for_sql = Boolean(
    snapshot.graph_ready && snapshot.node_count >= 20 && mappingExists && rulesExists
  );
  snapshot.mapping_config_exists = mappingExists;
  snapshot.business_rules_path_exists = rulesExists;
  snapshot.python_fallback_reason = py.error;
  return {
    ok: snapshot.graph_ready,
    ...snapshot,
    paths,
    backend: "node-kg-snapshot",
    tool: "get_graph_summary",
  };
}

export function getSemanticaBusinessRules() {
  const paths = semanticaEnvPaths();
  const py = invokePythonTool("get_business_rules", {});
  if (py.sql_agent_hints || py.rules_path_exists) {
    return { ok: true, ...py, paths, tool: "get_business_rules" };
  }
  const fallback = parseSimpleYamlBusinessRules(paths.SEMANTICA_BUSINESS_RULES);
  return {
    ok: Boolean(fallback),
    ...fallback,
    paths,
    backend: "node-yaml-fallback",
    python_fallback_reason: py.error,
    tool: "get_business_rules",
  };
}

function scoreSearchMatch(node, terms) {
  const props = node.properties || {};
  const haystack = [
    node.id,
    props.uri,
    props.label,
    props.content,
    props.table_name,
    props.schema,
  ]
    .filter(Boolean)
    .join(" ")
    .toLowerCase();
  let score = 0;
  for (const term of terms) {
    if (!term) continue;
    if (haystack.includes(term)) score += term.length > 4 ? 3 : 2;
    if (String(props.label || "").toLowerCase().includes(term)) score += 2;
    if (String(props.table_name || "").toLowerCase().includes(term)) score += 2;
  }
  return score;
}

function fallbackSearchGraph(query, limit = 6) {
  const loaded = readContextGraph();
  if (!loaded.ok) return { ok: false, error: loaded.error, matches: [] };
  const terms = String(query || "")
    .toLowerCase()
    .split(/[^a-z0-9_#]+/i)
    .map((part) => part.trim())
    .filter((part) => part.length >= 3);
  const matches = (loaded.graph.nodes || [])
    .map((node) => ({
      node,
      score: scoreSearchMatch(node, terms),
    }))
    .filter((entry) => entry.score > 0)
    .sort((a, b) => b.score - a.score || String(a.node.id).localeCompare(String(b.node.id)))
    .slice(0, limit)
    .map(({ node, score }) => ({
      id: node.id,
      label: toVizEntity(node).label,
      type: node.type || "Entity",
      score,
      metadata: node.properties || {},
    }));
  return {
    ok: true,
    backend: "node-kg-snapshot",
    query,
    matches,
    tool: "search_graph",
  };
}

export function searchSemanticaGraph(query, { limit = 6 } = {}) {
  const trimmed = String(query || "").trim();
  if (!trimmed) return { ok: false, error: "query required", matches: [] };
  const py = invokePythonTool("search_graph", { query: trimmed, limit });
  if (Array.isArray(py.results) || Array.isArray(py.matches)) {
    const rawMatches = py.matches || py.results || [];
    return {
      ok: true,
      backend: py.backend || "semantica-mcp-python",
      query: trimmed,
      matches: rawMatches.slice(0, limit).map((match) => ({
        id: match.id || match.node_id || match.uri || match.entity_id,
        label: match.label || match.name || localName(match.uri || match.id || match.node_id),
        type: match.type || match.node_type || "Entity",
        score: match.score ?? null,
        metadata: match.properties || match.metadata || {},
      })),
      tool: "search_graph",
    };
  }
  const fallback = fallbackSearchGraph(trimmed, limit);
  return {
    ...fallback,
    python_fallback_reason: py.error,
  };
}

/** Attach Semantica context to TTYD mapper (MCP-style grounding). */
export function semanticaGroundingForClasses(classIds) {
  const summary = getSemanticaGraphSummary();
  const rules = getSemanticaBusinessRules();
  const hints = rules.sql_agent_hints?.summary || rules.sql_agent_hints_parsed?.[0]?.value;
  return {
    schema: "triton-semantica-mcp-bridge/1",
    graph_summary: {
      graph_ready_for_sql: summary.graph_ready_for_sql,
      ontology_class_count: summary.ontology_class_count,
      database_table_count: summary.database_table_count,
      backend: summary.backend,
    },
    sql_agent_hints: hints || null,
    queried_classes: classIds,
    mcp_tools: ["get_graph_summary", "get_business_rules", "map_db_schema_to_ontology"],
    repo: DEFAULT_PATHS.invoke ? "https://github.com/frothkoetter/semantica.git" : null,
  };
}

function readContextGraph() {
  const kgPath = semanticaEnvPaths().SEMANTICA_KG_PATH;
  if (!fs.existsSync(kgPath)) {
    return { ok: false, error: `KG not found: ${kgPath}` };
  }
  const raw = JSON.parse(fs.readFileSync(kgPath, "utf8"));
  return { ok: true, graph: raw };
}

function toVizEntity(node) {
  const props = node.properties || {};
  return {
    id: node.id,
    label: props.label || props.table_name || props.content || localName(props.uri || node.id),
    type: node.type || "Entity",
    metadata: {
      ...props,
      source: props.source,
    },
  };
}

function toVizRelationship(edge) {
  return {
    id: edge.id,
    source: edge.source_id,
    target: edge.target_id,
    label: edge.type,
    metadata: edge.properties || {},
  };
}

function iriForClassId(classId) {
  const g = readContextGraph();
  if (!g.ok) return null;
  const needle = String(classId || "").toLowerCase();
  const match = (g.graph.nodes || []).find((node) => {
    if (node.type !== "OntologyClass") return false;
    const props = node.properties || {};
    return [node.id, props.uri, props.label, props.content].some(
      (value) => String(value || "").toLowerCase().endsWith(needle)
    );
  });
  return match?.id || null;
}

function scoreNode(node) {
  const type = node.type || "Entity";
  if (type === "OntologyClass") return 1;
  if (type === "SemanticEntity") return 2;
  if (type === "DatabaseTable") return 3;
  return 4;
}

export function buildTtydGraphViz({ classIds = [], ontologyBindings = [], kgCompare = null } = {}) {
  const loaded = readContextGraph();
  if (!loaded.ok) {
    return { ok: false, error: loaded.error };
  }

  const graph = loaded.graph;
  const nodes = graph.nodes || [];
  const edges = graph.edges || [];
  const nodeById = new Map(nodes.map((node) => [node.id, node]));
  const outgoing = new Map();
  for (const edge of edges) {
    if (!outgoing.has(edge.source_id)) outgoing.set(edge.source_id, []);
    outgoing.get(edge.source_id).push(edge);
  }

  const classNodeIds = classIds.map(iriForClassId).filter(Boolean);
  const boundTables = new Set((ontologyBindings || []).map((binding) => binding.table).filter(Boolean));
  for (const table of kgCompare?.tables_in_both || []) boundTables.add(table);

  const selectedNodeIds = new Set(classNodeIds);
  const selectedEdgeIds = new Set();
  const highlightedNodeIds = new Set(classNodeIds);
  const highlightedEdgeIds = new Set();
  const highlightPath = [];

  for (const classNodeId of classNodeIds) {
    if (!highlightPath.includes(classNodeId)) highlightPath.push(classNodeId);
    for (const edge of outgoing.get(classNodeId) || []) {
      if (edge.type !== "mapsToPhysicalTable") continue;
      const target = nodeById.get(edge.target_id);
      const tableName = target?.properties?.table_name;
      if (!boundTables.has(tableName)) continue;
      selectedEdgeIds.add(edge.id);
      highlightedEdgeIds.add(edge.id);
      selectedNodeIds.add(edge.target_id);
      highlightedNodeIds.add(edge.target_id);
      if (!highlightPath.includes(edge.target_id)) highlightPath.push(edge.target_id);
    }
  }

  for (const node of nodes) {
    if (node.type !== "SemanticEntity") continue;
    const entityEdges = (outgoing.get(node.id) || []).filter((edge) => {
      if (edge.type !== "mapsToPhysicalTable") return false;
      const target = nodeById.get(edge.target_id);
      return boundTables.has(target?.properties?.table_name);
    });
    if (!entityEdges.length) continue;
    selectedNodeIds.add(node.id);
    highlightedNodeIds.add(node.id);
    if (!highlightPath.includes(node.id)) highlightPath.push(node.id);
    for (const edge of entityEdges) {
      selectedEdgeIds.add(edge.id);
      highlightedEdgeIds.add(edge.id);
      selectedNodeIds.add(edge.target_id);
      highlightedNodeIds.add(edge.target_id);
      if (!highlightPath.includes(edge.target_id)) highlightPath.push(edge.target_id);
    }
  }

  const selectedNodes = [...selectedNodeIds]
    .map((id) => nodeById.get(id))
    .filter(Boolean)
    .sort((a, b) => scoreNode(a) - scoreNode(b) || String(a.id).localeCompare(String(b.id)));
  const selectedEdges = edges.filter((edge) => selectedEdgeIds.has(edge.id));

  return {
    ok: true,
    schema: "triton-ttyd-graph-viz/1",
    scope: "evidence",
    entities: selectedNodes.map(toVizEntity),
    relationships: selectedEdges.map(toVizRelationship),
    highlighted_node_ids: [...highlightedNodeIds],
    highlighted_edge_ids: [...highlightedEdgeIds],
    highlight_path: highlightPath,
  };
}

/** Entire Semantica KG snapshot (`triton_defense_graph.json`) for TTYD overview panel. */
export function buildFullTtydGraphViz() {
  const loaded = readContextGraph();
  if (!loaded.ok) {
    return { ok: false, error: loaded.error };
  }
  const graph = loaded.graph;
  const nodes = graph.nodes || [];
  const edges = graph.edges || [];
  return {
    ok: true,
    schema: "triton-ttyd-graph-viz/1",
    scope: "full",
    graph_id: graph.graph_id ?? null,
    entities: nodes.map(toVizEntity),
    relationships: edges.map(toVizRelationship),
    highlighted_node_ids: [],
    highlighted_edge_ids: [],
    highlight_path: [],
  };
}