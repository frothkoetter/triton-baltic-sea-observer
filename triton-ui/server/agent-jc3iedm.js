/**
 * JC3IEDM (DISO / STANAG 5525) — class index + Triton KDM bridge for agents and TTYD.
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = process.env.TRITON_REPO_ROOT
  ? path.resolve(process.env.TRITON_REPO_ROOT)
  : path.resolve(__dirname, "..", "..");
const ONTOLOGY_DIR = path.join(REPO_ROOT, "cdw-analyse", "ontology");
const INDEX_FILE = path.join(ONTOLOGY_DIR, "data", "jc3iedm_class_index.json");
const STATS_FILE = path.join(ONTOLOGY_DIR, "data", "jc3iedm_stats.json");
const BRIDGE_FILE = path.join(ONTOLOGY_DIR, "jc3iedm_triton_bridge.yaml");
const PHYSICAL_MAP_FILE = path.join(ONTOLOGY_DIR, "data", "jc3iedm_triton_physical_map.json");
const OWL_FILE = path.join(ONTOLOGY_DIR, "diso", "information-exchange", "JC3IEDM.owl");

let _indexCache = null;
let _bridgeCache = null;
let _physicalMapCache = null;

function readJsonSafe(file) {
  try {
    return JSON.parse(fs.readFileSync(file, "utf8"));
  } catch {
    return null;
  }
}

function parseBridgeYaml(text) {
  const mappings = [];
  let current = null;
  for (const line of text.split("\n")) {
    const m = line.match(/^\s*-\s*triton_class:\s*(.+)$/);
    if (m) {
      if (current) mappings.push(current);
      current = { triton_class: m[1].trim() };
      continue;
    }
    const j = line.match(/^\s*jc3iedm_class:\s*(.+)$/);
    if (j && current) {
      if (!current.jc3iedm_class) current.jc3iedm_class = j[1].trim();
      else current.jc3iedm_class_secondary = j[1].trim();
    }
  }
  if (current) mappings.push(current);
  return mappings;
}

export function getJc3iedmIndex() {
  if (_indexCache) return _indexCache;
  const raw = readJsonSafe(INDEX_FILE);
  if (!raw?.classes) return { ok: false, error: "jc3iedm_class_index.json missing — run build_jc3iedm_index.py" };
  _indexCache = raw;
  return { ok: true, ...raw };
}

export function getJc3iedmBridge() {
  if (_bridgeCache) return _bridgeCache;
  if (!fs.existsSync(BRIDGE_FILE)) return { mappings: [] };
  _bridgeCache = { mappings: parseBridgeYaml(fs.readFileSync(BRIDGE_FILE, "utf8")) };
  return _bridgeCache;
}

export function getJc3iedmPhysicalMap() {
  if (_physicalMapCache) return _physicalMapCache;
  const raw = readJsonSafe(PHYSICAL_MAP_FILE);
  if (!raw?.by_jc3iedm_class) {
    return {
      ok: false,
      error: "jc3iedm_triton_physical_map.json missing — run build_jc3iedm_physical_map.py",
    };
  }
  _physicalMapCache = { ok: true, ...raw };
  return _physicalMapCache;
}

function physicalSummaryForClass(classId) {
  const map = getJc3iedmPhysicalMap();
  if (!map.ok) return null;
  const row = map.by_jc3iedm_class?.[classId];
  if (!row) return null;
  const tables = (row.tables || []).map((t) => ({
    table: t.table,
    qualified: t.qualified,
    column_count: t.columns?.length ?? 0,
    columns: (t.columns || []).map((c) => c.column),
  }));
  return {
    triton_class: row.triton_class ?? null,
    mapping_kind: row.mapping_kind,
    tables,
  };
}

export function lookupJc3iedmPhysicalMap({ jc3_class, triton_class } = {}) {
  const map = getJc3iedmPhysicalMap();
  if (!map.ok) return map;
  if (jc3_class) {
    const row = map.by_jc3iedm_class?.[String(jc3_class).trim()];
    return row
      ? { ok: true, match: row }
      : { ok: true, match: null, jc3iedm_class: jc3_class };
  }
  if (triton_class) {
    const matches = (map.class_mappings || []).filter((m) => m.triton_class === triton_class);
    return { ok: true, matches };
  }
  return {
    ok: true,
    warehouse: map.warehouse,
    class_mapping_count: map.class_mapping_count,
    class_mappings: map.class_mappings,
    by_jc3iedm_class: map.by_jc3iedm_class,
  };
}

export function getJc3iedmSummary() {
  const stats = readJsonSafe(STATS_FILE);
  const index = getJc3iedmIndex();
  const bridge = getJc3iedmBridge();
  const physical = getJc3iedmPhysicalMap();
  return {
    ok: Boolean(index.ok && stats),
    class_count: stats?.class_count ?? index.classes?.length ?? 0,
    bridge_mappings: bridge.mappings?.length ?? 0,
    physical_map_classes: physical.ok ? Object.keys(physical.by_jc3iedm_class || {}).length : 0,
    ontology_iri: stats?.ontology_iri,
    source: stats?.source,
    owl_present: fs.existsSync(OWL_FILE),
    owl_path: path.relative(REPO_ROOT, OWL_FILE),
    triton_ns: "https://w3id.org/triton/baltic-sea-observer/defense#",
  };
}

export function searchJc3iedmClasses(query, { limit = 40 } = {}) {
  const index = getJc3iedmIndex();
  if (!index.ok) return { ok: false, error: index.error, matches: [] };
  const q = String(query ?? "").trim().toLowerCase();
  const cap = Math.min(200, Math.max(1, Number(limit) || 40));
  const classes = index.classes ?? [];
  const scored = [];
  for (const c of classes) {
    if (!q) {
      scored.push([0, c]);
      continue;
    }
    const id = c.id.toLowerCase();
    const label = String(c.label ?? "").toLowerCase();
    const comment = String(c.comment ?? "").toLowerCase();
    let score = 0;
    if (id === q) score = 100;
    else if (id.startsWith(q)) score = 80;
    else if (id.includes(q)) score = 60;
    else if (label.includes(q)) score = 40;
    else if (comment.includes(q)) score = 20;
    if (score > 0) scored.push([score, c]);
  }
  scored.sort((a, b) => b[0] - a[0] || a[1].id.localeCompare(b[1].id));
  const matches = (q ? scored : classes.map((c) => [0, c]))
    .slice(0, cap)
    .map(([, c]) => {
      const phys = physicalSummaryForClass(c.id);
      return phys ? { ...c, physical: phys } : c;
    });
  return { ok: true, query: q, count: matches.length, matches };
}

/** Nodes/edges for Semantica kg-graph (bridge + hierarchy snippet). */
export function buildJc3iedmKgSlice({ maxBridgeNodes = 64 } = {}) {
  const index = getJc3iedmIndex();
  const bridge = getJc3iedmBridge();
  if (!index.ok) return { nodes: [], edges: [] };

  const byId = new Map((index.classes ?? []).map((c) => [c.id, c]));
  const nodes = [];
  const edges = [];
  const seen = new Set();

  const jc3OntologyId = "ontology:jc3iedm";
  nodes.push({
    id: jc3OntologyId,
    kind: "ExternalOntology",
    label: "JC3IEDM 3.0 (DISO)",
    iri: index.stats?.ontology_iri,
  });

  function addJc3Class(classId, source = "jc3iedm_bridge") {
    if (!classId || seen.has(classId)) return;
    const meta = byId.get(classId);
    if (!meta) return;
    seen.add(classId);
    const nid = `jc3:${classId}`;
    nodes.push({
      id: nid,
      kind: "JC3IEDMClass",
      label: meta.label || classId,
      iri: meta.iri,
      jc3iedm_id: classId,
      source,
    });
    edges.push({ from: nid, to: jc3OntologyId, relation: "definedIn" });
    if (meta.parent_id && byId.has(meta.parent_id)) {
      const pid = `jc3:${meta.parent_id}`;
      if (!seen.has(meta.parent_id) && seen.size < maxBridgeNodes) {
        addJc3Class(meta.parent_id, "jc3iedm_parent");
      }
      if (seen.has(meta.parent_id)) {
        edges.push({ from: nid, to: pid, relation: "subClassOf" });
      }
    }
  }

  for (const row of bridge.mappings ?? []) {
    const tritonId = `concept:${row.triton_class}`;
    for (const jc3 of [row.jc3iedm_class, row.jc3iedm_class_secondary].filter(Boolean)) {
      addJc3Class(jc3);
      const jc3Node = `jc3:${jc3}`;
      if (seen.has(jc3)) {
        edges.push({
          from: tritonId,
          to: jc3Node,
          relation: "alignedWithJC3IEDM",
        });
      }
    }
  }

  return { nodes, edges, class_count: index.stats?.class_count ?? index.classes?.length ?? 0 };
}

export function invalidateJc3iedmCache() {
  _indexCache = null;
  _bridgeCache = null;
  _physicalMapCache = null;
}