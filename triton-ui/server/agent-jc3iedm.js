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
const KDM_FILE = path.join(REPO_ROOT, "cai-workbench", "next-best-action", "data", "kdm_defense_classes.json");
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
    const sec = line.match(/^\s*jc3iedm_class_secondary:\s*(.+)$/);
    if (sec && current) current.jc3iedm_class_secondary = sec[1].trim();
  }
  if (current) mappings.push(current);
  return mappings;
}

export function getJc3iedmIndex() {
  if (_indexCache) {
    return _indexCache.ok === true ? _indexCache : { ok: true, ..._indexCache };
  }
  const raw = readJsonSafe(INDEX_FILE);
  if (!raw?.classes) {
    return { ok: false, error: "jc3iedm_class_index.json missing — run build_jc3iedm_index.py" };
  }
  _indexCache = { ok: true, ...raw };
  return _indexCache;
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

function bridgedJc3ClassIds() {
  const ids = new Set();
  for (const row of getJc3iedmBridge().mappings ?? []) {
    for (const jc3 of [row.jc3iedm_class, row.jc3iedm_class_secondary].filter(Boolean)) {
      ids.add(jc3);
    }
  }
  return ids;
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

function scoreJc3ClassMatch(c, q, bridged) {
  const id = c.id.toLowerCase();
  const label = String(c.label ?? "").toLowerCase();
  const comment = String(c.comment ?? "").toLowerCase();
  let score = 0;
  if (id === q) score = 100;
  else if (id.startsWith(q)) score = 80;
  else if (id.includes(q)) score = 60;
  else if (label === q) score = 55;
  else if (label.includes(q)) score = 40;
  else if (q.length >= 5 && comment.includes(q)) score = 20;
  else if (q.length >= 3) {
    const re = new RegExp(`\\b${q.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}\\b`, "i");
    if (re.test(comment) || re.test(label)) score = 25;
  }
  if (score > 0 && bridged.has(c.id)) score += 8;
  if (score > 0 && physicalSummaryForClass(c.id)) score += 4;
  return score;
}

export function searchJc3iedmClasses(query, { limit = 40 } = {}) {
  const index = getJc3iedmIndex();
  if (!index.ok) return { ok: false, error: index.error, matches: [] };
  const q = String(query ?? "").trim().toLowerCase();
  const cap = Math.min(200, Math.max(1, Number(limit) || 40));
  const classes = index.classes ?? [];
  const bridged = bridgedJc3ClassIds();
  const scored = [];

  if (!q) {
    const preferred = classes.filter((c) => bridged.has(c.id));
    const rest = classes.filter((c) => !bridged.has(c.id));
    for (const c of [...preferred, ...rest]) scored.push([bridged.has(c.id) ? 1 : 0, c]);
    scored.sort((a, b) => b[0] - a[0] || a[1].id.localeCompare(b[1].id));
  } else {
    for (const c of classes) {
      const score = scoreJc3ClassMatch(c, q, bridged);
      if (score > 0) scored.push([score, c]);
    }
    scored.sort((a, b) => b[0] - a[0] || a[1].id.localeCompare(b[1].id));
  }

  const matches = scored.slice(0, cap).map(([, c]) => {
    const phys = physicalSummaryForClass(c.id);
    return phys ? { ...c, physical: phys } : c;
  });
  return { ok: true, query: q, count: matches.length, matches };
}

/** Nodes/edges for Semantica kg-graph (bridge + hierarchy snippet). */
export function buildJc3iedmKgSlice({ maxParentNodes = 48, existingNodeIds = null } = {}) {
  const index = getJc3iedmIndex();
  const bridge = getJc3iedmBridge();
  const stats = readJsonSafe(STATS_FILE);
  const physical = getJc3iedmPhysicalMap();
  if (!index.ok) return { nodes: [], edges: [], class_count: 0 };

  const kdmDoc = fs.existsSync(KDM_FILE) ? readJsonSafe(KDM_FILE) : { classes: [] };
  const kdmById = Object.fromEntries((kdmDoc.classes ?? []).map((c) => [c.class_id, c]));

  const byId = new Map((index.classes ?? []).map((c) => [c.id, c]));
  const nodes = [];
  const edges = [];
  const seenJc3 = new Set();
  const nodeIds = existingNodeIds ?? new Set();

  function ensureNode(node) {
    if (nodeIds.has(node.id)) return false;
    nodes.push(node);
    nodeIds.add(node.id);
    return true;
  }

  const jc3OntologyId = "ontology:jc3iedm";
  ensureNode({
    id: jc3OntologyId,
    kind: "ExternalOntology",
    label: "JC3IEDM 3.0 (DISO)",
    iri: stats?.ontology_iri,
  });

  function addJc3Class(classId, source = "jc3iedm_bridge") {
    if (!classId || seenJc3.has(classId)) return;
    const meta = byId.get(classId);
    if (!meta) return;
    seenJc3.add(classId);
    const nid = `jc3:${classId}`;
    ensureNode({
      id: nid,
      kind: "JC3IEDMClass",
      label: meta.label || classId,
      iri: meta.iri,
      jc3iedm_id: classId,
      source,
    });
    edges.push({ from: nid, to: jc3OntologyId, relation: "definedIn" });
  }

  function addParentChain(classId, budgetLeft) {
    let current = byId.get(classId);
    let hops = budgetLeft;
    while (current?.parent_id && hops > 0 && byId.has(current.parent_id)) {
      const parentId = current.parent_id;
      if (!seenJc3.has(parentId)) {
        addJc3Class(parentId, "jc3iedm_parent");
        hops -= 1;
      }
      const nid = `jc3:${classId}`;
      const pid = `jc3:${parentId}`;
      if (seenJc3.has(classId) && seenJc3.has(parentId)) {
        edges.push({ from: nid, to: pid, relation: "subClassOf" });
      }
      classId = parentId;
      current = byId.get(classId);
    }
  }

  const bridgeJc3Ids = new Set();
  for (const row of bridge.mappings ?? []) {
    for (const jc3 of [row.jc3iedm_class, row.jc3iedm_class_secondary].filter(Boolean)) {
      bridgeJc3Ids.add(jc3);
    }
  }

  for (const jc3 of bridgeJc3Ids) addJc3Class(jc3, "jc3iedm_bridge");
  for (const jc3 of bridgeJc3Ids) addParentChain(jc3, maxParentNodes);

  for (const row of bridge.mappings ?? []) {
    const kdmId = `kdm:${row.triton_class}`;
    const kdmMeta = kdmById[row.triton_class];
    ensureNode({
      id: kdmId,
      kind: "KdmDefenseClass",
      label: kdmMeta?.label ?? row.triton_class,
      kdm_class: row.triton_class,
    });

    for (const jc3 of [row.jc3iedm_class, row.jc3iedm_class_secondary].filter(Boolean)) {
      const jc3Node = `jc3:${jc3}`;
      if (seenJc3.has(jc3)) {
        edges.push({ from: kdmId, to: jc3Node, relation: "alignedWithJC3IEDM" });
      }

      if (physical.ok) {
        const phys =
          physical.by_jc3iedm_class?.[jc3] ??
          (row.jc3iedm_class === jc3 ? physical.class_mappings?.find((m) => m.jc3iedm_class === jc3) : null);
        for (const tb of phys?.tables ?? []) {
          const tableId = `table:${tb.table}`;
          if (!nodeIds.has(tableId)) {
            ensureNode({
              id: tableId,
              kind: "TrinoTable",
              label: tb.qualified ?? `defense.${tb.table}`,
              table: tb.table,
              role: "jc3iedm_physical",
            });
          }
          edges.push({ from: kdmId, to: tableId, relation: "groundedIn" });
        }
      }
    }
  }

  return {
    nodes,
    edges,
    class_count: stats?.class_count ?? index.classes?.length ?? 0,
    bridge_class_nodes: seenJc3.size,
  };
}

export function invalidateJc3iedmCache() {
  _indexCache = null;
  _bridgeCache = null;
  _physicalMapCache = null;
}