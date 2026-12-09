/**
 * Talk-to-your-Data: resolve NL → KDM mapping plan, compare KG vs Trino evidence SQL.
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { buildSemanticaKgGraph, getKgSqlQuery, listKgSqlQueries } from "./agent-kg.js";
import { loadOntologyBundle } from "./agent-ttyd-ontology-config.js";
import { enrichMappingPlan, parseQuerySlots } from "./agent-ttyd-compose-sql.js";
import { scoreKdmFromNatoGlossary } from "./agent-ttyd-nato-glossary.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = process.env.TRITON_REPO_ROOT
  ? path.resolve(process.env.TRITON_REPO_ROOT)
  : path.resolve(__dirname, "..", "..");
const KDM_FILE = path.join(REPO_ROOT, "cai-workbench", "next-best-action", "data", "kdm_defense_classes.json");

function readKdm() {
  if (!fs.existsSync(KDM_FILE)) {
    return { version: "missing", classes: [], golden_examples: [], thresholds: {} };
  }
  return JSON.parse(fs.readFileSync(KDM_FILE, "utf8"));
}

function norm(s) {
  return String(s ?? "")
    .toLowerCase()
    .normalize("NFKD")
    .replace(/\p{M}/gu, "");
}

/** Score golden example by keyword overlap. */
export function resolveGoldenExample(text) {
  const kdm = readKdm();
  const hay = norm(text);
  let best = null;
  let bestScore = 0;
  for (const ex of kdm.golden_examples || []) {
    let score = 0;
    for (const p of ex.prompts || []) {
      if (hay.includes(norm(p))) score += 2;
    }
    if (ex.id && hay.includes(norm(ex.id))) score += 3;
    for (const c of ex.classes || []) {
      if (hay.includes(norm(c))) score += 1;
    }
    if (/\bcontainerschiff|\bcontainer\b|\bcontainership/.test(hay)) {
      if (ex.id?.includes("container")) score += 12;
      if (ex.id === "gq_civilian_near_harbour") score -= 4;
    }
    if (/\b(world monitor|worldmonitor|osint|länderrisiko|country risk)\b|chokepoint|seeenge\b/.test(hay)) {
      if (ex.id?.startsWith("gq_wm_")) score += 10;
    }
    if (/\bsanktion/.test(hay) && /\bostsee|baltic|polen|estland|schweden|länder/i.test(hay)) {
      if (ex.id === "gq_wm_sanctions_baltic_lage") score += 12;
    }
    if (/\bpipeline|ostsee.?pipeline|nord stream|baltic connector/i.test(hay) && /\bchokepoint|suez|hormuz|risiko/i.test(hay)) {
      if (ex.id === "gq_wm_chokepoint_pipeline_context") score += 12;
    }
    if (score > bestScore) {
      bestScore = score;
      best = ex;
    }
  }
  if (!best || bestScore < 2) {
    return { ok: false, error: "No golden example matched (score < 2)", score: bestScore };
  }
  return { ok: true, example: best, score: bestScore };
}

/** When no golden example matches, score KDM classes + NL slots (ontology-first path). */
export function resolveByOntologyClasses(text) {
  const bundle = loadOntologyBundle();
  const kdm = bundle.kdm.classes?.length ? bundle.kdm : readKdm();
  const hay = norm(text);
  const slots = parseQuerySlots(text, bundle.thresholds);
  const scored = [];

  for (const cls of kdm.classes || []) {
    let score = 0;
    const label = norm(cls.label || "");
    const id = norm(cls.class_id || "");
    if (label && hay.includes(label.replace(/\s+/g, " "))) score += 3;
    if (id && hay.includes(id.toLowerCase())) score += 2;
    for (const hint of cls.filter_hints || []) {
      if (hay.includes(norm(hint))) score += 1;
    }
    if (score > 0) scored.push({ class_id: cls.class_id, score });
  }

  if (slots.harbour_name || /\bhafen\b|\bport\b|\bnahe\b|\blichung\b|\bvicinity\b/.test(hay)) {
    scored.push({ class_id: "PortFacility", score: 4 });
    scored.push({ class_id: "AISTrackReport", score: 3 });
    scored.push({ class_id: "MaritimePlatform", score: 3 });
  }
  if (slots.lagebild) scored.push({ class_id: "SituationPictureEntry", score: 5 });
  if (slots.gps_jamming) scored.push({ class_id: "GPSElectronicWarfareIndicator", score: 5 });
  if (slots.area_violation) {
    scored.push({ class_id: "AreaViolationEvent", score: 4 });
    scored.push({ class_id: "SurveillanceArea", score: 2 });
  }
  if (/\buberwachungsgebiet|\bbeobachtungsgebiet/.test(hay)) {
    scored.push({ class_id: "SurveillanceArea", score: 5 });
    if (/\bverletz/.test(hay)) scored.push({ class_id: "AreaViolationEvent", score: 5 });
  }
  if (slots.sanctioned) scored.push({ class_id: "SanctionedMaritimePlatform", score: 5 });

  if (/\bjc3iedm\b|\bdiso\b|stanag\s*5525/.test(hay)) {
    scored.push({ class_id: "NavalUnit", score: 4 });
    scored.push({ class_id: "FormattedTacticalMessage", score: 2 });
  }
  if (/\btrack-?area\b/.test(hay)) scored.push({ class_id: "AISTrackReport", score: 6 });
  if (/\breporting-?data\b/.test(hay)) scored.push({ class_id: "FormattedTacticalMessage", score: 6 });
  if (/\bcontrol-?feature\b/.test(hay)) {
    scored.push({ class_id: "SurveillanceArea", score: 6 });
    scored.push({ class_id: "AreaViolationEvent", score: 3 });
  }
  if (/\bmateriel\b/.test(hay) && !slots.sanctioned) {
    scored.push({ class_id: "MaritimePlatform", score: 4 });
  }
  if (/\bunit\b/.test(hay) && (/\bjc3\b|\bdiso\b|jc3iedm|naval/.test(hay) || slots.naval_unit_query)) {
    scored.push({ class_id: "NavalUnit", score: 7 });
  }

  const navalHay =
    /\bfregatte\b|\bkorvette\b|\bfgs\b|\bdeutsche\s+marine\b|\bmarine\b.*\bschiff\b/.test(hay);
  const positionHay = /\bwo\b.*\bbefindet\b|\bbefindet\s+sich\b|\bposition\b|\bstandort\b/.test(hay);
  if (navalHay || slots.unit_search || (positionHay && slots.naval_unit_query)) {
    scored.push({ class_id: "NavalUnit", score: 6 });
    scored.push({ class_id: "AISTrackReport", score: 3 });
    scored.push({ class_id: "PlatformStatusReport", score: 2 });
  }

  const glossaryHit = scoreKdmFromNatoGlossary(text);
  for (const g of glossaryHit.class_scores || []) {
    scored.push({ class_id: g.class_id, score: g.score });
  }

  const byClass = new Map();
  for (const s of scored) {
    byClass.set(s.class_id, Math.max(byClass.get(s.class_id) ?? 0, s.score));
  }
  const classIds = [...byClass.entries()]
    .filter(([, sc]) => sc >= 2)
    .sort((a, b) => b[1] - a[1])
    .map(([c]) => c);

  if (classIds.length === 0) {
    return { ok: false, error: "No ontology class matched", score: 0, slots };
  }

  const example = {
    id: "dynamic_ontology_intent",
    classes: classIds,
    kg_query_id: null,
    description_de: `Dynamisches Mapping (${classIds.join(", ")})${slots.harbour_name ? ` · Hafen ${slots.harbour_name}` : ""}${slots.unit_search ? ` · Einheit ${slots.unit_search}` : ""}${glossaryHit.matched_terms?.[0] ? ` · NATO: ${glossaryHit.matched_terms[0].label}` : ""}`,
    prompts: [],
    dynamic: true,
    nato_glossary: glossaryHit.matched_terms?.slice(0, 3),
  };
  return {
    ok: true,
    example,
    score: classIds.length + 3,
    slots,
    source: "ontology_class_scoring",
    nato_glossary: glossaryHit,
  };
}

/** Golden example first, else ontology class scoring for dynamic SQL. */
export function resolveOntologyIntent(text) {
  const golden = resolveGoldenExample(text);
  if (golden.ok) return { ...golden, source: "golden_example" };
  const ont = resolveByOntologyClasses(text);
  if (ont.ok) return ont;
  return golden.ok ? golden : ont;
}

export function buildMappingPlan(example, options = {}) {
  const kdm = readKdm();
  const byId = new Map((kdm.classes || []).map((c) => [c.class_id, c]));
  const classes = (example.classes || []).map((id) => byId.get(id)).filter(Boolean);
  const tables = new Set();
  const views = new Set();
  for (const c of classes) {
    if (c.primary_table) tables.add(c.primary_table);
    if (c.primary_view) views.add(c.primary_view);
    for (const t of c.primary_tables || []) tables.add(t);
    if (c.position_via?.table) tables.add(c.position_via.table);
    if (c.preferred_view) views.add(c.preferred_view);
  }
  const base = {
    schema: "triton-mapping-plan/1",
    example_id: example.id,
    description_de: example.description_de,
    kdm_classes: example.classes,
    warehouse: kdm.warehouse ?? { catalog: "iceberg", schema: "defense" },
    tables: [...tables],
    views: [...views],
    kg_query_id: example.kg_query_id,
    thresholds: kdm.thresholds,
    class_details: classes.map((c) => ({
      class_id: c.class_id,
      primary_table: c.primary_table ?? null,
      primary_view: c.primary_view ?? null,
      note: c.note ?? c.position_via?.note ?? null,
    })),
  };

  if (options.text || example.dynamic) {
    const bundle = loadOntologyBundle();
    const slots = options.slots || parseQuerySlots(options.text ?? "", bundle.thresholds);
    return enrichMappingPlan(base, example.classes, slots, bundle);
  }
  return base;
}

const KDM_TO_ENTITY = {
  SanctionedMaritimePlatform: "SanctionedVessel",
  AISTrackReport: "AISObservation",
  MaritimePlatform: "MaritimeUnit",
  NavalUnit: "MaritimeUnit",
  GPSElectronicWarfareIndicator: "MaritimeAnomaly",
  SituationPictureEntry: "SituationPicture",
  VesselAnomalyEvent: "MaritimeAnomaly",
  AreaViolationEvent: "RestrictedOperatingArea",
  FormattedTacticalMessage: "SituationPicture",
  PortFacility: "SituationPicture",
  SituationAwarenessSummary: "SituationPicture",
};

const KDM_TO_CONCEPT = {
  GPSElectronicWarfareIndicator: "gps_jammer",
  AreaViolationEvent: "ais_pipeline_blackout",
  VesselAnomalyEvent: "ais_pipeline_blackout",
};

/** Tables the Semantica KG links to given KDM class ids. */
export function kgTablesForClasses(classIds) {
  const g = buildSemanticaKgGraph().graph;
  const nodes = g?.nodes ?? [];
  const edges = g?.edges ?? [];
  const entityIds = new Set();
  for (const cid of classIds) {
    const entLabel = KDM_TO_ENTITY[cid] ?? cid;
    for (const n of nodes) {
      if (n.kind === "SemanticEntity" && (n.label === entLabel || norm(n.label) === norm(entLabel))) {
        entityIds.add(n.id);
      }
    }
  }
  const conceptIds = new Set();
  for (const cid of classIds) {
    const concept = KDM_TO_CONCEPT[cid];
    if (concept) conceptIds.add(`concept:${concept}`);
  }
  const tables = new Set();
  for (const e of edges) {
    if (entityIds.has(e.from) || conceptIds.has(e.from)) {
      const to = nodes.find((n) => n.id === e.to);
      if (to?.table) tables.add(to.table);
    }
  }
  return [...tables];
}

export function compareKgVsPlan(mappingPlan, kgTables) {
  const planTables = new Set([...mappingPlan.tables, ...mappingPlan.views]);
  const kgSet = new Set(kgTables);
  const inBoth = [...planTables].filter((t) => kgSet.has(t));
  const planOnly = [...planTables].filter((t) => !kgSet.has(t));
  const kgOnly = [...kgSet].filter((t) => !planTables.has(t));
  return {
    consistent: planOnly.length === 0 || inBoth.length >= Math.min(planTables.size, 1),
    overlap_count: inBoth.length,
    tables_in_both: inBoth,
    tables_plan_only: planOnly,
    tables_kg_only: kgOnly,
  };
}

export function listTtydCatalog() {
  const kdm = readKdm();
  const sql = listKgSqlQueries();
  const goldenIds = new Set((kdm.golden_examples || []).map((e) => e.kg_query_id));
  return {
    ok: true,
    kdm_version: kdm.version,
    namespace: kdm.namespace,
    class_count: (kdm.classes || []).length,
    golden_examples: kdm.golden_examples,
    sql_queries: (sql.queries || []).filter((q) => goldenIds.has(q.id) || q.id.startsWith("ttyd_")),
  };
}

export async function runTtydE2e({ text, exampleId, queryWarehouse }) {
  const kdm = readKdm();
  let example = null;
  if (exampleId) {
    example = (kdm.golden_examples || []).find((e) => e.id === exampleId);
    if (!example) return { ok: false, error: `Unknown example_id: ${exampleId}` };
  } else if (text) {
    const resolved = resolveGoldenExample(text);
    if (!resolved.ok) return resolved;
    example = resolved.example;
  } else {
    return { ok: false, error: "Provide text or example_id" };
  }

  const mappingPlan = buildMappingPlan(example);
  const kgTables = kgTablesForClasses(example.classes || []);
  const compare = compareKgVsPlan(mappingPlan, kgTables);

  const resolved = getKgSqlQuery(example.kg_query_id);
  if (!resolved.ok) {
    return { ok: false, error: resolved.error, mapping_plan: mappingPlan, kg_compare: compare };
  }

  const sqlResult = await queryWarehouse(resolved.sql);

  return {
    ok: true,
    example_id: example.id,
    user_text: text ?? null,
    mapping_plan: mappingPlan,
    kg: {
      graph_schema: "triton-semantica-kg/1",
      tables_from_entity_edges: kgTables,
    },
    kg_compare: compare,
    sql: {
      query_id: example.kg_query_id,
      label: resolved.query.label,
      sql: resolved.sql,
      source: sqlResult.source,
      ok: sqlResult.ok,
      row_count: sqlResult.rows?.length ?? 0,
      columns: sqlResult.columns,
      rows: (sqlResult.rows ?? []).slice(0, 15),
      error: sqlResult.error ?? null,
    },
    synthesis: {
      summary_de: sqlResult.ok
        ? `${example.description_de}: ${sqlResult.rows?.length ?? 0} Zeilen (${sqlResult.source}). KG↔Plan overlap: ${compare.overlap_count}.`
        : `${example.description_de}: SQL fehlgeschlagen (${sqlResult.error ?? "unknown"}). Mapping plan weiterhin gültig.`,
      gaps: compare.tables_plan_only.length
        ? [`KG graph missing edges for: ${compare.tables_plan_only.join(", ")}`]
        : [],
    },
  };
}