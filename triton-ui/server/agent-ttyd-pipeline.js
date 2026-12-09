/**
 * 3-agent TTYD pipeline: Mapper → Analytic → Synthesizer (deterministic orchestrator).
 */

import {
  resolveOntologyIntent,
  buildMappingPlan,
  kgTablesForClasses,
  compareKgVsPlan,
} from "./agent-ttyd.js";
import { getKgSqlQuery } from "./agent-kg.js";
import { semanticMappingForClasses, validateSqlMapping } from "./agent-ontology-schema.js";
import { buildTtydGraphViz, searchSemanticaGraph, semanticaGroundingForClasses } from "./agent-semantica-mcp.js";
import { tryComposeDynamicSql } from "./agent-ttyd-compose-sql.js";
import { validateReadOnlySql } from "./sql-validator.js";
import { sanitizeForJson } from "./json-safe.js";
import { getJc3iedmBridge, lookupJc3iedmPhysicalMap } from "./agent-jc3iedm.js";
import { worldMonitorForTtyd, worldMonitorSynthesizerMarkdown } from "./agent-worldmonitor-mcp.js";

function jc3iedmGroundingMarkdown(classIds) {
  const bridge = getJc3iedmBridge();
  const lines = [];
  const seen = new Set();
  for (const row of bridge.mappings ?? []) {
    if (!classIds?.includes(row.triton_class)) continue;
    for (const jc3 of [row.jc3iedm_class, row.jc3iedm_class_secondary].filter(Boolean)) {
      const key = `${row.triton_class}:${jc3}`;
      if (seen.has(key)) continue;
      seen.add(key);
      const phys = lookupJc3iedmPhysicalMap({ jc3_class: jc3 });
      const match = phys.ok ? phys.match : null;
      const tables = (match?.tables ?? [])
        .map((t) => t.qualified ?? `defense.${t.table}`)
        .join(", ");
      lines.push(
        `- **JC3IEDM \`${jc3}\`** ↔ KDM \`${row.triton_class}\`${tables ? ` → ${tables}` : ""}`
      );
    }
  }
  if (!lines.length) return "";
  return `\n### DISO / JC3IEDM (STANAG 5525)\n\n${lines.join("\n")}\n`;
}

function agentMapper(text, example) {
  const resolved = example ? { ok: true, example, score: 99, source: "injected" } : resolveOntologyIntent(text);
  if (!resolved.ok) {
    return {
      agent: "ontology_mapper",
      ok: false,
      error: resolved.error,
      score: resolved.score ?? 0,
    };
  }
  const ex = resolved.example;
  const mappingPlan = buildMappingPlan(ex, { text, slots: resolved.slots });
  const modeLabel =
    resolved.source === "golden_example"
      ? `Golden Example „${ex.id}“`
      : `Ontologie-Klassen (${resolved.source})`;
  const joinHint =
    mappingPlan.joins?.length ? ` · Joins: ${mappingPlan.joins.map((j) => j.id).join(", ")}` : "";
  return {
    agent: "ontology_mapper",
    ok: true,
    example_id: ex.id,
    golden_example: ex,
    score: resolved.score,
    kdm_classes: ex.classes,
    mapping_plan: mappingPlan,
    warehouse: mappingPlan.warehouse,
    kg_query_id: ex.kg_query_id,
    intent_source: resolved.source,
    reasoning_de: `Frage → ${modeLabel}; Tabellen/Views: ${[...mappingPlan.tables, ...mappingPlan.views].join(", ")}${joinHint}`,
  };
}

async function agentAnalytic(mapperOut, queryWarehouse, userText) {
  if (!mapperOut.ok) return { agent: "sql_executor", ok: false, error: "mapper failed" };

  const preferAllowlisted =
    mapperOut.intent_source === "golden_example" && Boolean(mapperOut.kg_query_id);

  const dynamic = preferAllowlisted
    ? { ok: false, error: "skipped for golden kg_query_id" }
    : tryComposeDynamicSql({
        text: userText,
        mappingPlan: mapperOut.mapping_plan,
        classIds: mapperOut.kdm_classes,
      });

  let sql = null;
  let query_id = mapperOut.kg_query_id;
  let label = null;
  let execution_mode = "allowlisted";

  if (!preferAllowlisted && dynamic.ok && validateReadOnlySql(dynamic.sql).ok) {
    sql = dynamic.sql;
    query_id = dynamic.template_id;
    label = `Dynamic · ${dynamic.template_id}`;
    execution_mode = "dynamic_ontology_sql";
  } else if (mapperOut.kg_query_id) {
    const resolved = getKgSqlQuery(mapperOut.kg_query_id);
    if (!resolved.ok) {
      return {
        agent: "sql_executor",
        ok: false,
        error: resolved.error,
        dynamic_attempt: dynamic.ok ? null : dynamic.error,
      };
    }
    sql = resolved.sql;
    label = resolved.query.label;
  } else {
    return {
      agent: "sql_executor",
      ok: false,
      error: dynamic.error || "No allowlisted query and dynamic SQL did not match",
      dynamic_attempt: dynamic.error ?? null,
    };
  }

  const started = Date.now();
  const sqlResult = await queryWarehouse(sql);
  return {
    agent: "sql_executor",
    ok: sqlResult.ok,
    elapsed_ms: Date.now() - started,
    query_id,
    label,
    sql,
    execution_mode,
    source: sqlResult.source,
    columns: sqlResult.columns,
    row_count: sqlResult.rows?.length ?? 0,
    rows: sanitizeForJson((sqlResult.rows ?? []).slice(0, 20)),
    error: sqlResult.error ?? null,
  };
}

function agentSynthesizer(text, mapperOut, analyticOut, kgCompare) {
  const artifacts = [
    "cai-workbench/next-best-action/data/kdm_defense_classes.json",
    "cai-workbench/next-best-action/data/baltic_trino_mapping.json",
    "cai-workbench/next-best-action/data/baltic_ontology.json",
  ];
  if (!mapperOut.ok) {
    return {
      agent: "answer_synthesizer",
      ok: false,
      summary_de: `Keine Ontologie-Zuordnung für: „${text}“. Nutzen Sie einen der Golden-Prompts oder #agents TTYD-Buttons.`,
      markdown_de: "",
      map_layers: [],
      artifacts,
      gaps: ["intent_unmapped"],
    };
  }
  const rows = analyticOut.row_count ?? 0;
  const src = analyticOut.source ?? "—";
  let md = `## Talk to your Data\n\n**Frage:** ${text}\n\n`;
  md += `**Ontologie:** ${mapperOut.kdm_classes?.join(", ")}\n\n`;
  if (analyticOut.ok) {
    const qRef = analyticOut.query_id ?? mapperOut.kg_query_id ?? "—";
    const mode = analyticOut.execution_mode === "dynamic_ontology_sql" ? "dynamisches Ontologie-SQL" : "allowlisted";
    md += `**Evidence:** ${rows} Zeilen (${src}), ${mode}, \`${qRef}\`.\n\n`;
    if (analyticOut.rows?.length) {
      md += "| Zeile (JSON) |\n|---|\n";
      for (const row of analyticOut.rows.slice(0, 8)) {
        md += `| ${JSON.stringify(row)} |\n`;
      }
    }
  } else {
    md += `**SQL:** fehlgeschlagen — ${analyticOut.error ?? "unknown"}\n`;
  }
  md += jc3iedmGroundingMarkdown(mapperOut.kdm_classes);
  md += worldMonitorSynthesizerMarkdown(mapperOut.worldmonitor);
  md += `\n**KG↔Plan overlap:** ${kgCompare?.overlap_count ?? 0}\n`;
  const gaps = [...(kgCompare?.tables_plan_only ?? []).map((t) => `KG-Kante fehlt: ${t}`)];
  return {
    agent: "answer_synthesizer",
    ok: true,
    summary_de: analyticOut.ok
      ? `${mapperOut.mapping_plan.description_de}: ${rows} Zeilen (${src}).`
      : `Mapping OK, SQL fehlgeschlagen.`,
    markdown_de: md,
    tactical_stub: analyticOut.ok
      ? { dtg: "AUTO", subject: "TTYD EVIDENCE", ref: mapperOut.kg_query_id }
      : null,
    map_layers: analyticOut.ok
      ? [{ layer_id: "ttyd-evidence", query_id: mapperOut.kg_query_id, hint: "Overlay aus SQL-Ergebnis" }]
      : [],
    artifacts,
    gaps,
    nba_hook: mapperOut.example_id?.includes("sanction")
      ? "/nba-hitl#sanctions"
      : mapperOut.example_id === "gq_gps_jamming"
        ? "/lagebild#gps"
        : null,
  };
}

export async function runTtydAsk({ text, queryWarehouse }) {
  const trimmed = String(text ?? "").trim();
  if (!trimmed) return { ok: false, error: "text required" };

  const mapper = agentMapper(trimmed, null);
  const kgTables = mapper.ok ? kgTablesForClasses(mapper.kdm_classes ?? []) : [];
  const kgCompare = mapper.ok
    ? compareKgVsPlan(mapper.mapping_plan, kgTables)
    : { overlap_count: 0, tables_in_both: [], tables_plan_only: [] };

  const ontology_bindings = mapper.ok
    ? semanticMappingForClasses(mapper.kdm_classes)
    : [];
  const semantica_mcp = mapper.ok
    ? semanticaGroundingForClasses(mapper.kdm_classes)
    : null;
  const graph_viz = mapper.ok
    ? buildTtydGraphViz({
        classIds: mapper.kdm_classes,
        ontologyBindings: ontology_bindings,
        kgCompare,
      })
    : null;
  const graph_search = searchSemanticaGraph(trimmed, { limit: 6 });
  const worldmonitor = mapper.ok
    ? await worldMonitorForTtyd(mapper.golden_example)
    : null;
  if (mapper.ok && worldmonitor) {
    mapper.worldmonitor = worldmonitor;
  }
  const analytic = await agentAnalytic(mapper, queryWarehouse, trimmed);
  const sql_validation =
    mapper.ok && analytic.sql
      ? validateSqlMapping(analytic.sql, mapper.mapping_plan)
      : { ok: false, warnings: ["no sql"] };
  const synthesizer = agentSynthesizer(trimmed, mapper, analytic, kgCompare);

  return sanitizeForJson({
    ok: mapper.ok && synthesizer.ok,
    schema: "triton-ttyd-ask/2",
    user_text: trimmed,
    ontology_bindings,
    semantica_mcp,
    worldmonitor,
    graph_viz,
    graph_search,
    sql_validation,
    agents: {
      ontology_mapper: mapper,
      sql_executor: analytic,
      answer_synthesizer: synthesizer,
    },
    kg_compare: kgCompare,
    reply: synthesizer.markdown_de,
    summary_de: synthesizer.summary_de,
  });
}