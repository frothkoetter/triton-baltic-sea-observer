/**
 * NATO / defense ontology config: KDM + R2RML + business rules (no extra npm deps).
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = process.env.TRITON_REPO_ROOT
  ? path.resolve(process.env.TRITON_REPO_ROOT)
  : path.resolve(__dirname, "..", "..");

const PATHS = {
  kdm: path.join(REPO_ROOT, "cai-workbench", "next-best-action", "data", "kdm_defense_classes.json"),
  trino_mapping: path.join(REPO_ROOT, "cai-workbench", "next-best-action", "data", "baltic_trino_mapping.json"),
  baltic_ontology: path.join(REPO_ROOT, "cai-workbench", "next-best-action", "data", "baltic_ontology.json"),
  baltic_business_rules: path.join(REPO_ROOT, "cai-workbench", "next-best-action", "data", "baltic_business_rules.json"),
  r2rml: path.join(REPO_ROOT, "cdw-analyse", "ontology", "defense_r2rml_db_mapping.yaml"),
  business_rules_yaml: path.join(REPO_ROOT, "cdw-analyse", "ontology", "defense_business_rules.yaml"),
};

/** Substrings for friendly naval units (german_navy_fleet.name / FGS …). */
export const GERMAN_NAVAL_UNIT_NAME_HINTS = [
  "bayern",
  "sachsen",
  "hamburg",
  "hessen",
  "brandenburg",
  "schleswig-holstein",
  "mecklenburg-vorpommern",
  "baden-wurttemberg",
  "baden-württemberg",
  "nordrhein-westfalen",
  "sachsen-anhalt",
  "rheinland-pfalz",
  "braunschweig",
  "magdeburg",
  "erfurt",
  "oldenburg",
  "ludwigshafen",
];

export const HARBOUR_NAME_HINTS = [
  { name: "Kiel", aliases: ["kiel", "hafen kiel"] },
  { name: "Gdańsk", aliases: ["gdansk", "gdansk", "danzig", "gdańsk"] },
  { name: "Rostock", aliases: ["rostock"] },
  { name: "Hamburg", aliases: ["hamburg"] },
  { name: "Greifswald", aliases: ["greifswald", "wiek"] },
  { name: "Bornholm", aliases: ["bornholm"] },
  { name: "Sassnitz", aliases: ["sassnitz"] },
  { name: "Szczecin", aliases: ["szczecin", "stettin"] },
];

function readJsonSafe(p, fallback = {}) {
  if (!fs.existsSync(p)) return fallback;
  return JSON.parse(fs.readFileSync(p, "utf8"));
}

/** Minimal YAML: tables/views map, foreign_keys[], thresholds from business rules */
export function loadR2rmlMapping() {
  const yamlPath = PATHS.r2rml;
  if (!fs.existsSync(yamlPath)) {
    return { tables: {}, views: {}, foreign_keys: [], join_hints: [], preferred_tables: {} };
  }
  const text = fs.readFileSync(yamlPath, "utf8");
  const tables = {};
  const views = {};
  const foreign_keys = [];
  const join_hints = [];
  const preferred_tables = {};
  let section = null;
  let fkBlock = null;
  let hintBlock = null;

  for (const line of text.split("\n")) {
    if (line.startsWith("tables:")) {
      section = "tables";
      continue;
    }
    if (line.startsWith("views:")) {
      section = "views";
      continue;
    }
    if (line.startsWith("preferred_tables:")) {
      section = "preferred";
      continue;
    }
    if (line.startsWith("foreign_keys:")) {
      section = "foreign_keys";
      continue;
    }
    if (line.startsWith("join_hints:")) {
      section = "join_hints";
      continue;
    }
    if (section === "tables" || section === "views") {
      const m = line.match(/^\s{2}([a-z_][a-z0-9_]*):\s*(\S+)/);
      if (m) {
        const target = section === "tables" ? tables : views;
        target[m[1]] = m[2];
      }
    }
    if (section === "preferred") {
      const m = line.match(/^\s{2}([A-Za-z]+):\s*(\S+)/);
      if (m) preferred_tables[m[1]] = m[2];
    }
    if (section === "foreign_keys") {
      if (line.match(/^\s{2}-\s/)) {
        if (fkBlock) foreign_keys.push(fkBlock);
        fkBlock = {};
        continue;
      }
      const m = line.match(/^\s{4}(\w+):\s*(.+)$/);
      if (m && fkBlock) fkBlock[m[1]] = m[2].trim();
    }
    if (section === "join_hints") {
      if (line.match(/^\s{2}-\s/)) {
        if (hintBlock) join_hints.push(hintBlock);
        hintBlock = {};
        continue;
      }
      const m = line.match(/^\s{4}(\w+):\s*(.*)$/);
      if (m && hintBlock) {
        if (m[1] === "classes") {
          hintBlock.classes = m[2].replace(/[\[\]]/g, "").split(",").map((s) => s.trim()).filter(Boolean);
        } else {
          hintBlock[m[1]] = m[2].trim();
        }
      }
    }
    if (section && line.match(/^\w/) && !line.startsWith(" ")) {
      if (section === "foreign_keys" && fkBlock) {
        foreign_keys.push(fkBlock);
        fkBlock = null;
      }
      if (section === "join_hints" && hintBlock) {
        join_hints.push(hintBlock);
        hintBlock = null;
      }
      if (!["tables:", "views:", "foreign_keys:", "join_hints:", "preferred_tables:"].some((h) => line.startsWith(h))) {
        section = null;
      }
    }
  }
  if (fkBlock) foreign_keys.push(fkBlock);
  if (hintBlock) join_hints.push(hintBlock);

  return { tables, views, foreign_keys, join_hints, preferred_tables, path: yamlPath };
}

export function loadDefenseBusinessRulesYaml() {
  const yamlPath = PATHS.business_rules_yaml;
  if (!fs.existsSync(yamlPath)) return { thresholds: {}, object_property_joins: {} };
  const text = fs.readFileSync(yamlPath, "utf8");
  const thresholds = {};
  const object_property_joins = {};
  let section = null;
  let joinKey = null;
  let joinBlock = null;

  for (const line of text.split("\n")) {
    if (line.startsWith("thresholds:")) {
      section = "thresholds";
      continue;
    }
    if (line.startsWith("object_property_joins:")) {
      section = "joins";
      continue;
    }
    if (section === "thresholds") {
      const m = line.match(/^\s{2}([a-z_][a-z0-9_]*):\s*(\d+)/);
      if (m) thresholds[m[1]] = Number(m[2]);
    }
    if (section === "joins") {
      const top = line.match(/^\s{2}([A-Za-z0-9_]+):$/);
      if (top) {
        if (joinKey && joinBlock) object_property_joins[joinKey] = joinBlock;
        joinKey = top[1];
        joinBlock = {};
        continue;
      }
      const m = line.match(/^\s{4}(\w+):\s*(.+)$/);
      if (m && joinBlock) joinBlock[m[1]] = m[2].trim().replace(/^"|"$/g, "");
    }
    if (section && line.match(/^[a-z]/) && !line.startsWith(" ")) {
      if (joinKey && joinBlock) {
        object_property_joins[joinKey] = joinBlock;
        joinKey = null;
        joinBlock = null;
      }
      if (!line.startsWith("thresholds:") && !line.startsWith("object_property_joins:")) section = null;
    }
  }
  if (joinKey && joinBlock) object_property_joins[joinKey] = joinBlock;

  return { thresholds, object_property_joins, path: yamlPath };
}

export function loadOntologyBundle() {
  const kdm = readJsonSafe(PATHS.kdm, { classes: [], golden_examples: [], thresholds: {} });
  const r2rml = loadR2rmlMapping();
  const rulesYaml = loadDefenseBusinessRulesYaml();
  const trino_mapping = readJsonSafe(PATHS.trino_mapping, { semantic_entities: [] });
  const baltic_ontology = readJsonSafe(PATHS.baltic_ontology, { alert_types: {} });
  const baltic_business_rules = readJsonSafe(PATHS.baltic_business_rules, { business_rules: [] });
  const thresholds = { ...(kdm.thresholds || {}), ...(rulesYaml.thresholds || {}) };
  return {
    kdm,
    r2rml,
    rulesYaml,
    trino_mapping,
    baltic_ontology,
    baltic_business_rules,
    thresholds,
    paths: PATHS,
  };
}