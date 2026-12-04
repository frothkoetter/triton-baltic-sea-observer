/**
 * NATO terminology (AAP-06 + NATOTerm catalog metadata) → KDM scoring — vocabulary only.
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = process.env.TRITON_REPO_ROOT
  ? path.resolve(process.env.TRITON_REPO_ROOT)
  : path.resolve(__dirname, "..", "..");

const ONTOLOGY_DIR = path.join(REPO_ROOT, "cdw-analyse", "ontology");
const GLOSSARY_FILE = path.join(ONTOLOGY_DIR, "nato_aap06_glossary.json");
const CATALOG_FILE = path.join(ONTOLOGY_DIR, "nato_terminology_catalog.json");

function norm(s) {
  return String(s ?? "")
    .toLowerCase()
    .normalize("NFKD")
    .replace(/\p{M}/gu, "");
}

let _glossaryCache = null;
let _catalogCache = null;

export function loadNatoAap06Glossary() {
  if (_glossaryCache) return _glossaryCache;
  if (!fs.existsSync(GLOSSARY_FILE)) {
    _glossaryCache = { version: "missing", categories: [], abbreviations: [] };
    return _glossaryCache;
  }
  _glossaryCache = JSON.parse(fs.readFileSync(GLOSSARY_FILE, "utf8"));
  return _glossaryCache;
}

export function loadNatoTerminologyCatalog() {
  if (_catalogCache) return _catalogCache;
  if (!fs.existsSync(CATALOG_FILE)) {
    _catalogCache = { version: "missing", catalogs: [], publications: [], domain_terms: [] };
    return _catalogCache;
  }
  _catalogCache = JSON.parse(fs.readFileSync(CATALOG_FILE, "utf8"));
  return _catalogCache;
}

function scoreTermTokens(hay, term, categoryLabel, matchedTerms, scored) {
  let termScore = 0;
  const tokens = [norm(term.id), norm(term.label), ...(term.aliases || []).map(norm)].filter(Boolean);
  for (const t of tokens) {
    if (t.length < 2) continue;
    if (hay.includes(t)) termScore += t.length >= 6 ? 3 : 2;
  }
  if (termScore === 0) return;
  matchedTerms.push({
    term_id: term.id,
    label: term.label,
    score: termScore,
    category: categoryLabel,
    publication_id: term.publication_id,
  });
  for (const cid of term.kdm_classes || []) {
    scored.set(cid, Math.max(scored.get(cid) ?? 0, termScore));
  }
}

/** Score KDM classes from NATO glossary term / abbreviation overlap in user text. */
export function scoreKdmFromNatoGlossary(text) {
  const glossary = loadNatoAap06Glossary();
  const catalog = loadNatoTerminologyCatalog();
  const hay = norm(text);
  const scored = new Map();
  const matchedTerms = [];

  const abbrByToken = new Map();
  for (const row of glossary.abbreviations || []) {
    abbrByToken.set(norm(row.abbr), row.term_id);
  }

  for (const cat of glossary.categories || []) {
    for (const term of cat.terms || []) {
      let termScore = 0;
      const tokens = [
        norm(term.id),
        norm(term.label),
        ...(term.aliases || []).map(norm),
      ].filter(Boolean);

      for (const t of tokens) {
        if (t.length < 2) continue;
        if (hay.includes(t)) termScore += t.length >= 6 ? 3 : 2;
      }

      const abbrHits = (glossary.abbreviations || []).filter(
        (a) => a.term_id === term.id && hay.includes(norm(a.abbr)),
      );
      if (abbrHits.length) termScore += 4;

      if (termScore === 0) continue;
      matchedTerms.push({ term_id: term.id, label: term.label, score: termScore, category: cat.label });

      for (const cid of term.kdm_classes || []) {
        scored.set(cid, Math.max(scored.get(cid) ?? 0, termScore));
      }
    }
  }

  // Standalone abbreviations (word boundary-ish): ROE, GEOINT, …
  for (const [abbr, termId] of abbrByToken) {
    if (abbr.length < 2) continue;
    const re = new RegExp(`\\b${abbr.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}\\b`);
    if (!re.test(hay) && !hay.includes(abbr)) continue;
    const term = (glossary.categories || [])
      .flatMap((c) => c.terms || [])
      .find((t) => t.id === termId);
    if (!term) continue;
    for (const cid of term.kdm_classes || []) {
      scored.set(cid, Math.max(scored.get(cid) ?? 0, 4));
    }
  }

  for (const term of catalog.domain_terms || []) {
    scoreTermTokens(hay, term, term.publication_id || "domain", matchedTerms, scored);
  }

  for (const row of catalog.aap15_abbreviations || []) {
    const abbr = norm(row.abbr);
    if (abbr.length < 2) continue;
    const re = new RegExp(`\\b${abbr.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}\\b`);
    if (!re.test(hay) && !hay.includes(abbr)) continue;
    if (row.maps_term_id) {
      const aap06 = (glossary.categories || [])
        .flatMap((c) => c.terms || [])
        .find((t) => t.id === row.maps_term_id);
      if (aap06) {
        for (const cid of aap06.kdm_classes || []) {
          scored.set(cid, Math.max(scored.get(cid) ?? 0, 3));
        }
      }
    }
    matchedTerms.push({
      term_id: row.abbr,
      label: `${row.abbr} (${row.expansion})`,
      score: 3,
      category: "AAP-15",
      publication_id: row.publication_id,
    });
  }

  return {
    class_scores: [...scored.entries()].map(([class_id, score]) => ({ class_id, score })),
    matched_terms: matchedTerms.sort((a, b) => b.score - a.score).slice(0, 10),
    glossary_version: glossary.version,
    catalog_version: catalog.version,
    source: glossary.source?.publication,
    terminology_catalog: catalog.catalogs?.map((c) => c.id),
  };
}

export function listTerminologyCatalog() {
  const c = loadNatoTerminologyCatalog();
  return {
    version: c.version,
    usage: c.usage,
    catalogs: c.catalogs || [],
    publications: c.publications || [],
    domain_term_count: (c.domain_terms || []).length,
    aap15_abbreviation_count: (c.aap15_abbreviations || []).length,
    domain_terms: (c.domain_terms || []).map((t) => ({
      id: t.id,
      label: t.label,
      publication_id: t.publication_id,
      kdm_classes: t.kdm_classes || [],
    })),
  };
}

export function listGlossarySummary() {
  const g = loadNatoAap06Glossary();
  const terms = (g.categories || []).flatMap((c) =>
    (c.terms || []).map((t) => ({
      id: t.id,
      label: t.label,
      category: c.label,
      kdm_classes: t.kdm_classes || [],
    })),
  );
  const catalog = loadNatoTerminologyCatalog();
  return {
    version: g.version,
    source: g.source,
    term_count: terms.length,
    abbreviation_count: (g.abbreviations || []).length,
    terms: terms.slice(0, 100),
    natoterm_catalog: {
      version: catalog.version,
      catalogs: (catalog.catalogs || []).map((x) => ({ id: x.id, label: x.label })),
      publication_count: (catalog.publications || []).length,
    },
  };
}