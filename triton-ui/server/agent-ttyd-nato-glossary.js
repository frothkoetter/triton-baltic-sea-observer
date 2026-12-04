/**
 * AAP-06 NATO glossary → KDM class scoring (vocabulary layer, no free-form SQL).
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = process.env.TRITON_REPO_ROOT
  ? path.resolve(process.env.TRITON_REPO_ROOT)
  : path.resolve(__dirname, "..", "..");

const GLOSSARY_FILE = path.join(
  REPO_ROOT,
  "cdw-analyse",
  "ontology",
  "nato_aap06_glossary.json",
);

function norm(s) {
  return String(s ?? "")
    .toLowerCase()
    .normalize("NFKD")
    .replace(/\p{M}/gu, "");
}

let _cache = null;

export function loadNatoAap06Glossary() {
  if (_cache) return _cache;
  if (!fs.existsSync(GLOSSARY_FILE)) {
    _cache = { version: "missing", categories: [], abbreviations: [] };
    return _cache;
  }
  _cache = JSON.parse(fs.readFileSync(GLOSSARY_FILE, "utf8"));
  return _cache;
}

/** Score KDM classes from NATO glossary term / abbreviation overlap in user text. */
export function scoreKdmFromNatoGlossary(text) {
  const glossary = loadNatoAap06Glossary();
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

  return {
    class_scores: [...scored.entries()].map(([class_id, score]) => ({ class_id, score })),
    matched_terms: matchedTerms.sort((a, b) => b.score - a.score).slice(0, 8),
    glossary_version: glossary.version,
    source: glossary.source?.publication,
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
  return {
    version: g.version,
    source: g.source,
    term_count: terms.length,
    abbreviation_count: (g.abbreviations || []).length,
    terms: terms.slice(0, 100),
  };
}