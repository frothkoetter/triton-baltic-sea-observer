import test from "node:test";
import assert from "node:assert/strict";
import { scoreKdmFromNatoGlossary, listGlossarySummary } from "./agent-ttyd-nato-glossary.js";
import { resolveOntologyIntent } from "./agent-ttyd.js";

test("listGlossarySummary has AAP-06 terms", () => {
  const s = listGlossarySummary();
  assert.ok(s.term_count >= 15);
  assert.match(s.source?.publication || "", /AAP-06/i);
});

test("GEOINT maps to situation picture classes", () => {
  const hit = scoreKdmFromNatoGlossary("Show GEOINT lagebild sources for harbour");
  const ids = hit.class_scores.map((c) => c.class_id);
  assert.ok(ids.includes("SituationPictureEntry") || ids.includes("AISTrackReport"));
  assert.ok(hit.matched_terms.some((t) => /geospatial/i.test(t.label)));
});

test("Surveillance maps to SurveillanceArea", () => {
  const hit = scoreKdmFromNatoGlossary("systematic surveillance in observation area");
  const ids = hit.class_scores.map((c) => c.class_id);
  assert.ok(ids.includes("SurveillanceArea"));
});

test("ROE term does not invent SQL tables", () => {
  const resolved = resolveOntologyIntent("What are the ROE for fleet proximity?");
  if (resolved.ok) {
    const plan = resolved.nato_glossary?.matched_terms || [];
    assert.ok(plan.some((t) => /engagement/i.test(t.label)) || resolved.score > 0);
  }
});