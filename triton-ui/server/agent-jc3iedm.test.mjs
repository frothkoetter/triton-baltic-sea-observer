import test from "node:test";
import assert from "node:assert/strict";
import {
  buildJc3iedmKgSlice,
  getJc3iedmIndex,
  invalidateJc3iedmCache,
  searchJc3iedmClasses,
} from "./agent-jc3iedm.js";

test("index cache keeps ok:true on repeat reads", () => {
  invalidateJc3iedmCache();
  const first = getJc3iedmIndex();
  assert.equal(first.ok, true);
  const second = getJc3iedmIndex();
  assert.equal(second.ok, true);
  assert.ok(Array.isArray(second.classes));
});

test("search UNIT returns exact match after cached index", () => {
  invalidateJc3iedmCache();
  getJc3iedmIndex();
  const r = searchJc3iedmClasses("UNIT", { limit: 10 });
  assert.equal(r.ok, true);
  assert.equal(r.matches[0]?.id, "UNIT");
});

test("kg slice includes JC3IEDM and KDM nodes", () => {
  invalidateJc3iedmCache();
  const slice = buildJc3iedmKgSlice();
  assert.ok(slice.nodes.some((n) => n.kind === "ExternalOntology"));
  assert.ok(slice.nodes.some((n) => n.id === "jc3:UNIT"));
  assert.ok(slice.nodes.some((n) => n.id === "kdm:NavalUnit"));
  assert.ok(slice.edges.some((e) => e.relation === "alignedWithJC3IEDM"));
});