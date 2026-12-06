import assert from "node:assert/strict";
import test from "node:test";
import { getDcsUserContext } from "./dcs-user-context.js";

const keys = [
  "TRINO_USER",
  "DCS_NATO_NATIONALITY",
  "DCS_NATO_CLEARANCE_LEVEL",
  "DCS_PERSONA_LABEL",
];
const snap = Object.fromEntries(keys.map((k) => [k, process.env[k]]));

test.afterEach(() => {
  for (const k of keys) {
    if (snap[k] === undefined) delete process.env[k];
    else process.env[k] = snap[k];
  }
});

test("env override wins over bindings", () => {
  process.env.TRINO_USER = "deu_nc";
  process.env.DCS_NATO_NATIONALITY = "SWE";
  process.env.DCS_NATO_CLEARANCE_LEVEL = "3";
  const ctx = getDcsUserContext();
  assert.equal(ctx.source, "env");
  assert.equal(ctx.natoNationality, "SWE");
  assert.equal(ctx.natoClearanceLevel, "3");
  assert.equal(ctx.clearanceLabel, "GEHEIM (NATO SECRET)");
});

test("bindings map deu_analyst persona", () => {
  delete process.env.DCS_NATO_NATIONALITY;
  delete process.env.DCS_NATO_CLEARANCE_LEVEL;
  process.env.TRINO_USER = "deu_analyst";
  const ctx = getDcsUserContext();
  assert.equal(ctx.source, "bindings");
  assert.equal(ctx.natoNationality, "DEU");
  assert.equal(ctx.natoClearanceLevel, "3");
  assert.deepEqual(ctx.rangerRoles, ["natoNationality.DEU", "natoClearanceLevel.3"]);
});