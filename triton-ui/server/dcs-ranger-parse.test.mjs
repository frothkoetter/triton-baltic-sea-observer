import assert from "node:assert/strict";
import test from "node:test";
import { buildCanonicalRequestString, signCdpRequest } from "./cdp-altus-sign.js";
import {
  parseNatoAttributesFromRangerRoleNames,
  rangerRolesFromEnvOverride,
} from "./ranger-api-client.js";

test("parseNatoAttributesFromRangerRoleNames", () => {
  const p = parseNatoAttributesFromRangerRoleNames([
    "natoNationality.DEU",
    "natoClearanceLevel.3",
    "some_other_role",
  ]);
  assert.equal(p.natoNationality, "DEU");
  assert.equal(p.natoClearanceLevel, "3");
  assert.deepEqual(p.rangerRoles, [
    "natoNationality.DEU",
    "natoClearanceLevel.3",
    "some_other_role",
  ]);
});

test("rangerRolesFromEnvOverride", () => {
  const prev = process.env.DCS_RANGER_ROLES;
  process.env.DCS_RANGER_ROLES = "natoNationality.DEU,natoClearanceLevel.3";
  try {
    const o = rangerRolesFromEnvOverride();
    assert.equal(o?.natoNationality, "DEU");
    assert.equal(o?.natoClearanceLevel, "3");
  } finally {
    if (prev === undefined) delete process.env.DCS_RANGER_ROLES;
    else process.env.DCS_RANGER_ROLES = prev;
  }
});

test("cdp canonical request string", () => {
  const s = buildCanonicalRequestString(
    "POST",
    "application/json",
    "Tue, 3 Jun 2008 11:05:30 GMT",
    "/iam/getUser",
    "ed25519v1"
  );
  assert.equal(
    s,
    "POST\napplication/json\nTue, 3 Jun 2008 11:05:30 GMT\n/iam/getUser\ned25519v1"
  );
});

test("cdp sign produces x-altus-auth with two segments", () => {
  const seed = Buffer.alloc(32, 7);
  const privateKey = seed.toString("base64");
  const signed = signCdpRequest({
    method: "POST",
    path: "/iam/getUser",
    accessKeyId: "test-access-key",
    privateKeyB64: privateKey,
    altusDate: "Tue, 3 Jun 2008 11:05:30 GMT",
  });
  assert.match(signed.altusAuth, /^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$/);
  assert.equal(signed.altusDate, "Tue, 3 Jun 2008 11:05:30 GMT");
});