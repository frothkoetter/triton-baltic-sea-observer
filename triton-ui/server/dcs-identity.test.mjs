import assert from "node:assert/strict";
import test from "node:test";
import { buildEffectiveLayer } from "./dcs-identity.js";

test("buildEffectiveLayer prefers rangerApi over bindings", () => {
  const effective = buildEffectiveLayer(
    {
      env: null,
      bindings: {
        natoNationality: "DEU",
        natoClearanceLevel: "3",
        rangerRoles: ["natoNationality.DEU", "natoClearanceLevel.3"],
      },
      rangerApi: {
        natoNationality: "NATO",
        natoClearanceLevel: "1",
        rangerRoles: ["natoNationality.NATO", "natoClearanceLevel.1"],
      },
      cdpIam: null,
    },
    { trinoUser: "frothkoetter" }
  );
  assert.equal(effective.source, "rangerApi");
  assert.equal(effective.natoNationality, "NATO");
  assert.equal(effective.natoClearanceLevel, "1");
});