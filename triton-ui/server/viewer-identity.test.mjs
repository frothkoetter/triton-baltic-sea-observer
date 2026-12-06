import assert from "node:assert/strict";
import test from "node:test";
import {
  effectiveWorkloadUser,
  remoteUserFromRequest,
  viewerIdentityMismatchWarning,
} from "./viewer-identity.js";

const envSnap = {
  TRINO_USER: process.env.TRINO_USER,
  DCS_RANGER_USER: process.env.DCS_RANGER_USER,
  TRINO_SESSION_USER: process.env.TRINO_SESSION_USER,
};

test.afterEach(() => {
  for (const [k, v] of Object.entries(envSnap)) {
    if (v === undefined) delete process.env[k];
    else process.env[k] = v;
  }
});

test("TRINO_USER from env is workload identity even when REMOTE-USER is set", () => {
  process.env.TRINO_USER = "frothkoetter";
  delete process.env.DCS_RANGER_USER;
  const req = { headers: { "remote-user": "other_user" } };
  assert.equal(effectiveWorkloadUser(req), "frothkoetter");
});

test("DCS_RANGER_USER overrides TRINO_USER", () => {
  process.env.TRINO_USER = "frothkoetter";
  process.env.DCS_RANGER_USER = "deu_analyst";
  assert.equal(effectiveWorkloadUser(null), "deu_analyst");
});

test("mismatch warning when CML header differs from TRINO_USER", () => {
  const w = viewerIdentityMismatchWarning("frothkoetter", "cdswadmin");
  assert.match(w, /frothkoetter/);
  assert.equal(viewerIdentityMismatchWarning("frothkoetter", "frothkoetter"), null);
});

test("remoteUserFromRequest reads header", () => {
  const req = { headers: { "REMOTE-USER": "frothkoetter" } };
  assert.equal(remoteUserFromRequest(req), "frothkoetter");
});