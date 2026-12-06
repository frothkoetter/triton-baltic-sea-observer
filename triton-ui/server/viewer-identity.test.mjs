import assert from "node:assert/strict";
import test from "node:test";
import {
  effectiveWorkloadUser,
  remoteUserFromRequest,
  trinoImpersonationEnabled,
} from "./viewer-identity.js";

const envSnap = {
  TRINO_USER: process.env.TRINO_USER,
  TRINO_IMPERSONATION: process.env.TRINO_IMPERSONATION,
  TRINO_SESSION_USER: process.env.TRINO_SESSION_USER,
};

test.afterEach(() => {
  for (const [k, v] of Object.entries(envSnap)) {
    if (v === undefined) delete process.env[k];
    else process.env[k] = v;
  }
});

test("REMOTE-USER wins over TRINO_USER when impersonation enabled", () => {
  process.env.TRINO_USER = "srv_trino_proxy";
  process.env.TRINO_IMPERSONATION = "true";
  const req = { headers: { "remote-user": "deu_analyst" } };
  assert.equal(effectiveWorkloadUser(req), "deu_analyst");
  assert.equal(trinoImpersonationEnabled(req), true);
});

test("without impersonation TRINO_USER is session identity", () => {
  delete process.env.TRINO_IMPERSONATION;
  delete process.env.TRINO_SESSION_USER;
  process.env.TRINO_USER = "deu_analyst";
  const req = { headers: {} };
  assert.equal(effectiveWorkloadUser(req), "deu_analyst");
});

test("impersonation flag blocks TRINO_USER fallback when no REMOTE-USER", () => {
  process.env.TRINO_USER = "srv_trino_proxy";
  process.env.TRINO_IMPERSONATION = "true";
  const req = { headers: {} };
  assert.equal(effectiveWorkloadUser(req), null);
});

test("auto-detect impersonation when REMOTE-USER differs from TRINO_USER", () => {
  delete process.env.TRINO_IMPERSONATION;
  process.env.TRINO_USER = "srv_trino_proxy";
  const req = { headers: { "REMOTE-USER": "swe_observer" } };
  assert.equal(trinoImpersonationEnabled(req), true);
  assert.equal(remoteUserFromRequest(req), "swe_observer");
});