import assert from "node:assert/strict";
import test from "node:test";
import {
  createTrinoSession,
  destroyTrinoSession,
  formatTrinoSessionCookie,
  getTrinoSessionCreds,
  getTrinoSessionUser,
} from "./trino-session.js";

test("trino session cookie roundtrip", () => {
  const token = createTrinoSession("lab-user", "lab-pass");
  assert.match(token, /\./);
  const cookie = formatTrinoSessionCookie(token);
  assert.match(cookie, /HttpOnly/);
  const req = { headers: { cookie: cookie.split(";")[0] } };
  const creds = getTrinoSessionCreds(req);
  assert.equal(creds?.user, "lab-user");
  assert.equal(creds?.password, "lab-pass");
  assert.equal(getTrinoSessionUser(req), "lab-user");
  destroyTrinoSession(token);
  assert.equal(getTrinoSessionCreds(req), null);
});