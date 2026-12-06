/**
 * Cloudera AI Application transparent auth: REMOTE-USER / REMOTE-USER-PERM headers.
 * @see https://docs.cloudera.com/machine-learning/cloud/applications/topics/ml-securing-applications.html
 */

import { getRequestSessionUser } from "./request-session-store.js";

export function trinoImpersonationEnabled(req) {
  const flag = String(process.env.TRINO_IMPERSONATION ?? "").trim().toLowerCase();
  if (flag === "1" || flag === "true" || flag === "yes") return true;
  if (String(process.env.TRINO_SESSION_USER ?? "").trim()) return true;
  const auth = String(process.env.TRINO_USER ?? "").trim();
  const remote = req ? remoteUserFromRequest(req) : getRequestSessionUser();
  if (remote && auth && remote !== auth) return true;
  return false;
}

/** HTTP header from CML proxy (case-insensitive). */
export function remoteUserFromRequest(req) {
  if (!req?.headers) return null;
  const raw =
    req.headers["remote-user"] ??
    req.headers["REMOTE-USER"] ??
    req.headers["x-remote-user"] ??
    null;
  const user = String(raw ?? "").trim();
  return user || null;
}

export function remoteUserPermFromRequest(req) {
  if (!req?.headers) return null;
  const raw =
    req.headers["remote-user-perm"] ??
    req.headers["REMOTE-USER-PERM"] ??
    null;
  const perm = String(raw ?? "").trim();
  return perm || null;
}

/**
 * User whose Ranger roles / Trino session apply (impersonation target).
 * When impersonation is on, do not treat TRINO_USER (auth principal) as MLS identity.
 */
export function effectiveWorkloadUser(req) {
  const fromProxy = remoteUserFromRequest(req);
  if (fromProxy) return fromProxy;
  const sessionEnv = String(process.env.TRINO_SESSION_USER ?? "").trim();
  if (sessionEnv) return sessionEnv;
  if (trinoImpersonationEnabled()) return null;
  return String(process.env.TRINO_USER ?? "").trim() || null;
}