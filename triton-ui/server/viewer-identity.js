/**
 * Optional CML transparent auth headers (informational cross-check).
 * MLS / Ranger identity for triton-ui comes from Application env `TRINO_USER`
 * (e.g. frothkoetter), not from a separate system account.
 * @see https://docs.cloudera.com/machine-learning/cloud/applications/topics/ml-securing-applications.html
 */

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
 * Workload user for Ranger bindings/API — `TRINO_USER` on the Application is authoritative.
 */
export function effectiveWorkloadUser(_req) {
  const explicit = String(process.env.DCS_RANGER_USER ?? "").trim();
  if (explicit) return explicit;
  const override = String(process.env.TRINO_SESSION_USER ?? "").trim();
  if (override) return override;
  return String(process.env.TRINO_USER ?? "").trim() || null;
}

export function viewerIdentityMismatchWarning(trinoUser, remoteUser) {
  if (!trinoUser || !remoteUser || trinoUser === remoteUser) return null;
  return (
    `CML REMOTE-USER (${remoteUser}) weicht von TRINO_USER (${trinoUser}) ab — ` +
    "für MLS/Ranger gilt TRINO_USER aus der Application-Env."
  );
}