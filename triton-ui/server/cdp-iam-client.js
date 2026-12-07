import { signCdpRequest } from "./cdp-altus-sign.js";
import { parseNatoAttributesFromRangerRoleNames } from "./ranger-api-client.js";

const DEFAULT_IAM_HOST = "iamapi.us-west-1.altus.cloudera.com";

/** @type {Map<string, { userId: string, crn?: string, at: number }>} */
const workloadUserIdCache = new Map();
const WORKLOAD_CACHE_MS = Number(process.env.DCS_IAM_WORKLOAD_CACHE_MS || 300_000);

async function findIamUserByWorkloadUsername(workloadUsername) {
  const want = String(workloadUsername ?? "").trim().toLowerCase();
  if (!want) return null;
  const cached = workloadUserIdCache.get(want);
  if (cached && Date.now() - cached.at < WORKLOAD_CACHE_MS) {
    return { userId: cached.userId, crn: cached.crn };
  }
  let startingToken;
  for (let page = 0; page < 25; page += 1) {
    const body = { pageSize: 500 };
    if (startingToken) body.startingToken = startingToken;
    const res = await postIam("/iam/listUsers", body);
    if (!res.ok) {
      return { error: res.error, status: res.status };
    }
    const users = res.body?.users ?? [];
    const hit = users.find(
      (u) => String(u.workloadUsername ?? "").trim().toLowerCase() === want
    );
    if (hit?.userId) {
      workloadUserIdCache.set(want, {
        userId: hit.userId,
        crn: hit.crn,
        at: Date.now(),
      });
      return { userId: hit.userId, crn: hit.crn, workloadUsername: hit.workloadUsername };
    }
    startingToken = res.body?.nextToken;
    if (!startingToken) break;
  }
  return { notFound: true };
}

function iamBaseUrl() {
  const explicit = String(process.env.CDP_IAM_ENDPOINT ?? "").trim();
  if (explicit) return explicit.replace(/\/$/, "");
  const region = String(process.env.CDP_REGION ?? "us-west-1").trim();
  return `https://iamapi.${region}.altus.cloudera.com`;
}

export function cdpIamConfigured() {
  return Boolean(
    process.env.CDP_ACCESS_KEY_ID && process.env.CDP_PRIVATE_KEY
  );
}

async function postIam(path, body) {
  const accessKeyId = String(process.env.CDP_ACCESS_KEY_ID ?? "").trim();
  const privateKey = String(process.env.CDP_PRIVATE_KEY ?? "").trim();
  if (!accessKeyId || !privateKey) {
    return { ok: false, error: "CDP_ACCESS_KEY_ID / CDP_PRIVATE_KEY not set" };
  }
  const base = iamBaseUrl();
  const url = `${base}${path.startsWith("/") ? path : `/${path}`}`;
  const parsed = new URL(url);
  const payload = JSON.stringify(body ?? {});
  const signed = signCdpRequest({
    method: "POST",
    path: parsed.pathname,
    accessKeyId,
    privateKeyB64: privateKey,
  });
  const controller = new AbortController();
  const timeout = Number(process.env.CDP_HTTP_TIMEOUT_MS || 15000);
  const timer = setTimeout(() => controller.abort(), timeout);
  try {
    const res = await fetch(url, {
      method: "POST",
      headers: {
        "Content-Type": signed.contentType,
        "x-altus-date": signed.altusDate,
        "x-altus-auth": signed.altusAuth,
      },
      body: payload,
      signal: controller.signal,
    });
    const text = await res.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch {
      json = { raw: text };
    }
    if (!res.ok) {
      return {
        ok: false,
        status: res.status,
        error: json?.message || json?.error || text || `HTTP ${res.status}`,
        body: json,
      };
    }
    return { ok: true, body: json };
  } catch (err) {
    return { ok: false, error: String(err.message || err) };
  } finally {
    clearTimeout(timer);
  }
}

/** Caller identity from the access key (CDP control plane user). */
export async function cdpGetUser(userId) {
  const input = userId ? { userId: String(userId).trim() } : {};
  return postIam("/iam/getUser", input);
}

export async function cdpListGroupsForUser(userId) {
  if (!userId) return { ok: false, error: "userId required" };
  return postIam("/iam/listGroupsForUser", { userId: String(userId).trim() });
}

export async function cdpListGroups(groupCrns) {
  const input = {};
  if (groupCrns?.length) input.groupNames = groupCrns;
  return postIam("/iam/listGroups", input);
}

export async function cdpListUserAssignedRoles(user) {
  const input = {};
  if (user) input.user = String(user).trim();
  return postIam("/iam/listUserAssignedRoles", input);
}

export async function cdpListRoles(pageSize = 100) {
  return postIam("/iam/listRoles", { pageSize });
}

/**
 * CDP IAM — where user roles/groups are assigned (Management Console).
 * Ranger reads synced identity and evaluates policies on Trino.
 */
export async function fetchCdpIamIdentity(options = {}) {
  if (!cdpIamConfigured()) {
    return { configured: false, ok: false, error: "CDP IAM credentials not configured" };
  }
  const explicitUserId =
    String(options.userId ?? process.env.DCS_CDP_USER_ID ?? "").trim() || null;
  const workloadHint = String(options.workloadUsername ?? "").trim() || null;
  let lookupUserId = explicitUserId;
  let lookupMethod = explicitUserId ? "DCS_CDP_USER_ID" : "access_key";
  let workloadLookup = null;

  if (!lookupUserId && workloadHint) {
    workloadLookup = await findIamUserByWorkloadUsername(workloadHint);
    if (workloadLookup?.userId) {
      lookupUserId = workloadLookup.userId;
      lookupMethod = "TRINO_USER_workload";
    }
  }

  const userRes = await cdpGetUser(lookupUserId);
  if (!userRes.ok) {
    return { configured: true, ok: false, error: userRes.error, status: userRes.status };
  }
  const user = userRes.body?.user ?? userRes.body;
  const userId = user?.userId ?? lookupUserId;
  const userKey = user?.crn ?? user?.userId ?? userId;
  let groups = [];
  let groupsError = null;
  if (userKey) {
    const grpRes = await cdpListGroupsForUser(userKey);
    if (grpRes.ok && Array.isArray(grpRes.body?.groupCrns)) {
      const namesRes = await cdpListGroups(grpRes.body.groupCrns);
      if (namesRes.ok && Array.isArray(namesRes.body?.groups)) {
        groups = namesRes.body.groups.map((g) => ({
          name: g.groupName,
          crn: g.crn,
        }));
      } else {
        groups = grpRes.body.groupCrns.map((crn) => ({ name: null, crn }));
        groupsError = namesRes.error ?? "listGroups failed";
      }
    } else {
      groupsError = grpRes.error ?? "listGroupsForUser failed";
    }
  }

  let assignedRoles = [];
  let rolesError = null;
  const rolesRes = await cdpListUserAssignedRoles(userKey);
  if (rolesRes.ok && Array.isArray(rolesRes.body?.roleCrns)) {
    assignedRoles = rolesRes.body.roleCrns.map((crn) => ({ crn, name: null }));
  } else if (userKey) {
    rolesError = rolesRes.error ?? "listUserAssignedRoles failed";
  }

  const roleNameHints = [
    ...assignedRoles.map((r) => r.crn),
    ...groups.map((g) => g.name).filter(Boolean),
  ];
  const parsedNato = parseNatoAttributesFromRangerRoleNames(roleNameHints);
  const hasMlsHints = Boolean(parsedNato.natoNationality || parsedNato.natoClearanceLevel);
  const workloadUsername = user?.workloadUsername ?? null;
  const workloadMismatch =
    workloadHint &&
    workloadUsername &&
    String(workloadUsername).trim().toLowerCase() !== workloadHint.toLowerCase()
      ? { expected: workloadHint, actual: workloadUsername }
      : null;

  return {
    configured: true,
    ok: true,
    endpoint: iamBaseUrl(),
    lookupMethod,
    workloadLookup,
    workloadMismatch,
    mlsFromIam: hasMlsHints,
    iamMlsNote: hasMlsHints
      ? null
      : "CDP-IAM-Rollen (z. B. EnvironmentAdmin, PowerUser) sind Kontroll-Ebene — keine Trino-MLS-Attribute. Nation/Clearance für Row-Filter kommen von Ranger-Rollen natoNationality.* und natoClearanceLevel.* (nach UserSync).",
    user: user
      ? {
          userId: user.userId,
          crn: user.crn,
          email: user.email,
          workloadUsername: user.workloadUsername,
          firstName: user.firstName,
          lastName: user.lastName,
          status: user.status,
          accountAdmin: user.accountAdmin,
        }
      : null,
    groups,
    groupsError,
    assignedRoles,
    rolesError,
    natoFromIamHints: parsedNato,
    note:
      "Rollen und Gruppen werden in der CDP Management Console (IAM) vergeben. " +
      "Apache Ranger synchronisiert die Identität auf den Data Hub und prüft in Row-Level-Policies " +
      "(${{USER.natoNationality}}, ${{USER.natoClearanceLevel}}) bei jeder Trino-Abfrage.",
  };
}