import { signCdpRequest } from "./cdp-altus-sign.js";

const DEFAULT_IAM_HOST = "iamapi.us-west-1.altus.cloudera.com";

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

/**
 * Resolve CDP IAM snapshot for display. NATO clearance lives in Ranger, not IAM.
 */
export async function fetchCdpIamIdentity(options = {}) {
  if (!cdpIamConfigured()) {
    return { configured: false, ok: false, error: "CDP IAM credentials not configured" };
  }
  const lookupUserId =
    String(options.userId ?? process.env.DCS_CDP_USER_ID ?? "").trim() || null;
  const userRes = await cdpGetUser(lookupUserId);
  if (!userRes.ok) {
    return { configured: true, ok: false, error: userRes.error, status: userRes.status };
  }
  const user = userRes.body?.user ?? userRes.body;
  const userId = user?.userId ?? lookupUserId;
  let groups = [];
  let groupsError = null;
  if (userId) {
    const grpRes = await cdpListGroupsForUser(userId);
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
  return {
    configured: true,
    ok: true,
    endpoint: iamBaseUrl(),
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
    note:
      "CDP IAM liefert Control-Plane-Identität und Gruppen — natoNationality / natoClearanceLevel kommen aus Ranger-Rollen (Data Hub).",
  };
}