function rangerBaseUrl() {
  const raw =
    String(process.env.RANGER_GATEWAY_URL ?? process.env.RANGER_REST_URL ?? "").trim();
  if (!raw) return null;
  let base = raw.replace(/\/$/, "");
  if (base.endsWith("/ranger")) base = `${base}/service`;
  if (!base.endsWith("/service")) {
    if (!base.includes("/ranger")) base = `${base}/service`;
  }
  return base;
}

export function rangerApiConfigured() {
  const base = rangerBaseUrl();
  const user = String(process.env.RANGER_USER ?? "").trim();
  const pass = String(process.env.RANGER_PASS ?? process.env.RANGER_PASSWORD ?? "").trim();
  return Boolean(base && user && pass);
}

function basicAuthHeader() {
  const user = String(process.env.RANGER_USER ?? "").trim();
  const pass = String(process.env.RANGER_PASS ?? process.env.RANGER_PASSWORD ?? "").trim();
  const token = Buffer.from(`${user}:${pass}`, "utf8").toString("base64");
  return `Basic ${token}`;
}

export function parseNatoAttributesFromRangerRoleNames(roleNames) {
  const names = (roleNames ?? []).map((n) => String(n).trim()).filter(Boolean);
  let natoNationality = null;
  let natoClearanceLevel = null;
  const rangerRoles = [];
  for (const name of names) {
    rangerRoles.push(name);
    if (name.startsWith("natoNationality.")) {
      natoNationality = name.slice("natoNationality.".length).toUpperCase();
    } else if (name.startsWith("natoClearanceLevel.")) {
      natoClearanceLevel = name.slice("natoClearanceLevel.".length);
    }
  }
  return { rangerRoles, natoNationality, natoClearanceLevel };
}

function normalizeRoleList(payload) {
  if (!payload) return [];
  if (Array.isArray(payload)) {
    return payload.map((r) => (typeof r === "string" ? r : r?.name)).filter(Boolean);
  }
  if (Array.isArray(payload.roles)) {
    return payload.roles.map((r) => r?.name).filter(Boolean);
  }
  if (Array.isArray(payload.vXStrings)) {
    return payload.vXStrings;
  }
  return [];
}

export async function fetchRangerRolesForUser(userName) {
  const base = rangerBaseUrl();
  if (!base) {
    return { configured: false, ok: false, error: "RANGER_GATEWAY_URL not set" };
  }
  if (!rangerApiConfigured()) {
    return { configured: true, ok: false, error: "RANGER_USER / RANGER_PASS not set" };
  }
  const encoded = encodeURIComponent(String(userName).trim());
  const url = `${base}/public/v2/api/roles/user/${encoded}`;
  const verifySsl = String(process.env.RANGER_VERIFY_SSL ?? "true").toLowerCase();
  const controller = new AbortController();
  const timeout = Number(process.env.RANGER_HTTP_TIMEOUT_MS || 15000);
  const timer = setTimeout(() => controller.abort(), timeout);
  try {
    const res = await fetch(url, {
      method: "GET",
      headers: {
        Accept: "application/json",
        Authorization: basicAuthHeader(),
      },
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
        configured: true,
        ok: false,
        status: res.status,
        error: json?.msgDesc || json?.message || text || `HTTP ${res.status}`,
        gateway: base,
      };
    }
    const roleNames = normalizeRoleList(json);
    const parsed = parseNatoAttributesFromRangerRoleNames(roleNames);
    return {
      configured: true,
      ok: true,
      gateway: base,
      userName: String(userName).trim(),
      roleNames,
      ...parsed,
    };
  } catch (err) {
    return { configured: true, ok: false, error: String(err.message || err), gateway: base };
  } finally {
    clearTimeout(timer);
  }
}