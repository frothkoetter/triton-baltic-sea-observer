import http from "node:http";
import https from "node:https";
import { URL } from "node:url";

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

export function rangerSslVerifyEnabled() {
  const verify = String(process.env.RANGER_VERIFY_SSL ?? "true").toLowerCase();
  return !["0", "false", "no"].includes(verify);
}

function httpGet(urlStr, headers, { rejectUnauthorized, signal }) {
  return new Promise((resolve, reject) => {
    const u = new URL(urlStr);
    const lib = u.protocol === "https:" ? https : http;
    /** @type {import('node:http').ClientRequest | undefined} */
    let req;
    const onAbort = () => {
      req?.destroy(new Error("The operation was aborted"));
    };
    req = lib.request(
      {
        hostname: u.hostname,
        port: u.port || (u.protocol === "https:" ? 443 : 80),
        path: `${u.pathname}${u.search}`,
        method: "GET",
        headers,
        rejectUnauthorized,
      },
      (res) => {
        let text = "";
        res.on("data", (chunk) => {
          text += chunk.toString();
        });
        res.on("end", () => {
          resolve({ ok: res.statusCode >= 200 && res.statusCode < 300, status: res.statusCode, text });
        });
      }
    );
    req.on("error", reject);
    if (signal) {
      if (signal.aborted) onAbort();
      else signal.addEventListener("abort", onAbort, { once: true });
    }
    req.end();
  });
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
  const controller = new AbortController();
  const timeout = Number(process.env.RANGER_HTTP_TIMEOUT_MS || 15000);
  const timer = setTimeout(() => controller.abort(), timeout);
  try {
    const res = await httpGet(
      url,
      {
        Accept: "application/json",
        Authorization: basicAuthHeader(),
      },
      {
        rejectUnauthorized: rangerSslVerifyEnabled(),
        signal: controller.signal,
      }
    );
    const text = res.text;
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch {
      json = { raw: text };
    }
    if (!res.ok || res.status >= 400) {
      const errText = json?.msgDesc || json?.message || text || `HTTP ${res.status}`;
      return {
        configured: true,
        ok: false,
        status: res.status,
        error: errText,
        gateway: base,
        requestUrl: url,
        troubleshooting: rangerTroubleshootingHint(res.status, errText),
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
      requestUrl: url,
    };
  } catch (err) {
    const msg = String(err.message || err);
    return {
      configured: true,
      ok: false,
      error: msg,
      gateway: base,
      requestUrl: url,
      troubleshooting: rangerTroubleshootingHint(null, msg),
    };
  } finally {
    clearTimeout(timer);
  }
}

function rangerTroubleshootingHint(status, message) {
  const m = String(message || "").toLowerCase();
  const hints = [];
  if (m.includes("fetch failed") || m.includes("certificate") || m.includes("tls")) {
    hints.push(
      "TLS/Netzwerk: RANGER_GATEWAY_URL vom CML-Pod erreichbar? Lab: RANGER_VERIFY_SSL=false und Application neu starten."
    );
  }
  if (status === 401 || status === 403 || m.includes("unauthorized")) {
    hints.push("RANGER_USER / RANGER_PASS prüfen (Knox Basic Auth).");
  }
  if (status === 404) {
    hints.push(
      "Gateway-URL: …/cdp-proxy-api/ranger/service — nicht nur Ranger-UI-Port 6080 ohne Knox."
    );
  }
  if (m.includes("abort") || m.includes("timeout")) {
    hints.push("Timeout — RANGER_HTTP_TIMEOUT_MS erhöhen oder Egress zum Data Hub.");
  }
  return hints.length ? hints.join(" ") : null;
}