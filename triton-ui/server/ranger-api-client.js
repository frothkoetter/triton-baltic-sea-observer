import http from "node:http";
import https from "node:https";
import net from "node:net";
import { URL } from "node:url";

function formatRangerFetchError(err, timeoutMs) {
  const msg = String(err?.message || err);
  if (/operation was aborted|aborted$/i.test(msg)) {
    return `Ranger-API Timeout nach ${timeoutMs}ms (keine Antwort vom Gateway)`;
  }
  return msg;
}

/** Lab/display when Knox→Ranger from CML is unreachable (comma-separated role names). */
export function rangerRolesFromEnvOverride() {
  const raw = String(process.env.DCS_RANGER_ROLES ?? "").trim();
  if (!raw) return null;
  const roleNames = raw
    .split(/[,;\n]+/)
    .map((s) => s.trim())
    .filter(Boolean);
  if (!roleNames.length) return null;
  const parsed = parseNatoAttributesFromRangerRoleNames(roleNames);
  return { roleNames, ...parsed };
}

function tcpReachabilityProbe(host, port, timeoutMs) {
  return new Promise((resolve) => {
    const started = Date.now();
    const socket = net.connect({ host, port, timeout: timeoutMs });
    const done = (payload) => {
      socket.removeAllListeners();
      try {
        socket.destroy();
      } catch {
        /* ignore */
      }
      resolve({ ...payload, host, port });
    };
    socket.once("connect", () => {
      done({ ok: true, latencyMs: Date.now() - started });
    });
    socket.once("error", (e) => {
      done({ ok: false, error: String(e.message || e), latencyMs: Date.now() - started });
    });
    socket.once("timeout", () => {
      done({
        ok: false,
        error: `TCP-Verbindung Timeout nach ${timeoutMs}ms`,
        latencyMs: Date.now() - started,
      });
    });
  });
}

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

function httpGet(urlStr, headers, { rejectUnauthorized, socketTimeoutMs }) {
  return new Promise((resolve, reject) => {
    const u = new URL(urlStr);
    const lib = u.protocol === "https:" ? https : http;
    const req = lib.request(
      {
        hostname: u.hostname,
        port: u.port || (u.protocol === "https:" ? 443 : 80),
        path: `${u.pathname}${u.search}`,
        method: "GET",
        headers: {
          "User-Agent": "triton-ui-ranger-probe/1",
          Connection: "close",
          ...headers,
        },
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
    if (socketTimeoutMs && socketTimeoutMs > 0) {
      req.setTimeout(socketTimeoutMs, () => {
        req.destroy(
          new Error(`Ranger-API Timeout nach ${socketTimeoutMs}ms (keine Antwort vom Gateway)`)
        );
      });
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

async function fetchRangerRolesOnce(url, base, timeoutMs) {
  try {
    const res = await httpGet(
      url,
      {
        Accept: "application/json",
        Authorization: basicAuthHeader(),
      },
      {
        rejectUnauthorized: rangerSslVerifyEnabled(),
        socketTimeoutMs: timeoutMs,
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
        timeoutMs,
        troubleshooting: rangerTroubleshootingHint(res.status, errText, timeoutMs),
      };
    }
    const roleNames = normalizeRoleList(json);
    const parsed = parseNatoAttributesFromRangerRoleNames(roleNames);
    return {
      configured: true,
      ok: true,
      gateway: base,
      roleNames,
      ...parsed,
      requestUrl: url,
      timeoutMs,
    };
  } catch (err) {
    const msg = formatRangerFetchError(err, timeoutMs);
    return {
      configured: true,
      ok: false,
      error: msg,
      gateway: base,
      requestUrl: url,
      timeoutMs,
      troubleshooting: rangerTroubleshootingHint(null, msg, timeoutMs),
    };
  }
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
  const timeout = Number(process.env.RANGER_HTTP_TIMEOUT_MS || 60_000);
  const retries = Math.min(2, Math.max(0, Number(process.env.RANGER_HTTP_RETRIES ?? 1)));
  let last = null;
  for (let attempt = 0; attempt <= retries; attempt += 1) {
    if (attempt > 0) {
      await new Promise((r) => setTimeout(r, 500));
    }
    last = await fetchRangerRolesOnce(url, base, timeout);
    if (last.ok) {
      return {
        ...last,
        userName: String(userName).trim(),
        attempts: attempt + 1,
      };
    }
    const retryable =
      String(last.error || "")
        .toLowerCase()
        .includes("timeout") ||
      String(last.error || "")
        .toLowerCase()
        .includes("abort");
    if (!retryable || attempt >= retries) break;
  }
  const out = { ...last, userName: String(userName).trim(), attempts: retries + 1 };
  const networkish =
    !out.ok &&
    (String(out.error || "")
      .toLowerCase()
      .includes("timeout") ||
      String(out.error || "")
        .toLowerCase()
        .includes("gateway") ||
      String(out.error || "")
        .toLowerCase()
        .includes("econn") ||
      String(out.error || "")
        .toLowerCase()
        .includes("enotfound") ||
      String(out.error || "")
        .toLowerCase()
        .includes("abort"));
  if (networkish && out.requestUrl) {
    try {
      const u = new URL(out.requestUrl);
      const port = Number(u.port) || (u.protocol === "https:" ? 443 : 80);
      const probeMs = Math.min(15_000, Number(process.env.RANGER_TCP_PROBE_MS || 10_000));
      out.tcpProbe = await tcpReachabilityProbe(u.hostname, port, probeMs);
      if (out.tcpProbe.ok) {
        out.troubleshooting = [
          out.troubleshooting,
          `TCP ${u.hostname}:${port} erreichbar (${out.tcpProbe.latencyMs}ms) — HTTP/Knox/Ranger antwortet aber nicht rechtzeitig; RANGER_HTTP_TIMEOUT_MS erhöhen oder Ranger im Data Hub prüfen.`,
        ]
          .filter(Boolean)
          .join(" ");
      } else {
        const prior = String(out.troubleshooting || "")
          .replace(/RANGER_HTTP_TIMEOUT_MS=120000 setzen;?\s*/gi, "")
          .replace(/Keine Antwort innerhalb \d+\?*ms —\s*/i, "")
          .trim();
        const egress = [
          `TCP ${u.hostname}:${port} fehlgeschlagen: ${out.tcpProbe.error}.`,
          "Egress CML → Datalake-Knox (oft 100.x) — RANGER_HTTP_TIMEOUT_MS erhöhen hilft nicht.",
          "Trino vom CML kann trotzdem gehen (anderer Host, z. B. dw-triton).",
          "UI-Anzeige: Bindings oder DCS_RANGER_ROLES; Enforcement bleibt Ranger am Data Hub.",
        ].join(" ");
        out.troubleshooting = prior ? `${prior} ${egress}` : egress;
      }
    } catch {
      /* ignore */
    }
  }
  return out;
}

function rangerTroubleshootingHint(status, message, timeoutMs) {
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
    hints.push(
      `Keine Antwort innerhalb ${timeoutMs ?? "?"}ms — RANGER_HTTP_TIMEOUT_MS=120000 setzen; vom CML-Application-Terminal: curl -v -u \"$RANGER_USER:…\" \"<gleiche URL>\" (Datalake-Gateway oft nur aus CDP-Netz erreichbar).`
    );
  }
  return hints.length ? hints.join(" ") : null;
}