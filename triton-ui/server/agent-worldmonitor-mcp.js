/**
 * World Monitor hosted MCP bridge (https://worldmonitor.app/mcp).
 * Server-side only — uses WORLDMONITOR_API_KEY; results cached on disk.
 */

import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const CACHE_DIR = path.join(__dirname, "data", "wm-cache");
const DEFAULT_ENDPOINT = "https://worldmonitor.app/mcp";

let sessionId = null;
let rpcSeq = 0;

export function worldMonitorEndpoint() {
  return (process.env.WORLDMONITOR_MCP_URL || DEFAULT_ENDPOINT).trim();
}

export function worldMonitorConfigured() {
  return Boolean(String(process.env.WORLDMONITOR_API_KEY ?? "").trim());
}

export function worldMonitorStatus() {
  let cacheFiles = 0;
  try {
    if (fs.existsSync(CACHE_DIR)) {
      cacheFiles = fs.readdirSync(CACHE_DIR).filter((f) => f.endsWith(".json")).length;
    }
  } catch {
    /* ignore */
  }
  return {
    configured: worldMonitorConfigured(),
    endpoint: worldMonitorEndpoint(),
    cache_dir: CACHE_DIR,
    cache_entries: cacheFiles,
    max_calls_per_ask: Number(process.env.WORLDMONITOR_MAX_CALLS_PER_ASK || 2),
    cache_ttl_sec: Number(process.env.WORLDMONITOR_CACHE_TTL_SEC || 3600),
    classification: "NATO UNCLASSIFIED // TRAINING — third-party OSINT (World Monitor)",
    docs: "https://www.worldmonitor.app/docs/mcp-overview",
    cursor_oauth_hint: "Add https://worldmonitor.app/mcp to ~/.cursor/mcp.json for analyst OAuth (no repo key).",
  };
}

function cacheKey(tool, args) {
  return crypto.createHash("sha256").update(JSON.stringify({ tool, args })).digest("hex");
}

function readCache(key) {
  const fp = path.join(CACHE_DIR, `${key}.json`);
  if (!fs.existsSync(fp)) return null;
  try {
    const entry = JSON.parse(fs.readFileSync(fp, "utf8"));
    const ttl = Number(process.env.WORLDMONITOR_CACHE_TTL_SEC || 3600) * 1000;
    if (Date.now() - entry.stored_at > ttl) return null;
    return entry.payload;
  } catch {
    return null;
  }
}

function writeCache(key, payload) {
  fs.mkdirSync(CACHE_DIR, { recursive: true });
  const fp = path.join(CACHE_DIR, `${key}.json`);
  fs.writeFileSync(
    fp,
    JSON.stringify({ stored_at: Date.now(), payload }, null, 0),
    "utf8",
  );
}

function buildHeaders() {
  const headers = {
    "Content-Type": "application/json",
    Accept: "application/json",
  };
  const key = process.env.WORLDMONITOR_API_KEY?.trim();
  if (key) headers["X-WorldMonitor-Key"] = key;
  if (sessionId) headers["Mcp-Session-Id"] = sessionId;
  return headers;
}

async function postJsonRpc(method, params) {
  const endpoint = worldMonitorEndpoint();
  const body = JSON.stringify({
    jsonrpc: "2.0",
    id: ++rpcSeq,
    method,
    params: params ?? {},
  });
  const timeoutMs = Number(process.env.WORLDMONITOR_TIMEOUT_MS || 45_000);
  const res = await fetch(endpoint, {
    method: "POST",
    headers: buildHeaders(),
    body,
    signal: AbortSignal.timeout(timeoutMs),
  });
  const sid = res.headers.get("mcp-session-id") || res.headers.get("Mcp-Session-Id");
  if (sid) sessionId = sid;

  const text = await res.text();
  if (!res.ok) {
    let detail = text.slice(0, 400);
    try {
      const errJson = JSON.parse(text);
      detail = errJson.error?.message || errJson.message || detail;
    } catch {
      /* keep text */
    }
    return { ok: false, httpStatus: res.status, error: detail || `HTTP ${res.status}` };
  }

  let data;
  try {
    data = JSON.parse(text);
  } catch {
    return { ok: false, error: "non-JSON MCP response", raw: text.slice(0, 200) };
  }
  if (data.error) {
    return {
      ok: false,
      error: data.error.message || JSON.stringify(data.error),
      code: data.error.code,
    };
  }
  return { ok: true, result: data.result };
}

async function ensureInitialized() {
  const init = await postJsonRpc("initialize", {
    protocolVersion: "2025-03-26",
    capabilities: {},
    clientInfo: { name: "triton-ui", version: "0.2.47" },
  });
  if (!init.ok) return init;
  await postJsonRpc("notifications/initialized", {});
  return { ok: true };
}

/**
 * Call one WM tool; uses disk cache when enabled.
 */
export async function callWorldMonitorTool(toolName, args = {}, { useCache = true } = {}) {
  if (!worldMonitorConfigured()) {
    return { ok: false, error: "WORLDMONITOR_API_KEY not set on Application", skipped: true };
  }
  const key = cacheKey(toolName, args);
  if (useCache) {
    const cached = readCache(key);
    if (cached) return { ...cached, from_cache: true };
  }

  const init = await ensureInitialized();
  if (!init.ok) return init;

  const call = await postJsonRpc("tools/call", {
    name: toolName,
    arguments: args,
  });
  if (!call.ok) return call;

  const result = call.result ?? {};
  const isError = result.isError === true;
  const content = result.structuredContent ?? result.content ?? result;
  const out = {
    ok: !isError,
    tool: toolName,
    arguments: args,
    structuredContent: content,
    isError,
    error: isError ? summarizeToolError(content) : null,
    from_cache: false,
  };
  if (useCache && out.ok) writeCache(key, out);
  return out;
}

function summarizeToolError(content) {
  if (typeof content === "string") return content;
  if (Array.isArray(content)) {
    const text = content.find((c) => c?.type === "text")?.text;
    if (text) return text;
  }
  try {
    return JSON.stringify(content).slice(0, 300);
  } catch {
    return "tool error";
  }
}

/** Tool plan from golden example `worldmonitor.tools` or example id. */
export function worldMonitorPlanFromExample(example) {
  const tools = example?.worldmonitor?.tools;
  if (Array.isArray(tools) && tools.length) {
    return tools.map((t) => ({
      name: String(t.name || "").trim(),
      arguments: t.arguments && typeof t.arguments === "object" ? t.arguments : {},
    })).filter((t) => t.name);
  }
  return [];
}

export async function runWorldMonitorPlan(toolPlans, { maxCalls } = {}) {
  const cap = maxCalls ?? Number(process.env.WORLDMONITOR_MAX_CALLS_PER_ASK || 2);
  const limited = toolPlans.slice(0, cap);
  const calls = [];
  for (const plan of limited) {
    // eslint-disable-next-line no-await-in-loop
    const res = await callWorldMonitorTool(plan.name, plan.arguments);
    calls.push(res);
    if (!res.ok && !res.skipped) break;
  }
  return {
    ok: calls.some((c) => c.ok),
    configured: worldMonitorConfigured(),
    planned: toolPlans.length,
    executed: calls.length,
    calls,
    disclaimer_de:
      "OSINT World Monitor — nicht NATO-geprüft; Trino-Evidence bleibt maßgeblich für Schiffe/AIS.",
  };
}

export async function worldMonitorForTtyd(example) {
  const plans = worldMonitorPlanFromExample(example);
  if (!plans.length) return null;
  if (!example?.id?.startsWith("gq_wm_")) return null;
  return runWorldMonitorPlan(plans);
}

export function worldMonitorSynthesizerMarkdown(wm) {
  if (!wm?.calls?.length) return "";
  const lines = ["\n### OSINT · World Monitor\n"];
  lines.push(`_${wm.disclaimer_de ?? "Third-party OSINT."}_\n`);
  for (const c of wm.calls) {
    if (c.skipped) {
      lines.push(`- **${c.tool ?? "—"}**: nicht konfiguriert (\`WORLDMONITOR_API_KEY\`)`);
      continue;
    }
    if (!c.ok) {
      lines.push(`- **${c.tool}**: Fehler — ${c.error ?? "unknown"}`);
      continue;
    }
    const snippet = formatStructuredSnippet(c.structuredContent);
    lines.push(`- **${c.tool}**${c.from_cache ? " _(cache)_" : ""}: ${snippet}`);
  }
  return lines.join("\n");
}

function formatStructuredSnippet(content) {
  if (content == null) return "—";
  if (typeof content === "string") return content.slice(0, 240);
  if (typeof content === "object") {
    const pick = content.cii_score ?? content.score ?? content.summary ?? content.status ?? content.risk_level;
    if (pick != null) return String(pick).slice(0, 200);
    const keys = Object.keys(content);
    return keys.length ? `${keys.slice(0, 5).join(", ")}…` : "{}";
  }
  return String(content).slice(0, 200);
}