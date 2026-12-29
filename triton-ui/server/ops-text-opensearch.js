/**
 * OpenSearch (Cloudera Semantic Search) via Knox.
 *
 * Env (triton-ui Application):
 *   OPENSEARCH_KNOX_URL — cdp-proxy-token or cdp-proxy-api base ending in …/opensearch/
 *   Bearer: OPENSEARCH_KNOX_TOKEN (cdp-proxy-token; JWT expires — refresh periodically)
 *   Basic:  OPENSEARCH_KNOX_USER + OPENSEARCH_KNOX_PASSWORD (cdp-proxy-api; PAM workload user)
 */
import https from "node:https";
import http from "node:http";
import { URL } from "node:url";
import {
  buildKnoxAuthHeaders,
  formatKnoxAuthHint,
  knoxBaseUrl,
  knoxBearerToken,
  opensearchKnoxConfigured,
  opensearchPublicConfig,
} from "./ops-text-opensearch.auth.js";

export {
  opensearchKnoxConfigured,
  opensearchPublicConfig,
} from "./ops-text-opensearch.auth.js";

const DEFAULT_INDEX = "triton_ops_text";
const DEFAULT_TIMEOUT_MS = Number(process.env.OPENSEARCH_KNOX_TIMEOUT_MS || 60_000);

function sslVerifyEnabled() {
  const verify = String(process.env.OPENSEARCH_KNOX_VERIFY_SSL ?? "true").toLowerCase();
  return !["0", "false", "no"].includes(verify);
}

function opensearchRequest(method, relPath, body) {
  const base = knoxBaseUrl();
  if (!base) {
    return Promise.reject(new Error("OPENSEARCH_KNOX_URL required"));
  }
  let authHeaders;
  try {
    authHeaders = buildKnoxAuthHeaders();
  } catch (e) {
    return Promise.reject(e);
  }
  const path = relPath.replace(/^\//, "");
  const url = new URL(path, base);
  const payload = body == null ? null : JSON.stringify(body);
  const lib = url.protocol === "https:" ? https : http;

  return new Promise((resolve, reject) => {
    const req = lib.request(
      {
        hostname: url.hostname,
        port: url.port || (url.protocol === "https:" ? 443 : 80),
        path: `${url.pathname}${url.search}`,
        method,
        headers: {
          Accept: "application/json",
          "User-Agent": "triton-ui-ops-text/1",
          ...authHeaders,
          ...(payload
            ? {
                "Content-Type": "application/json",
                "Content-Length": Buffer.byteLength(payload),
              }
            : {}),
        },
        rejectUnauthorized: sslVerifyEnabled(),
      },
      (res) => {
        let text = "";
        res.on("data", (chunk) => {
          text += chunk.toString();
        });
        res.on("end", () => {
          let parsed = null;
          try {
            parsed = text ? JSON.parse(text) : null;
          } catch {
            parsed = { raw: text };
          }
          if (res.statusCode >= 200 && res.statusCode < 300) {
            resolve({ status: res.statusCode, data: parsed });
          } else {
            let msg =
              parsed?.error?.reason ||
              parsed?.message ||
              parsed?.status ||
              `OpenSearch HTTP ${res.statusCode}`;
            const hint = formatKnoxAuthHint(res.statusCode);
            if (hint) msg = `${msg} — ${hint}`;
            const err = new Error(String(msg));
            err.statusCode = res.statusCode;
            err.body = parsed;
            reject(err);
          }
        });
      }
    );
    req.on("error", reject);
    req.setTimeout(DEFAULT_TIMEOUT_MS, () => {
      req.destroy(new Error(`OpenSearch Knox timeout after ${DEFAULT_TIMEOUT_MS}ms`));
    });
    if (payload) req.write(payload);
    req.end();
  });
}

function indexName() {
  return String(process.env.OPENSEARCH_INDEX || DEFAULT_INDEX).trim() || DEFAULT_INDEX;
}

/** Map indexed document → fields understood by normalizeSocmintRow. */
export function mapOpsDocToSocmintRow(source, id) {
  if (!source || typeof source !== "object") return null;
  const lat = Number(source.latitude);
  const lon = Number(source.longitude);
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) return null;
  const text = String(source.text ?? "");
  return {
    document_id: source.document_id ?? id,
    user_name: String(source.user_username ?? source.user_name ?? ""),
    user_username: String(source.user_username ?? source.user_name ?? ""),
    tweet: text,
    ts: String(source.message_timestamp ?? source.ts ?? ""),
    priority: source.priority != null ? String(source.priority) : undefined,
    latitude: lat,
    longitude: lon,
    platform: source.platform != null ? String(source.platform) : undefined,
    intel_category:
      source.intel_category != null ? String(source.intel_category) : undefined,
    trust_tag: source.trust_tag != null ? String(source.trust_tag) : undefined,
    disinformation_flag: Boolean(source.disinformation_flag),
    scenario_id: source.scenario_id != null ? String(source.scenario_id) : undefined,
    correlation_hint:
      source.correlation_hint != null ? String(source.correlation_hint) : undefined,
    security_level:
      source.security_level != null ? Number(source.security_level) : undefined,
    source_type: source.source_type != null ? String(source.source_type) : "socmint",
    _index: "triton_ops_text",
  };
}

export async function searchSocmintOpenSearch({
  q = "",
  size = 50,
  from = 0,
  trustTag,
  platform,
} = {}) {
  const index = indexName();
  const sizeN = Math.min(Math.max(Number(size) || 50, 1), 200);
  const fromN = Math.max(Number(from) || 0, 0);
  const must = [{ term: { source_type: "socmint" } }];
  const queryText = String(q ?? "").trim();
  if (queryText) {
    must.push({
      simple_query_string: {
        query: queryText,
        fields: ["text^2", "user_username", "intel_category", "scenario_id"],
        default_operator: "and",
      },
    });
  }
  if (trustTag && String(trustTag).trim() && String(trustTag) !== "all") {
    must.push({ term: { trust_tag: String(trustTag).trim() } });
  }
  if (platform && String(platform).trim()) {
    must.push({ term: { platform: String(platform).trim() } });
  }

  const body = {
    from: fromN,
    size: sizeN,
    track_total_hits: true,
    sort: [{ message_timestamp: { order: "desc", unmapped_type: "date" } }],
  };
  if (must.length === 1 && !queryText) {
    body.query = { term: { source_type: "socmint" } };
  } else {
    body.query = { bool: { must } };
  }

  const { data } = await opensearchRequest("POST", `${index}/_search`, body);
  const hits = data?.hits?.hits ?? [];
  const total =
    typeof data?.hits?.total === "number"
      ? data.hits.total
      : Number(data?.hits?.total?.value ?? hits.length);
  const messages = [];
  for (const hit of hits) {
    const row = mapOpsDocToSocmintRow(hit._source, hit._id);
    if (row) messages.push(row);
  }
  return {
    ok: true,
    source: "opensearch-knox",
    index,
    total,
    messages,
    tookMs: data?.took,
  };
}

export async function countSocmintOpenSearch() {
  const index = indexName();
  const body = { query: { term: { source_type: "socmint" } } };
  const { data } = await opensearchRequest("POST", `${index}/_count`, body);
  return {
    ok: true,
    source: "opensearch-knox",
    index,
    count: Number(data?.count ?? 0),
  };
}

/** Lightweight connectivity check for ops / health. */
export async function probeOpenSearchKnox() {
  if (!opensearchKnoxConfigured()) {
    return { ok: false, error: "not configured" };
  }
  const index = indexName();
  try {
    await opensearchRequest("POST", `${index}/_count`, { query: { match_all: {} } });
    return { ok: true, index, auth: opensearchPublicConfig().auth };
  } catch (e) {
    return { ok: false, error: String(e.message || e), statusCode: e.statusCode };
  }
}

// re-export for tests
export { knoxBearerToken, knoxAuthMode, buildKnoxAuthHeaders } from "./ops-text-opensearch.auth.js";