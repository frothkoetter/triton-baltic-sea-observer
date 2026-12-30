/**
 * Knox OpenSearch auth: Bearer (cdp-proxy-token) or Basic (cdp-proxy-api).
 */
export function knoxBaseUrl() {
  const raw = String(
    process.env.OPENSEARCH_KNOX_URL ??
      process.env.KNOX_OPENSEARCH_URL ??
      process.env.OPENSEARCH_URL ??
      ""
  ).trim();
  if (!raw) return null;
  return raw.endsWith("/") ? raw : `${raw}/`;
}

export function knoxBearerToken() {
  const raw = String(
    process.env.OPENSEARCH_KNOX_TOKEN ?? process.env.KNOX_TOKEN ?? ""
  ).trim();
  if (!raw) return "";
  return raw.replace(/^Bearer\s+/i, "").trim();
}

export function knoxBasicCredentials() {
  const user = String(
    process.env.OPENSEARCH_KNOX_USER ??
      process.env.OPENSEARCH_USER ??
      process.env.TRINO_USER ??
      ""
  ).trim();
  const pass = String(
    process.env.OPENSEARCH_KNOX_PASSWORD ??
      process.env.OPENSEARCH_PASSWORD ??
      process.env.TRINO_PASSWORD ??
      ""
  ).trim();
  if (!user || !pass) return null;
  return { user, pass };
}

/** bearer | basic | auto */
export function knoxAuthMode() {
  const explicit = String(process.env.OPENSEARCH_KNOX_AUTH ?? "auto")
    .trim()
    .toLowerCase();
  if (explicit === "bearer" || explicit === "basic") return explicit;
  const base = knoxBaseUrl() || "";
  const token = knoxBearerToken();
  const basic = knoxBasicCredentials();
  if (token && !basic) return "bearer";
  if (basic && !token) return "basic";
  if (base.includes("cdp-proxy-token") && token) return "bearer";
  if (base.includes("cdp-proxy-api") && basic) return "basic";
  if (token) return "bearer";
  if (basic) return "basic";
  return "none";
}

export function opensearchKnoxConfigured() {
  const base = knoxBaseUrl();
  if (!base) return false;
  const mode = knoxAuthMode();
  return mode === "bearer" || mode === "basic";
}

export function buildKnoxAuthHeaders() {
  const mode = knoxAuthMode();
  if (mode === "basic") {
    const cred = knoxBasicCredentials();
    if (!cred) {
      throw new Error(
        "OPENSEARCH_KNOX_AUTH=basic requires OPENSEARCH_KNOX_USER and OPENSEARCH_KNOX_PASSWORD"
      );
    }
    const encoded = Buffer.from(`${cred.user}:${cred.pass}`, "utf8").toString("base64");
    return { Authorization: `Basic ${encoded}` };
  }
  if (mode === "bearer") {
    const token = knoxBearerToken();
    if (!token) {
      throw new Error("Knox Bearer requires OPENSEARCH_KNOX_TOKEN");
    }
    return { Authorization: `Bearer ${token}` };
  }
  throw new Error(
    "OpenSearch Knox auth not configured: set OPENSEARCH_KNOX_TOKEN (cdp-proxy-token) " +
      "or OPENSEARCH_KNOX_USER + OPENSEARCH_KNOX_PASSWORD (cdp-proxy-api)"
  );
}

export function formatKnoxAuthHint(statusCode) {
  if (statusCode !== 401) return "";
  const base = knoxBaseUrl() || "";
  const mode = knoxAuthMode();
  const lines = [
    "OpenSearch HTTP 401 — check gateway URL topology matches credentials.",
  ];
  if (mode === "bearer") {
    lines.push(
      "Bearer/JWT: use …/cdp-proxy-token/opensearch/ and a fresh OPENSEARCH_KNOX_TOKEN (JWTs expire)."
    );
    lines.push(
      "Or switch to cdp-proxy-api + OPENSEARCH_KNOX_USER/PASSWORD (unset token)."
    );
  } else {
    lines.push(
      "Basic: use …/cdp-proxy-api/opensearch/ with OPENSEARCH_KNOX_USER + OPENSEARCH_KNOX_PASSWORD."
    );
  }
  if (base && !base.includes("cdp-proxy")) {
    lines.push("URL should include /cdp-proxy-token/opensearch/ or /cdp-proxy-api/opensearch/.");
  }
  return lines.join(" ");
}

export function opensearchPublicConfig() {
  const base = knoxBaseUrl();
  const index =
    String(process.env.OPENSEARCH_INDEX || "triton_ops_text").trim() || "triton_ops_text";
  if (!base || !opensearchKnoxConfigured()) {
    return { configured: false, index };
  }
  let host = "";
  let pathHint = "";
  try {
    const u = new URL(base);
    host = u.host;
    pathHint = u.pathname.includes("cdp-proxy-token")
      ? "cdp-proxy-token"
      : u.pathname.includes("cdp-proxy-api")
        ? "cdp-proxy-api"
        : "custom";
  } catch {
    host = "(invalid OPENSEARCH_KNOX_URL)";
  }
  return {
    configured: true,
    index,
    gatewayHost: host,
    pathHint,
    auth: knoxAuthMode(),
  };
}