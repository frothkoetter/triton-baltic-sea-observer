/**
 * Per-browser Trino credentials for the SQL console (httpOnly cookie, in-memory).
 * Passwords stay server-side; sessions expire on restart or TTL.
 */

import crypto from "node:crypto";

const COOKIE_NAME = "triton_trino_sess";
const TTL_MS = Number(process.env.TRINO_UI_SESSION_TTL_SEC || 8 * 3600) * 1000;
const SECRET =
  String(process.env.TRINO_SESSION_SECRET ?? "").trim() ||
  crypto.randomBytes(32).toString("base64url");

/** @type {Map<string, { user: string, password: string, expiresAt: number }>} */
const sessions = new Map();

function sign(id) {
  return crypto.createHmac("sha256", SECRET).update(id).digest("base64url");
}

function parseCookieHeader(header) {
  const out = {};
  if (!header) return out;
  for (const part of header.split(";")) {
    const [k, ...rest] = part.trim().split("=");
    if (k) out[k] = decodeURIComponent(rest.join("=").trim());
  }
  return out;
}

function parseToken(raw) {
  const value = String(raw ?? "").trim();
  if (!value) return null;
  const dot = value.lastIndexOf(".");
  if (dot <= 0) return null;
  const id = value.slice(0, dot);
  const sig = value.slice(dot + 1);
  if (!id || !sig) return null;
  const expected = sign(id);
  try {
    const a = Buffer.from(sig);
    const b = Buffer.from(expected);
    if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
  } catch {
    return null;
  }
  return id;
}

export function createTrinoSession(user, password) {
  const id = crypto.randomBytes(24).toString("base64url");
  sessions.set(id, {
    user: String(user).trim(),
    password: String(password),
    expiresAt: Date.now() + TTL_MS,
  });
  return `${id}.${sign(id)}`;
}

export function destroyTrinoSession(tokenRaw) {
  const id = parseToken(tokenRaw);
  if (id) sessions.delete(id);
}

export function destroyTrinoSessionFromRequest(req) {
  const cookies = parseCookieHeader(req?.headers?.cookie);
  destroyTrinoSession(cookies[COOKIE_NAME]);
}

export function getTrinoSessionCreds(req) {
  const cookies = parseCookieHeader(req?.headers?.cookie);
  const token = cookies[COOKIE_NAME];
  const id = parseToken(token);
  if (!id) return null;
  const row = sessions.get(id);
  if (!row) return null;
  if (row.expiresAt < Date.now()) {
    sessions.delete(id);
    return null;
  }
  return { user: row.user, password: row.password };
}

export function getTrinoSessionUser(req) {
  return getTrinoSessionCreds(req)?.user ?? null;
}

export function formatTrinoSessionCookie(token) {
  const maxAge = Math.floor(TTL_MS / 1000);
  const secure =
    process.env.NODE_ENV === "production" || process.env.TRINO_SESSION_SECURE_COOKIE === "1";
  const parts = [
    `${COOKIE_NAME}=${encodeURIComponent(token)}`,
    `Max-Age=${maxAge}`,
    "Path=/",
    "HttpOnly",
    "SameSite=Lax",
  ];
  if (secure) parts.push("Secure");
  return parts.join("; ");
}

export function clearTrinoSessionCookie() {
  const secure =
    process.env.NODE_ENV === "production" || process.env.TRINO_SESSION_SECURE_COOKIE === "1";
  const parts = [
    `${COOKIE_NAME}=`,
    "Max-Age=0",
    "Path=/",
    "HttpOnly",
    "SameSite=Lax",
  ];
  if (secure) parts.push("Secure");
  return parts.join("; ");
}