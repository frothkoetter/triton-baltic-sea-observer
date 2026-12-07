import crypto from "node:crypto";

/**
 * CDP Control Plane request signing (ed25519v1).
 * @see https://cloudera.github.io/cdp-dev-docs/api-docs/swagger/request_signing.html
 */
export function formatAltusDate(date = new Date()) {
  return date.toUTCString();
}

export function buildCanonicalRequestString(method, contentType, altusDate, path, authMethod = "ed25519v1") {
  return `${method}\n${contentType}\n${altusDate}\n${path}\n${authMethod}`;
}

function urlsafeB64(buf) {
  return Buffer.from(buf)
    .toString("base64")
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/g, "");
}

function ed25519PrivateKeyFromSeedB64(privateKeyB64) {
  const seed = Buffer.from(String(privateKeyB64).trim(), "base64");
  if (seed.length !== 32) {
    throw new Error("CDP_PRIVATE_KEY must decode to 32 bytes (Ed25519 seed)");
  }
  const derPrefix = Buffer.from("302e020100300506032b657004220420", "hex");
  return crypto.createPrivateKey({
    key: Buffer.concat([derPrefix, seed]),
    format: "der",
    type: "pkcs8",
  });
}

export function signCdpRequest({
  method,
  path,
  accessKeyId,
  privateKeyB64,
  altusDate = formatAltusDate(),
  authMethod = "ed25519v1",
  contentType = "application/json",
}) {
  const canonical = buildCanonicalRequestString(method, contentType, altusDate, path, authMethod);
  const key = ed25519PrivateKeyFromSeedB64(privateKeyB64);
  const signature = crypto.sign(null, Buffer.from(canonical, "utf8"), key);
  const authParams = JSON.stringify({ access_key_id: accessKeyId, auth_method: authMethod });
  const encodedParams = urlsafeB64(Buffer.from(authParams, "utf8"));
  const encodedSig = urlsafeB64(signature);
  return {
    altusDate,
    altusAuth: `${encodedParams}.${encodedSig}`,
    contentType,
  };
}