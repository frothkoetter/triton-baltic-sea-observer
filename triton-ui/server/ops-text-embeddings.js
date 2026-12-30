/**
 * Local 768-d query embeddings (css-analyse/embeddings.py via Python subprocess).
 *
 * Env:
 *   EMBEDDING_PROVIDER=local (default) — paraphrase-multilingual-mpnet-base-v2
 *   EMBEDDING_SEMANTIC_SEARCH=false — disable semantic API + UI hint
 *   TRITON_REPO_ROOT — repo root (css-analyse on PYTHONPATH)
 */
import fs from "node:fs";
import path from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = process.env.TRITON_REPO_ROOT
  ? path.resolve(process.env.TRITON_REPO_ROOT)
  : path.resolve(__dirname, "..", "..");
const BRIDGE = path.join(__dirname, "ops-text-embed-bridge.py");
const CSS_EMBEDDINGS = path.join(REPO_ROOT, "css-analyse", "embeddings.py");

function semanticEnabledByEnv() {
  const flag = String(process.env.EMBEDDING_SEMANTIC_SEARCH ?? "true").toLowerCase();
  return !["0", "false", "no"].includes(flag);
}

export function embeddingAssetsPresent() {
  return fs.existsSync(BRIDGE) && fs.existsSync(CSS_EMBEDDINGS);
}

export function embeddingConfigured() {
  return semanticEnabledByEnv() && embeddingAssetsPresent();
}

function pythonEnv() {
  const cssAnalyse = path.join(REPO_ROOT, "css-analyse");
  const parts = [cssAnalyse, process.env.PYTHONPATH].filter(Boolean);
  return {
    ...process.env,
    TRITON_REPO_ROOT: REPO_ROOT,
    PYTHONPATH: parts.join(path.delimiter),
    EMBEDDING_PROVIDER: process.env.EMBEDDING_PROVIDER || "local",
  };
}

function runBridge(mode, stdinJson) {
  const timeout = Number(
    process.env.EMBEDDING_TIMEOUT_MS || (mode === "describe" ? 180_000 : 300_000)
  );
  const proc = spawnSync("python3", [BRIDGE, mode], {
    encoding: "utf8",
    env: pythonEnv(),
    input: stdinJson,
    timeout,
    maxBuffer: 32 * 1024 * 1024,
  });
  if (proc.error) {
    const err = new Error(proc.error.message);
    err.cause = proc.error;
    throw err;
  }
  const stdout = (proc.stdout || "").trim();
  if (!stdout) {
    throw new Error(proc.stderr?.trim() || "embedding bridge empty stdout");
  }
  let parsed;
  try {
    parsed = JSON.parse(stdout);
  } catch {
    throw new Error(`embedding bridge invalid json: ${stdout.slice(0, 200)}`);
  }
  if (!parsed.ok) {
    throw new Error(parsed.error || "embedding bridge failed");
  }
  return parsed;
}

/** Lightweight check (loads model on first call). */
export function probeEmbeddings() {
  if (!embeddingConfigured()) {
    return { ok: false, error: "semantic search disabled or bridge missing" };
  }
  try {
    const info = runBridge("describe", null);
    return {
      ok: true,
      backend: info.backend,
      dimension: info.dimension,
      provider: process.env.EMBEDDING_PROVIDER || "local",
    };
  } catch (e) {
    return { ok: false, error: String(e.message || e) };
  }
}

export function embeddingPublicConfig() {
  return {
    semanticAvailable: embeddingConfigured(),
    dimension: Number(process.env.EMBEDDING_DIMENSIONS || 768),
    provider: process.env.EMBEDDING_PROVIDER || "local",
    modelHint: "paraphrase-multilingual-mpnet-base-v2",
  };
}

export function embedTexts(texts) {
  if (!embeddingConfigured()) {
    throw new Error("semantic embeddings not configured");
  }
  const list = (texts ?? []).map((t) => String(t));
  if (!list.length) return [];
  const result = runBridge("embed", JSON.stringify({ texts: list }));
  const vectors = result.vectors ?? [];
  if (vectors.length !== list.length) {
    throw new Error(`expected ${list.length} vectors, got ${vectors.length}`);
  }
  return { vectors, backend: result.backend, dimension: result.dimension };
}

export function embedQueryText(text) {
  const { vectors, backend, dimension } = embedTexts([String(text)]);
  return { vector: vectors[0], backend, dimension };
}