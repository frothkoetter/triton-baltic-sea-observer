/**
 * Local 768-d query embeddings (css-analyse/embeddings.py via Python subprocess).
 *
 * Env:
 *   EMBEDDING_PROVIDER=local (default) — paraphrase-multilingual-mpnet-base-v2
 *   EMBEDDING_SEMANTIC_SEARCH=false — disable semantic API + UI hint
 *   EMBEDDING_USE_SPAWN_SYNC=false — persistent Python worker (default true)
 *   EMBEDDING_WARMUP=true — load model on server startup
 *   TRITON_REPO_ROOT — repo root (css-analyse on PYTHONPATH)
 */
import fs from "node:fs";
import path from "node:path";
import { spawn, spawnSync } from "node:child_process";
import readline from "node:readline";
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

function usePersistentWorker() {
  const flag = String(process.env.EMBEDDING_USE_SPAWN_SYNC ?? "true").toLowerCase();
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

function runBridgeSync(mode, stdinJson) {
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

/** Persistent Python worker — avoids reloading mpnet on every SOCMINT semantic search. */
class EmbedWorker {
  constructor() {
    this._child = null;
    this._seq = 0;
    this._pending = new Map();
    this._starting = null;
    this._backend = null;
  }

  _resetChild() {
    if (this._child && !this._child.killed) {
      this._child.kill("SIGTERM");
    }
    this._child = null;
    for (const [, { reject }] of this._pending) {
      reject(new Error("embedding worker restarted"));
    }
    this._pending.clear();
  }

  async _ensureChild() {
    if (this._child) return this._child;
    if (this._starting) return this._starting;

    this._starting = new Promise((resolve, reject) => {
      const child = spawn("python3", [BRIDGE, "serve"], {
        env: pythonEnv(),
        stdio: ["pipe", "pipe", "pipe"],
      });
      const rl = readline.createInterface({ input: child.stdout });
      rl.on("line", (line) => {
        try {
          const parsed = JSON.parse(line);
          const id = parsed.id;
          const entry = id != null ? this._pending.get(id) : null;
          if (!entry) return;
          this._pending.delete(id);
          if (!parsed.ok) {
            entry.reject(new Error(parsed.error || "embed failed"));
          } else {
            if (parsed.backend) this._backend = parsed.backend;
            entry.resolve(parsed);
          }
        } catch (e) {
          // ignore malformed line
        }
      });
      child.stderr?.on("data", (chunk) => {
        const msg = chunk.toString().trim();
        if (msg) process.stderr.write(`[embed-worker] ${msg}\n`);
      });
      child.on("error", (err) => {
        this._resetChild();
        reject(err);
      });
      child.on("exit", (code) => {
        this._resetChild();
        if (code !== 0 && code !== null) {
          reject(new Error(`embedding worker exited ${code}`));
        }
      });
      this._child = child;
      resolve(child);
    }).finally(() => {
      this._starting = null;
    });

    return this._starting;
  }

  async request(payload) {
    const id = ++this._seq;
    const child = await this._ensureChild();
    const body = JSON.stringify({ ...payload, id });
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this._pending.delete(id);
        reject(new Error("embedding worker timeout"));
      }, Number(process.env.EMBEDDING_TIMEOUT_MS || 300_000));
      this._pending.set(id, {
        resolve: (parsed) => {
          clearTimeout(timer);
          resolve(parsed);
        },
        reject: (err) => {
          clearTimeout(timer);
          reject(err);
        },
      });
      child.stdin.write(`${body}\n`, (err) => {
        if (err) reject(err);
      });
    });
  }
}

let _worker = null;

function worker() {
  if (!_worker) _worker = new EmbedWorker();
  return _worker;
}

function runBridge(mode, stdinJson) {
  if (mode === "embed" && usePersistentWorker()) {
    const payload = stdinJson ? JSON.parse(stdinJson) : {};
    return worker().request(payload);
  }
  return Promise.resolve(runBridgeSync(mode, stdinJson));
}

/** Lightweight check (loads model on first call). */
export async function probeEmbeddings() {
  if (!embeddingConfigured()) {
    return { ok: false, error: "semantic search disabled or bridge missing" };
  }
  try {
    const t0 = Date.now();
    const info = await runBridge("embed", JSON.stringify({ texts: ["probe"] }));
    return {
      ok: true,
      backend: info.backend,
      dimension: info.dimension,
      provider: process.env.EMBEDDING_PROVIDER || "local",
      worker: usePersistentWorker() ? "persistent" : "spawn-sync",
      probeMs: Date.now() - t0,
    };
  } catch (e) {
    return { ok: false, error: String(e.message || e) };
  }
}

export async function warmupEmbeddings() {
  const flag = String(process.env.EMBEDDING_WARMUP ?? "true").toLowerCase();
  if (!embeddingConfigured() || ["0", "false", "no"].includes(flag)) {
    return { ok: false, skipped: true };
  }
  const t0 = Date.now();
  try {
    await embedTexts(["warmup"]);
    return { ok: true, warmupMs: Date.now() - t0 };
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
    persistentWorker: usePersistentWorker(),
  };
}

export async function embedTexts(texts) {
  if (!embeddingConfigured()) {
    throw new Error("semantic embeddings not configured");
  }
  const list = (texts ?? []).map((t) => String(t));
  if (!list.length) return { vectors: [], backend: null, dimension: 768 };
  const result = await runBridge("embed", JSON.stringify({ texts: list }));
  const vectors = result.vectors ?? [];
  if (vectors.length !== list.length) {
    throw new Error(`expected ${list.length} vectors, got ${vectors.length}`);
  }
  return { vectors, backend: result.backend, dimension: result.dimension };
}

export async function embedQueryText(text) {
  const { vectors, backend, dimension } = await embedTexts([String(text)]);
  return { vector: vectors[0], backend, dimension };
}