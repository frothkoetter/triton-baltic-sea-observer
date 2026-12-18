/**
 * TTYD NATO/STANAG RAG retrieval — pgvector (NiFi ingest) or local lexical fallback.
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { loadNatoAap06Glossary } from "./agent-ttyd-nato-glossary.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = process.env.TRITON_REPO_ROOT
  ? path.resolve(process.env.TRITON_REPO_ROOT)
  : path.resolve(__dirname, "..", "..");

function norm(s) {
  return String(s ?? "")
    .toLowerCase()
    .normalize("NFKD")
    .replace(/\p{M}/gu, "");
}

function tokenize(hay) {
  return hay.split(/[^a-z0-9]+/).filter((t) => t.length >= 3);
}

let _localChunks = null;

function readUtf8(rel) {
  const p = path.join(REPO_ROOT, rel);
  if (!fs.existsSync(p)) return null;
  return fs.readFileSync(p, "utf8");
}

function buildLocalChunkCorpus() {
  if (_localChunks) return _localChunks;
  const chunks = [];

  const glossary = loadNatoAap06Glossary();
  for (const cat of glossary.categories || []) {
    for (const term of cat.terms || []) {
      const text = `${term.label}: ${term.definition ?? ""}`.trim();
      if (!text || text === ":") continue;
      chunks.push({
        chunk_id: `AAP-06:term:${term.id}`,
        source_id: "AAP-06",
        text,
        page_start: null,
        score_hint: 0,
      });
    }
  }

  const brPath = "cai-workbench/next-best-action/data/baltic_business_rules.json";
  try {
    const br = JSON.parse(readUtf8(brPath) || "{}");
    for (const rule of br.business_rules || []) {
      chunks.push({
        chunk_id: `BR:${rule.rule_id}`,
        source_id: rule.rule_id,
        text: `${rule.title}: ${rule.paraphrase ?? ""}`,
        page_start: null,
        business_rule_ids: [rule.rule_id],
      });
    }
    for (const src of br.nato_public_sources || []) {
      chunks.push({
        chunk_id: `META:${src.source_id}`,
        source_id: src.source_id,
        text: `${src.title ?? src.source_id} (${src.edition ?? ""}) — topics: ${(src.topics || []).join(", ")}`,
        page_start: null,
        public_url: src.public_url ?? null,
      });
    }
  } catch {
    /* ignore */
  }

  const natoOps = readUtf8("cai-rag/doc/NATO_operations.txt");
  if (natoOps) {
    const paras = natoOps.split(/\n\s*\n+/).filter((p) => p.trim().length > 80);
    paras.slice(0, 400).forEach((p, i) => {
      chunks.push({
        chunk_id: `AJP-3:operations-excerpt:seq:${i}`,
        source_id: "AJP-3:operations-excerpt",
        text: p.trim().slice(0, 2000),
        page_start: null,
      });
    });
  }

  _localChunks = chunks;
  return chunks;
}

function lexicalSearch(query, { limit = 6, sourceId = null } = {}) {
  const hay = norm(query);
  if (!hay) return [];
  const qTokens = tokenize(hay);
  const corpus = buildLocalChunkCorpus();
  const scored = [];

  for (const ch of corpus) {
    if (sourceId && ch.source_id !== sourceId && !ch.source_id?.includes(sourceId)) continue;
    const text = norm(ch.text);
    let score = 0;
    for (const t of qTokens) {
      if (text.includes(t)) score += t.length >= 6 ? 3 : 2;
    }
    if (score <= 0) continue;
    scored.push({ ...ch, score: score / Math.max(1, qTokens.length) });
  }
  scored.sort((a, b) => b.score - a.score);
  return scored.slice(0, limit).map((row) => ({
    chunk_id: row.chunk_id,
    source_id: row.source_id,
    text: row.text,
    page_start: row.page_start ?? null,
    page_end: row.page_end ?? null,
    score: Math.min(1, row.score / 6),
    retrieval_mode: "local_lexical",
    public_url: row.public_url ?? null,
    business_rule_ids: row.business_rule_ids ?? [],
  }));
}

async function embedQuery(text) {
  const url = process.env.TTYD_RAG_EMBEDDING_URL;
  if (!url) return null;
  const model = process.env.TTYD_RAG_EMBEDDING_MODEL || "multilingual-e5-base";
  const res = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ model, input: text }),
  });
  if (!res.ok) throw new Error(`embedding HTTP ${res.status}`);
  const body = await res.json();
  const vec = body?.data?.[0]?.embedding ?? body?.embedding;
  if (!Array.isArray(vec) || !vec.length) throw new Error("embedding response missing vector");
  return vec;
}

function openSearchAuthHeaders() {
  const user = process.env.TTYD_RAG_OPENSEARCH_USER;
  const pass = process.env.TTYD_RAG_OPENSEARCH_PASSWORD;
  if (!user || !pass) return {};
  const token = Buffer.from(`${user}:${pass}`, "utf8").toString("base64");
  return { Authorization: `Basic ${token}` };
}

async function searchOpenSearch(query, { limit = 6, sourceId = null } = {}) {
  const base = process.env.TTYD_RAG_OPENSEARCH_URL;
  if (!base) return null;
  const vector = await embedQuery(query);
  if (!vector) {
    return {
      ok: false,
      error: "TTYD_RAG_EMBEDDING_URL required for OpenSearch k-NN",
      hits: [],
    };
  }
  const index = process.env.TTYD_RAG_OPENSEARCH_INDEX || "triton_ttyd_nato_rag";
  const vectorField =
    process.env.TTYD_RAG_OPENSEARCH_VECTOR_FIELD || "vector_embedding";
  const url = `${base.replace(/\/$/, "")}/${index}/_search`;
  const knnClause = {
    [vectorField]: { vector, k: limit },
  };
  const body = sourceId
    ? {
        size: limit,
        query: {
          bool: {
            filter: [{ term: { source_id: sourceId } }],
            must: [{ knn: knnClause }],
          },
        },
      }
    : { size: limit, query: { knn: knnClause } };

  const res = await fetch(url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      ...openSearchAuthHeaders(),
    },
    body: JSON.stringify(body),
  });
  if (!res.ok) throw new Error(`OpenSearch HTTP ${res.status}`);
  const payload = await res.json();
  const hits = (payload.hits?.hits ?? []).map((h) => {
    const src = h._source ?? {};
    const meta = src.metadata ?? {};
    return {
      chunk_id: meta.chunk_id ?? h._id,
      source_id: meta.source_id ?? src.source_id ?? "UNKNOWN",
      text: src.text ?? "",
      page_start: meta.page_start != null ? Number(meta.page_start) : src.page_start ?? null,
      page_end: meta.page_end != null ? Number(meta.page_end) : null,
      score: typeof h._score === "number" ? h._score : 0,
      retrieval_mode: "opensearch_knn",
    };
  });
  return { ok: true, hits, retrieval_mode: "opensearch_knn" };
}

async function searchPgVector(query, { limit = 6, sourceId = null } = {}) {
  const dbUrl = process.env.TTYD_RAG_DATABASE_URL;
  if (!dbUrl) return null;
  let pgMod;
  try {
    pgMod = await import("pg");
  } catch {
    return { ok: false, error: "pg module not installed", hits: [] };
  }
  const vector = await embedQuery(query);
  if (!vector) {
    return { ok: false, error: "TTYD_RAG_EMBEDDING_URL required for pgvector mode", hits: [] };
  }
  const tableRaw = process.env.TTYD_RAG_TABLE || "ttyd_rag_chunks";
  if (!/^[a-z_][a-z0-9_]*$/i.test(tableRaw)) {
    throw new Error("invalid TTYD_RAG_TABLE");
  }
  const table = tableRaw;
  const vecLiteral = `[${vector.map((n) => Number(n)).join(",")}]`;
  const client = new pgMod.default.Client({ connectionString: dbUrl });
  await client.connect();
  try {
    const params = [vecLiteral, limit];
    let sql = `SELECT chunk_id, source_id, text, page_start, page_end,
      1 - (embedding <=> $1::vector) AS score
      FROM ${table}
      WHERE embedding IS NOT NULL`;
    if (sourceId) {
      sql += ` AND source_id = $3`;
      params.push(sourceId);
    }
    sql += ` ORDER BY embedding <=> $1::vector LIMIT $2`;
    const result = await client.query(sql, params);
    const hits = (result.rows ?? []).map((r) => ({
      chunk_id: r.chunk_id,
      source_id: r.source_id,
      text: r.text,
      page_start: r.page_start,
      page_end: r.page_end,
      score: Number(r.score) || 0,
      retrieval_mode: "pgvector",
    }));
    return { ok: true, hits, retrieval_mode: "pgvector" };
  } finally {
    await client.end();
  }
}

export function ragCorpusStats() {
  const chunks = buildLocalChunkCorpus();
  return {
    local_chunk_count: chunks.length,
    opensearch_configured: Boolean(process.env.TTYD_RAG_OPENSEARCH_URL),
    opensearch_index: process.env.TTYD_RAG_OPENSEARCH_INDEX || "triton_ttyd_nato_rag",
    pgvector_configured: Boolean(process.env.TTYD_RAG_DATABASE_URL),
    embedding_configured: Boolean(process.env.TTYD_RAG_EMBEDDING_URL),
    table: process.env.TTYD_RAG_TABLE || "ttyd_rag_chunks",
    note: "Production: NiFi PutOpenSearchVector → Cloudera Semantic Search; dev: local_lexical.",
  };
}

export async function searchTtydRag(query, options = {}) {
  const q = String(query ?? "").trim();
  const limit = Math.min(20, Math.max(1, Number(options.limit) || 6));
  const sourceId = options.source_id ? String(options.source_id) : null;

  if (!q) {
    return { ok: false, error: "q required", hits: [] };
  }

  const tryVector = async () => {
    if (process.env.TTYD_RAG_OPENSEARCH_URL) {
      const os = await searchOpenSearch(q, { limit, sourceId });
      if (os?.ok && os.hits?.length) return { ...os, fallback_used: false };
    }
    if (process.env.TTYD_RAG_DATABASE_URL) {
      const pg = await searchPgVector(q, { limit, sourceId });
      if (pg?.ok && pg.hits?.length) return { ...pg, fallback_used: false };
    }
    return null;
  };

  try {
    const vectorHits = await tryVector();
    if (vectorHits) {
      return { ok: true, query: q, ...vectorHits };
    }
  } catch (err) {
    const lexical = lexicalSearch(q, { limit, sourceId });
    return {
      ok: true,
      query: q,
      hits: lexical,
      retrieval_mode: "local_lexical",
      fallback_used: true,
      vector_error: String(err.message || err),
    };
  }

  const hits = lexicalSearch(q, { limit, sourceId });
  return {
    ok: true,
    query: q,
    hits,
    retrieval_mode: "local_lexical",
    fallback_used: false,
    ...ragCorpusStats(),
  };
}

export function formatRagCitationsMarkdown(hits) {
  if (!hits?.length) return "";
  const lines = hits.map((h) => {
    const page =
      h.page_start != null ? ` p.${h.page_start}` : "";
    const cite = `[${h.source_id}${page}]`;
    const snippet = String(h.text).replace(/\s+/g, " ").slice(0, 220);
    return `- ${cite} (score ${(h.score ?? 0).toFixed(2)}): „${snippet}…“`;
  });
  return `\n### NATO / STANAG (RAG)\n\n_Training — keine operative Policy._\n\n${lines.join("\n")}\n`;
}