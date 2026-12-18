#!/usr/bin/env node
/**
 * Download a **small** S3 set for demo: URIs from live-snapshot catalog rows
 * in a recent time window (default last 2 hours vs manifest captured_at).
 *
 * Requires AWS CLI and credentials (profile, SSO, or S3_WORKLOAD_* + S3_ENDPOINT_URL).
 */
import fs from "node:fs";
import path from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const UI_ROOT = path.join(__dirname, "..");
const DEFAULT_SNAPSHOT = path.join(UI_ROOT, "server", "data", "live-snapshot");
const DEFAULT_OUT = path.join(UI_ROOT, "server", "data", "demo-artifacts");

const TS_FIELDS = [
  "ingested_at",
  "timestamp",
  "event_timestamp",
  "generated_at",
  "created_at",
  "report_time",
  "dtg",
];

export function parseTimestampMs(value) {
  if (value == null || value === "") return null;
  if (typeof value === "number" && Number.isFinite(value)) {
    return value < 1e12 ? value * 1000 : value;
  }
  const s = String(value).trim();
  if (!s) return null;
  const d = new Date(s.includes("T") ? s : s.replace(" ", "T"));
  const ms = d.getTime();
  return Number.isNaN(ms) ? null : ms;
}

/** Best catalog time on a snapshot row (Iceberg ingested_at, SITREP timestamp, …). */
export function rowTimestampMs(row) {
  if (!row || typeof row !== "object") return null;
  let best = null;
  for (const key of TS_FIELDS) {
    const ms = parseTimestampMs(row[key]);
    if (ms != null && (best == null || ms > best)) best = ms;
  }
  return best;
}

export function filterRowsByRecency(rows, refMs, hours, { includeUnknown = false } = {}) {
  if (!hours || hours <= 0) return [...(rows || [])];
  const cutoff = refMs - hours * 3600 * 1000;
  return (rows || []).filter((row) => {
    const ts = rowTimestampMs(row);
    if (ts == null) return includeUnknown;
    return ts >= cutoff;
  });
}

function usage() {
  console.error(`Usage: download-demo-snapshot-s3.mjs [options]

Options:
  --snapshot-dir PATH   live-snapshot dir (default: server/data/live-snapshot)
  --out PATH            download root (default: server/data/demo-artifacts)
  --hours N             catalog + S3 window in hours (default: 2)
  --since ISO8601         override window start (instead of ref - hours)
  --ref ISO8601           reference end time (default: manifest captured_at or now)
  --no-s3-mtime           skip S3 LastModified check on each object
  --include-unknown-ts    keep rows with no timestamp in catalog
  --max-lidar N           max unique LAS/LAZ URIs (default: 25)
  --max-das N             max unique HDF5 URIs (default: 15)
  --max-sitrep N          max SITREP PDFs (default: 12)
  --dry-run               list objects only
  --include-embedded      if no rows match, use sample-data.js URIs
  --snapshot-sitrep-only  do not load SITREP index from S3 when snapshot has 0 rows
  --profile NAME          AWS CLI profile (sets AWS_PROFILE)
  -h, --help
`);
}

function parseArgs(argv) {
  const opts = {
    snapshotDir: DEFAULT_SNAPSHOT,
    outDir: DEFAULT_OUT,
    hours: 2,
    sinceMs: null,
    refMs: null,
    checkS3Mtime: true,
    includeUnknownTs: false,
    maxLidar: 25,
    maxDas: 15,
    maxSitrep: 12,
    dryRun: false,
    includeEmbedded: false,
    snapshotSitrepOnly: false,
    profile: "",
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--snapshot-dir") opts.snapshotDir = path.resolve(argv[++i]);
    else if (a === "--out") opts.outDir = path.resolve(argv[++i]);
    else if (a === "--hours") opts.hours = Number(argv[++i]);
    else if (a === "--since") opts.sinceMs = parseTimestampMs(argv[++i]);
    else if (a === "--ref") opts.refMs = parseTimestampMs(argv[++i]);
    else if (a === "--no-s3-mtime") opts.checkS3Mtime = false;
    else if (a === "--include-unknown-ts") opts.includeUnknownTs = true;
    else if (a === "--max-lidar") opts.maxLidar = Number(argv[++i]);
    else if (a === "--max-das") opts.maxDas = Number(argv[++i]);
    else if (a === "--max-sitrep") opts.maxSitrep = Number(argv[++i]);
    else if (a === "--dry-run") opts.dryRun = true;
    else if (a === "--include-embedded") opts.includeEmbedded = true;
    else if (a === "--snapshot-sitrep-only") opts.snapshotSitrepOnly = true;
    else if (a === "--profile") opts.profile = argv[++i] || "";
    else if (a === "-h" || a === "--help") {
      usage();
      process.exit(0);
    } else {
      console.error(`Unknown option: ${a}`);
      usage();
      process.exit(1);
    }
  }
  if (!Number.isFinite(opts.hours) || opts.hours < 0) opts.hours = 2;
  return opts;
}

function parseS3Uri(uri) {
  let u = String(uri ?? "").trim();
  if (!u) return null;
  if (u.startsWith("s3a://")) u = `s3://${u.slice(6)}`;
  if (!u.startsWith("s3://")) return null;
  const rest = u.slice("s3://".length);
  const slash = rest.indexOf("/");
  if (slash < 0 || slash === rest.length - 1) return null;
  return { bucket: rest.slice(0, slash), key: rest.slice(slash + 1), uri: u };
}

function readJson(fp) {
  if (!fs.existsSync(fp)) return null;
  try {
    return JSON.parse(fs.readFileSync(fp, "utf8"));
  } catch {
    return null;
  }
}

function loadSnapshotManifest(snapshotDir) {
  return readJson(path.join(snapshotDir, "manifest.json"));
}

function loadDataset(snapshotDir, manifest, key) {
  const file = manifest?.datasets?.[key];
  if (!file) return null;
  const rows = readJson(path.join(snapshotDir, file));
  return Array.isArray(rows) ? rows : null;
}

function loadEmbeddedArtifactUris() {
  const samplePath = path.join(UI_ROOT, "server", "sample-data.js");
  const text = fs.readFileSync(samplePath, "utf8");
  const uris = new Set();
  const re = /hadoop_file_url:\s*["'](s3a?:\/\/[^"']+)["']/g;
  let m;
  while ((m = re.exec(text))) uris.add(m[1]);
  return [...uris];
}

function loadSitrepRowsFromBridge() {
  const bridge = path.join(UI_ROOT, "server", "sitrep-bridge.py");
  const res = spawnSync("python3", [bridge, "list"], {
    encoding: "utf8",
    env: process.env,
    maxBuffer: 16 * 1024 * 1024,
  });
  try {
    const parsed = JSON.parse(res.stdout || "{}");
    if (!parsed.ok) {
      return { rows: [], error: parsed.error ?? res.stderr?.trim() ?? "sitrep-bridge list failed" };
    }
    return { rows: Array.isArray(parsed.rows) ? parsed.rows : [], source: parsed.source };
  } catch (e) {
    return {
      rows: [],
      error: res.stderr?.trim() || res.stdout?.trim() || String(e),
    };
  }
}

function sitrepPrefixUri() {
  const uri =
    process.env.SITREP_S3_PREFIX?.trim() ||
    process.env.LAGEBILD_S3_PREFIX?.trim() ||
    "";
  if (!uri) return null;
  const parsed = parseS3Uri(uri.endsWith("/") ? uri : `${uri}/`);
  if (!parsed) return null;
  let key = parsed.key;
  if (key && !key.endsWith("/")) key += "/";
  return { bucket: parsed.bucket, prefix: key };
}

function awsBaseArgs(profile) {
  const args = [];
  const prof = profile || process.env.AWS_PROFILE || "";
  if (prof) args.push("--profile", prof);
  const endpoint =
    process.env.S3_ENDPOINT_URL?.trim() || process.env.AWS_ENDPOINT_URL?.trim() || "";
  if (endpoint) args.push("--endpoint-url", endpoint);
  return args;
}

function awsS3HeadLastModified(bucket, key, awsArgs) {
  const res = spawnSync(
    "aws",
    [...awsArgs, "s3api", "head-object", "--bucket", bucket, "--key", key, "--output", "json"],
    { encoding: "utf8", env: process.env },
  );
  if (res.status !== 0) return { ok: false, error: (res.stderr || res.stdout || "head-object failed").trim() };
  try {
    const data = JSON.parse(res.stdout || "{}");
    const lm = data.LastModified;
    const ms = lm ? new Date(lm).getTime() : null;
    return { ok: true, lastModifiedMs: Number.isNaN(ms) ? null : ms };
  } catch (e) {
    return { ok: false, error: String(e) };
  }
}

function objectInWindow(lastModifiedMs, cutoffMs, refMs) {
  if (lastModifiedMs == null) return true;
  return lastModifiedMs >= cutoffMs && lastModifiedMs <= refMs + 60_000;
}

function awsS3Cp(s3Uri, destFile, awsArgs, dryRun) {
  if (dryRun) {
    console.log(`  would cp ${s3Uri} → ${destFile}`);
    return { ok: true, dryRun: true };
  }
  fs.mkdirSync(path.dirname(destFile), { recursive: true });
  const res = spawnSync(
    "aws",
    [...awsArgs, "s3", "cp", s3Uri, destFile, "--only-show-errors", "--no-progress"],
    { encoding: "utf8", env: process.env },
  );
  if (res.status !== 0) {
    const err = (res.stderr || res.stdout || "aws s3 cp failed").trim();
    return { ok: false, error: err };
  }
  return { ok: true };
}

function collectUrisFromRows(rows, maxUnique) {
  const uris = new Set();
  for (const row of rows || []) {
    const p = parseS3Uri(row.hadoop_file_url);
    if (p) uris.add(p.uri);
    if (uris.size >= maxUnique) break;
  }
  return [...uris].slice(0, maxUnique).map((uri) => {
    const p = parseS3Uri(uri);
    return { uri, bucket: p.bucket, key: p.key };
  });
}

function collectSitrepPdfs(rows, maxSitrep) {
  const names = [];
  const seen = new Set();
  for (const row of rows || []) {
    const pdf = String(row.pdf ?? row.report_pdf ?? "").trim();
    if (!pdf || pdf.includes("/") || !pdf.toLowerCase().endsWith(".pdf")) continue;
    if (seen.has(pdf)) continue;
    seen.add(pdf);
    names.push(pdf);
    if (names.length >= maxSitrep) break;
  }
  return names;
}

function mapWorkloadKeys() {
  if (!process.env.AWS_ACCESS_KEY_ID && process.env.S3_WORKLOAD_USER) {
    process.env.AWS_ACCESS_KEY_ID = process.env.S3_WORKLOAD_USER;
  }
  if (!process.env.AWS_SECRET_ACCESS_KEY && process.env.S3_WORKLOAD_PASSWORD) {
    process.env.AWS_SECRET_ACCESS_KEY = process.env.S3_WORKLOAD_PASSWORD;
  }
}

function main() {
  const opts = parseArgs(process.argv.slice(2));
  mapWorkloadKeys();
  if (opts.profile) process.env.AWS_PROFILE = opts.profile;

  const manifest = loadSnapshotManifest(opts.snapshotDir);
  const refMs = opts.refMs ?? parseTimestampMs(manifest?.captured_at) ?? Date.now();
  const cutoffMs = opts.sinceMs ?? refMs - opts.hours * 3600 * 1000;

  const snapLabel = manifest?.captured_at
    ? `captured ${manifest.captured_at}`
    : "no manifest.json (partial inputs only)";

  console.log(`Snapshot: ${opts.snapshotDir} (${snapLabel})`);
  console.log(`Output:   ${opts.outDir}`);
  console.log(
    `Window:   last ${opts.hours}h (cutoff ${new Date(cutoffMs).toISOString()} → ref ${new Date(refMs).toISOString()})`,
  );
  console.log(
    `Caps:     lidar=${opts.maxLidar} das=${opts.maxDas} sitrep=${opts.maxSitrep}  s3-mtime=${opts.checkS3Mtime}`,
  );

  if (!fs.existsSync(path.join(opts.snapshotDir, "manifest.json"))) {
    console.warn(
      "WARN: manifest.json missing — run scripts/capture-live-snapshot.sh first (or use --include-embedded).",
    );
  }

  const filterOpts = { includeUnknown: opts.includeUnknownTs };
  const lidarAll = loadDataset(opts.snapshotDir, manifest, "lidarScans") ?? [];
  const dasAll = loadDataset(opts.snapshotDir, manifest, "dasCableSegments") ?? [];
  let sitrepAll = loadDataset(opts.snapshotDir, manifest, "sitrepReports") ?? [];
  let sitrepCatalogNote = null;
  if (sitrepAll.length === 0 && !opts.snapshotSitrepOnly) {
    const live = loadSitrepRowsFromBridge();
    if (live.rows.length > 0) {
      sitrepAll = live.rows;
      sitrepCatalogNote = `loaded ${live.rows.length} row(s) from sitrep-bridge (${live.source ?? "s3/local"})`;
      console.log(`\nSITREP catalog: snapshot empty — ${sitrepCatalogNote}`);
    } else if (live.error) {
      sitrepCatalogNote = live.error;
      console.warn(
        `\nSITREP catalog: snapshot has no sitrepReports — sitrep-bridge: ${live.error}`,
      );
      console.warn(
        "  Fix: export SITREP_S3_PREFIX (or LAGEBILD_S3_PREFIX) + S3 credentials, then re-run;",
      );
      console.warn(
        "  or re-capture: bash scripts/capture-live-snapshot.sh (with same env) so sitrepReports.json is written.",
      );
    }
  } else if (
    sitrepAll.length === 0 &&
    manifest &&
    !manifest.datasets?.sitrepReports
  ) {
    console.warn(
      "\nSITREP catalog: manifest has no sitrepReports dataset — capture skipped sitrep (missing SITREP_S3_PREFIX?).",
    );
  }

  const lidarRows = filterRowsByRecency(lidarAll, refMs, opts.hours, filterOpts).sort(
    (a, b) => (rowTimestampMs(b) ?? 0) - (rowTimestampMs(a) ?? 0),
  );
  const dasRows = filterRowsByRecency(dasAll, refMs, opts.hours, filterOpts).sort(
    (a, b) => (rowTimestampMs(b) ?? 0) - (rowTimestampMs(a) ?? 0),
  );
  const sitrepRows = filterRowsByRecency(sitrepAll, refMs, opts.hours, filterOpts).sort(
    (a, b) => (rowTimestampMs(b) ?? 0) - (rowTimestampMs(a) ?? 0),
  );

  console.log(
    `\nCatalog filter: lidar ${lidarAll.length}→${lidarRows.length}, das ${dasAll.length}→${dasRows.length}, sitrep ${sitrepAll.length}→${sitrepRows.length}`,
  );

  const lidarOnly = collectUrisFromRows(lidarRows, opts.maxLidar);
  const dasOnly = collectUrisFromRows(dasRows, opts.maxDas);
  const seenUri = new Set();
  const objects = [];
  for (const o of [...lidarOnly, ...dasOnly]) {
    if (seenUri.has(o.uri)) continue;
    seenUri.add(o.uri);
    objects.push(o);
  }

  if (objects.length === 0 && opts.includeEmbedded) {
    console.log("No catalog rows in window — using embedded sample URIs");
    for (const u of loadEmbeddedArtifactUris()) {
      const p = parseS3Uri(u);
      if (p) objects.push({ uri: p.uri, bucket: p.bucket, key: p.key });
    }
  }

  const awsArgs = awsBaseArgs(opts.profile);
  const sitrepPdfNames = collectSitrepPdfs(sitrepRows, opts.maxSitrep);
  const sitrepPref = sitrepPrefixUri();

  const sitrepDir = path.join(opts.outDir, "sitrep");
  const s3MirrorDir = path.join(opts.outDir, "s3-objects");
  const catalogTrimDir = path.join(opts.outDir, "catalog-trim");

  const manifestOut = {
    version: 2,
    created_at: new Date().toISOString(),
    snapshot_dir: opts.snapshotDir,
    snapshot_captured_at: manifest?.captured_at ?? null,
    selection: {
      hours: opts.hours,
      ref_time: new Date(refMs).toISOString(),
      cutoff_time: new Date(cutoffMs).toISOString(),
      check_s3_mtime: opts.checkS3Mtime,
      include_unknown_ts: opts.includeUnknownTs,
      counts: {
        lidar_rows: [lidarAll.length, lidarRows.length],
        das_rows: [dasAll.length, dasRows.length],
        sitrep_rows: [sitrepAll.length, sitrepRows.length],
      },
      sitrep_catalog_note: sitrepCatalogNote,
      caps: { max_lidar: opts.maxLidar, max_das: opts.maxDas, max_sitrep: opts.maxSitrep },
    },
    out_dir: opts.outDir,
    objects: [],
    sitrep: { pdfs: [], index_written: false },
    errors: [],
    skipped: [],
  };

  if (objects.length) {
    console.log(`\n== LiDAR / DAS files (${objects.length} unique URI(s) after caps) ==`);
  } else {
    console.log("\n== LiDAR / DAS: nothing selected (widen --hours or use --include-embedded) ==");
  }

  let i = 0;
  for (const { uri, bucket, key } of objects) {
    if (opts.checkS3Mtime) {
      const head = awsS3HeadLastModified(bucket, key, awsArgs);
      if (head.ok && head.lastModifiedMs != null && !objectInWindow(head.lastModifiedMs, cutoffMs, refMs)) {
        const msg = `skip (S3 mtime ${new Date(head.lastModifiedMs).toISOString()} outside window)`;
        console.log(`  ${uri}: ${msg}`);
        manifestOut.skipped.push({ uri, reason: msg });
        continue;
      }
      if (!head.ok && opts.dryRun) {
        console.log(`  ${uri}: head-object would run (${head.error})`);
      }
    }
    i += 1;
    const dest = path.join(s3MirrorDir, bucket, key);
    console.log(`[${i}] ${uri}`);
    const result = awsS3Cp(uri, dest, awsArgs, opts.dryRun);
    manifestOut.objects.push({ uri, local: dest, ...result });
    if (!result.ok) manifestOut.errors.push(`${uri}: ${result.error}`);
  }

  if (sitrepPdfNames.length) {
    console.log(`\n== SITREP PDFs (${sitrepPdfNames.length}) ==`);
    if (!sitrepPref) {
      const msg = "SITREP_S3_PREFIX or LAGEBILD_S3_PREFIX not set — cannot download PDFs";
      console.warn(`SKIP: ${msg}`);
      manifestOut.errors.push(msg);
    } else {
      let j = 0;
      for (const pdf of sitrepPdfNames) {
        const key = `${sitrepPref.prefix}${pdf}`;
        const s3Uri = `s3://${sitrepPref.bucket}/${key}`;
        if (opts.checkS3Mtime) {
          const head = awsS3HeadLastModified(sitrepPref.bucket, key, awsArgs);
          if (head.ok && head.lastModifiedMs != null && !objectInWindow(head.lastModifiedMs, cutoffMs, refMs)) {
            manifestOut.skipped.push({ uri: s3Uri, reason: "S3 mtime outside window" });
            continue;
          }
        }
        j += 1;
        const dest = path.join(sitrepDir, pdf);
        console.log(`[${j}/${sitrepPdfNames.length}] ${pdf}`);
        const result = awsS3Cp(s3Uri, dest, awsArgs, opts.dryRun);
        manifestOut.sitrep.pdfs.push({ pdf, s3: s3Uri, local: dest, ...result });
        if (!result.ok) manifestOut.errors.push(`sitrep ${pdf}: ${result.error}`);
      }
    }
  } else if (sitrepAll.length === 0) {
    console.log("\n== SITREP: no catalog rows (see warnings above) ==");
  } else {
    console.log(
      `\n== SITREP: ${sitrepAll.length} catalog row(s) but none in ${opts.hours}h window — try --include-unknown-ts or --hours`,
    );
  }

  if (!opts.dryRun) {
    fs.mkdirSync(catalogTrimDir, { recursive: true });
    fs.writeFileSync(path.join(catalogTrimDir, "lidarScans.json"), JSON.stringify(lidarRows, null, 2));
    fs.writeFileSync(path.join(catalogTrimDir, "dasCableSegments.json"), JSON.stringify(dasRows, null, 2));
    fs.writeFileSync(path.join(catalogTrimDir, "sitrepReports.json"), JSON.stringify(sitrepRows, null, 2));
    manifestOut.catalog_trim_dir = catalogTrimDir;

    if (sitrepRows.length) {
      fs.mkdirSync(sitrepDir, { recursive: true });
      const indexPath = path.join(sitrepDir, "index.json");
      fs.writeFileSync(indexPath, JSON.stringify(sitrepRows, null, 2), "utf8");
      manifestOut.sitrep.index_written = true;
      console.log(`\nWrote ${indexPath} (${sitrepRows.length} rows)`);
    }

    const hintPath = path.join(opts.outDir, "TRITON_DEMO_ENV.txt");
    const lines = [
      "# Demo artifact window (default last 2h catalog + optional S3 mtime check)",
      `LAGEBILD_ARTIFACTS_DIR=${sitrepDir}`,
      "",
      "# Trimmed catalog JSON (optional: copy into live-snapshot for smaller demo):",
      `# ${catalogTrimDir}/`,
      "",
      `# LiDAR/DAS cached under ${s3MirrorDir}/`,
    ];
    fs.mkdirSync(opts.outDir, { recursive: true });
    fs.writeFileSync(hintPath, lines.join("\n") + "\n", "utf8");
    manifestOut.env_hint = hintPath;
  }

  const manifestPath = path.join(opts.outDir, "download-manifest.json");
  if (!opts.dryRun) {
    fs.writeFileSync(manifestPath, JSON.stringify(manifestOut, null, 2), "utf8");
  }

  console.log(
    `\nDone${opts.dryRun ? " (dry run)" : ""}. downloaded=${manifestOut.objects.length} skipped=${manifestOut.skipped.length} errors=${manifestOut.errors.length}`,
  );
  if (!opts.dryRun) console.log(`Manifest: ${manifestPath}`);
  if (manifestOut.errors.length) process.exitCode = 1;
}

const __filename = fileURLToPath(import.meta.url);
if (process.argv[1] && path.resolve(process.argv[1]) === __filename) {
  main();
}