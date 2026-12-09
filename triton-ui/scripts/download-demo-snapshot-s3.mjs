#!/usr/bin/env node
/**
 * Download S3 objects referenced by server/data/live-snapshot/ (LiDAR LAS/LAZ,
 * DAS HDF5, SITREP PDFs) for offline / autonomous demo.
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

function usage() {
  console.error(`Usage: download-demo-snapshot-s3.mjs [options]

Options:
  --snapshot-dir PATH   live-snapshot dir (default: server/data/live-snapshot)
  --out PATH            download root (default: server/data/demo-artifacts)
  --dry-run             list objects only
  --include-embedded    if snapshot has no lidar/das rows, use sample-data.js URIs
  --profile NAME        AWS CLI profile (sets AWS_PROFILE)
  -h, --help
`);
}

function parseArgs(argv) {
  const opts = {
    snapshotDir: DEFAULT_SNAPSHOT,
    outDir: DEFAULT_OUT,
    dryRun: false,
    includeEmbedded: false,
    profile: "",
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--snapshot-dir") opts.snapshotDir = path.resolve(argv[++i]);
    else if (a === "--out") opts.outDir = path.resolve(argv[++i]);
    else if (a === "--dry-run") opts.dryRun = true;
    else if (a === "--include-embedded") opts.includeEmbedded = true;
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

function collectObjectDownloads(snapshotDir, manifest, includeEmbedded) {
  const uris = new Set();
  const addUrl = (url) => {
    const p = parseS3Uri(url);
    if (p) uris.add(p.uri);
  };

  for (const key of ["lidarScans", "dasCableSegments"]) {
    const rows = loadDataset(snapshotDir, manifest, key) ?? [];
    for (const row of rows) addUrl(row.hadoop_file_url);
  }

  if (uris.size === 0 && includeEmbedded) {
    for (const u of loadEmbeddedArtifactUris()) addUrl(u);
  }

  return [...uris].map((uri) => {
    const p = parseS3Uri(uri);
    return { uri, bucket: p.bucket, key: p.key };
  });
}

function collectSitrepPdfs(snapshotDir, manifest) {
  const rows = loadDataset(snapshotDir, manifest, "sitrepReports") ?? [];
  const names = new Set();
  for (const row of rows) {
    const pdf = String(row.pdf ?? row.report_pdf ?? "").trim();
    if (pdf && !pdf.includes("/") && pdf.toLowerCase().endsWith(".pdf")) names.add(pdf);
  }
  return { rows, pdfNames: [...names] };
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
  const snapLabel = manifest?.captured_at
    ? `captured ${manifest.captured_at}`
    : "no manifest.json (partial inputs only)";

  console.log(`Snapshot: ${opts.snapshotDir} (${snapLabel})`);
  console.log(`Output:   ${opts.outDir}`);

  if (!fs.existsSync(path.join(opts.snapshotDir, "manifest.json"))) {
    console.warn(
      "WARN: manifest.json missing — run scripts/capture-live-snapshot.sh first (or use --include-embedded).",
    );
  }

  const awsArgs = awsBaseArgs(opts.profile);
  const objects = collectObjectDownloads(opts.snapshotDir, manifest, opts.includeEmbedded);
  const sitrep = collectSitrepPdfs(opts.snapshotDir, manifest);
  const sitrepPref = sitrepPrefixUri();

  const sitrepDir = path.join(opts.outDir, "sitrep");
  const s3MirrorDir = path.join(opts.outDir, "s3-objects");

  const manifestOut = {
    version: 1,
    created_at: new Date().toISOString(),
    snapshot_dir: opts.snapshotDir,
    snapshot_captured_at: manifest?.captured_at ?? null,
    out_dir: opts.outDir,
    objects: [],
    sitrep: { pdfs: [], index_written: false },
    errors: [],
  };

  if (objects.length) {
    console.log(`\n== LiDAR / DAS files (${objects.length} unique URI(s)) ==`);
  } else {
    console.log("\n== LiDAR / DAS: no hadoop_file_url in snapshot (try --include-embedded) ==");
  }

  let i = 0;
  for (const { uri, bucket, key } of objects) {
    i += 1;
    const dest = path.join(s3MirrorDir, bucket, key);
    console.log(`[${i}/${objects.length}] ${uri}`);
    const result = awsS3Cp(uri, dest, awsArgs, opts.dryRun);
    manifestOut.objects.push({ uri, local: dest, ...result });
    if (!result.ok) manifestOut.errors.push(`${uri}: ${result.error}`);
  }

  if (sitrep.pdfNames.length) {
    console.log(`\n== SITREP PDFs (${sitrep.pdfNames.length}) ==`);
    if (!sitrepPref) {
      const msg = "SITREP_S3_PREFIX or LAGEBILD_S3_PREFIX not set — cannot download PDFs";
      console.warn(`SKIP: ${msg}`);
      manifestOut.errors.push(msg);
    } else {
      let j = 0;
      for (const pdf of sitrep.pdfNames) {
        j += 1;
        const key = `${sitrepPref.prefix}${pdf}`;
        const s3Uri = `s3://${sitrepPref.bucket}/${key}`;
        const dest = path.join(sitrepDir, pdf);
        console.log(`[${j}/${sitrep.pdfNames.length}] ${pdf}`);
        const result = awsS3Cp(s3Uri, dest, awsArgs, opts.dryRun);
        manifestOut.sitrep.pdfs.push({ pdf, s3: s3Uri, local: dest, ...result });
        if (!result.ok) manifestOut.errors.push(`sitrep ${pdf}: ${result.error}`);
      }
    }
  } else {
    console.log("\n== SITREP: no sitrepReports.json rows in snapshot ==");
  }

  if (sitrep.rows.length && !opts.dryRun) {
    fs.mkdirSync(sitrepDir, { recursive: true });
    const indexPath = path.join(sitrepDir, "index.json");
    fs.writeFileSync(indexPath, JSON.stringify(sitrep.rows, null, 2), "utf8");
    manifestOut.sitrep.index_written = true;
    console.log(`\nWrote ${indexPath} (${sitrep.rows.length} rows)`);
  }

  if (!opts.dryRun) {
    const hintPath = path.join(opts.outDir, "TRITON_DEMO_ENV.txt");
    const lines = [
      "# Point triton-ui Application env at local artifacts (demo mode footer):",
      `LAGEBILD_ARTIFACTS_DIR=${sitrepDir}`,
      "",
      "# LiDAR / DAS previews still use hadoop_file_url from the snapshot (S3).",
      "# Cached copies (for tarball / re-upload) live under:",
      `# ${s3MirrorDir}/<bucket>/<key>`,
      "",
      "# Optional: workload keys + endpoint for the same bucket as in Iceberg.",
    ];
    fs.mkdirSync(opts.outDir, { recursive: true });
    fs.writeFileSync(hintPath, lines.join("\n") + "\n", "utf8");
    manifestOut.env_hint = hintPath;
  }

  const manifestPath = path.join(opts.outDir, "download-manifest.json");
  if (!opts.dryRun) {
    fs.mkdirSync(opts.outDir, { recursive: true });
    fs.writeFileSync(manifestPath, JSON.stringify(manifestOut, null, 2), "utf8");
  }

  console.log(`\nDone${opts.dryRun ? " (dry run)" : ""}. errors=${manifestOut.errors.length}`);
  if (!opts.dryRun) console.log(`Manifest: ${manifestPath}`);
  if (manifestOut.errors.length) process.exitCode = 1;
}

main();