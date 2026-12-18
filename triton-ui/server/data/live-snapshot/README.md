# Live snapshot for demo mode

When Trino is unavailable, the UI can use **embedded demo data** or a **snapshot captured from live Trino**.

## Capture on CML (with live warehouse)

```bash
cd ~/triton-ui
[[ -f ../cdw-analyse/.env.trino.local ]] && set -a && source ../cdw-analyse/.env.trino.local && set +a
bash scripts/capture-live-snapshot.sh
# Laptop: if nvm from another project breaks the wrapper, use plain node:
# node scripts/capture-live-snapshot.mjs
```

Writes `manifest.json` plus one JSON file per dataset (`aisShips.json`, `fleet.json`, …).

Set footer **Demo** (or **Auto** without Trino). Check `/api/health`:

- `liveSnapshot.available: true` and `rowCounts.aisShips: 300` (etc.) when files are present.
- After re-capture you can **refresh the page** — the server re-reads `manifest.json` when its timestamp changes (no full app restart required in most cases).

API responses use `source: "sample-snapshot"` (KPI line **sample-snapshot**) when overlay is active; otherwise embedded demo (`source: "sample"`, ~8 AIS ships).

**LiDAR / DAS / SITREP in Demo:** `lidarScans`, `dasCableSegments`, and (when captured) `sitrepReports` come from the snapshot catalog. **LAS**, **HDF5** previews, and **SITREP PDFs** are still loaded from **S3** (or `LAGEBILD_ARTIFACTS_DIR`) using `hadoop_file_url` / `pdf` from those rows — capture also runs `sitrep-bridge list` when `SITREP_S3_PREFIX` or artifacts dir is set. Check `/api/health` → `demoArtifacts`.

Re-run capture after simulator/warehouse updates; commit snapshot files if you want them in git (can be large).

## S3 artifact bytes (LiDAR / DAS / SITREP PDF)

Catalog rows live in the JSON files above; **file content** is still read from S3 (or local SITREP dir).

**SITREP `0→0` in download:** `sitrepReports.json` is only written when capture could list `index.json` (`SITREP_S3_PREFIX` or `LAGEBILD_ARTIFACTS_DIR` set). Re-run capture with the same env as the Application, or run download with S3 credentials set — `download-demo-snapshot-s3.sh` will **fall back** to live `sitrep-bridge list` when the snapshot has zero SITREP rows.

To pull exactly the objects referenced by the snapshot (or live index fallback):

```bash
cd ~/triton-ui
# same env as Application: SITREP_S3_PREFIX, S3_WORKLOAD_* + S3_ENDPOINT_URL, or AWS_PROFILE (SSO)
bash scripts/download-demo-snapshot-s3.sh --dry-run
bash scripts/download-demo-snapshot-s3.sh
# default: catalog rows from last 2h + S3 LastModified check (not entire snapshot)
# bash scripts/download-demo-snapshot-s3.sh --hours 2 --max-lidar 25 --max-das 15 --max-sitrep 12
# optional: --profile YOUR_PROFILE  |  --include-embedded  |  --no-s3-mtime
```

Writes under `server/data/demo-artifacts/`:

- `sitrep/` — PDFs + `index.json` (set **`LAGEBILD_ARTIFACTS_DIR`** to this path for demo SITREP without S3)
- `s3-objects/<bucket>/<key>` — LAS/HDF5 mirrors for tarball or re-upload
- `catalog-trim/` — lidar/das/sitrep JSON rows that matched the time window (smaller demo catalog)
- `download-manifest.json` — what was fetched / skipped

To bulk-download **today’s** prefix by date instead of snapshot URIs, use repo-root [`scripts/download-today-s3-artifacts.sh`](../../../../scripts/download-today-s3-artifacts.sh).

## Without snapshot

Falls back to built-in `sample-data.js` (synthetic Baltic demo).