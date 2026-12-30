# Cloudera AI — project environment via API v2

Set **Project → Settings → Environment variables** programmatically ([API v2](https://docs.cloudera.com/machine-learning/cloud/api/topics/ml-api-v2.html)).

Trino host, DDL, and UI **Trino live**: [`cdw-analyse/TRINO_SETUP_RUNBOOK.md`](../../cdw-analyse/TRINO_SETUP_RUNBOOK.md).  
**UC1 / UC2 scheduled jobs**: [`cai-workbench/CML_UC_JOBS_SETUP.md`](../../cai-workbench/CML_UC_JOBS_SETUP.md).

## Scheduled jobs via API (same parameters as the UI)

Cloudera AI **API v2** `CreateJobRequest` matches the job wizard: `name`, `script`, `kernel` (or `runtime_identifier` on ML Runtime projects), five-field **cron** `schedule`, per-job `environment`, `cpu` / `memory` / `timeout`.

| UI wizard | API / manifest field |
|-----------|----------------------|
| Job name | `name` |
| Python script path (under `/home/cdsw`) | `script` |
| Kernel Python 3 | `kernel`: `python3` **or** `runtimeIdentifier` |
| Cron | `schedule` e.g. `58 * * * *` |
| Job environment overrides | Manifest uses `{ "KEY": "value" }`. **POST** create sends a map; **PATCH** upsert sends `environment` as a JSON **string** (project env is always a string). |
| Shared TRINO / LAGEBILD secrets | **Project** env via `set_project_environment.py` |

Manifest (aligned with `CML_UC_JOBS_SETUP.md` §3): [`triton-scheduled-jobs.json`](triton-scheduled-jobs.json)

```bash
export CML_HOST='https://your-workbench.cloudera.site'
export CML_API_KEY='...'

# 1) Project-wide secrets (merge)
python3 scripts/cml/set_project_environment.py \
  --project your-cml-project \
  --env-file scripts/cml/triton-project.env.local

# 2) Create / update scheduled jobs from manifest
python3 scripts/cml/create_scheduled_jobs.py \
  --project your-cml-project \
  --manifest scripts/cml/triton-scheduled-jobs.json \
  --dry-run

python3 scripts/cml/create_scheduled_jobs.py \
  --project your-cml-project \
  --upsert

# ML Runtime project (no kernel — runtime id required):
python3 scripts/cml/create_scheduled_jobs.py --project your-cml-project --list-runtimes
# Auto-picks Python 3.13–3.10 Workbench Standard when omitted (including projects
# with unset default_project_engine_type — site default ml_runtime):
python3 scripts/cml/create_scheduled_jobs.py --project your-cml-project --upsert
# Classic kernel-only project:
# python3 scripts/cml/create_scheduled_jobs.py --project ... --upsert --legacy-engine
# Or pin explicitly (manifest defaults.runtime_identifier or env):
# export CML_RUNTIME_IDENTIFIER='docker.repository.cloudera.com/...'
# python3 scripts/cml/create_scheduled_jobs.py --project ... --upsert --runtime-identifier "$CML_RUNTIME_IDENTIFIER"
```

Swagger: `https://<CML_HOST>/api/v2/swagger.html` · Python client: `pip3 install $CML_HOST/api/v2/python.tar.gz`

## Model deployments via API (`classify_vessel`, `predict_das_object`)

Manifest: [`triton-model-deployments.json`](triton-model-deployments.json) — maps to:

| CML model name | **Model root directory** (required) | Entry file | Function |
|----------------|-------------------------------------|------------|----------|
| `classify_vessel` | `cai-workbench/lidar-vessel-classifier` | `classify.py` | `classify` |
| `predict_das_object` | `cai-workbench/das-cable-classifier` | `predict.py` | `predict` |

**Model root directory** is required in the UI and in the API (`model_root_dir`): it must be the classifier folder (contains `src/`, `model.pkl`, `requirements.txt`), **not** `/home/cdsw` repo root. **Entry file** and **build script** in the manifest are **relative to model root** (e.g. `classify.py`, `cdsw-build.sh`) — the API joins them under `model_root_dir`; do not repeat the folder prefix or you get `…/lidar-vessel-classifier/lidar-vessel-classifier/classify.py`.

```bash
export CML_HOST='https://your-workbench.cloudera.site'
export CML_API_KEY='...'

# Optional: match Project → Runtime (Python 3.13 Standard)
export CML_RUNTIME_IDENTIFIER='docker.repository.cloudera.com/cloudera/cdsw/ml-runtime-pbj-workbench-python3.13-standard:2026.08.3-b4'

# Ensure model.pkl exists (run once per classifier after git pull)
bash cai-workbench/lidar-vessel-classifier/cdsw-build.sh
bash cai-workbench/das-cable-classifier/cdsw-build.sh

python3 scripts/cml/deploy_models.py --project triton --dry-run
python3 scripts/cml/deploy_models.py --project triton
python3 scripts/cml/deploy_models.py --project triton --only classify_vessel
```

API flow: `POST …/models` → `POST …/models/{id}/builds` → `POST …/models/{id}/builds/{build_id}/deployments` (polls until `built` / `deployed`). Each build sets `build_script_path` to the classifier’s `cdsw-build.sh` (installs `joblib`, `laspy`, …). Project root [`cdsw-build.sh`](../../cdsw-build.sh) is a fallback when the API cannot set a custom path.

If deployment logs show `ModuleNotFoundError: joblib`, the build did not run `pip install` — **rebuild** after `git pull` (or set UI build script to `cai-workbench/lidar-vessel-classifier/cdsw-build.sh`).

If **build** succeeds but **POST …/deployments** returns HTTP 500 `context deadline exceeded`, the workbench internal deploy call timed out — retry deploy without rebuilding:

```bash
python3 scripts/cml/deploy_models.py --project triton --only classify_vessel \
  --deploy-only --build-id '<build-uuid-from-log>'
```

Or use the latest `built` build: `--deploy-only` (omit `--build-id`). Use `--build-only` to stop after a successful build.

If retries end with HTTP 500 and **`deployModelNotFound`**, the workbench no longer has a deploy artifact for that **build id** (often after an earlier timeout). Do **not** keep calling `--deploy-only --build-id` for the same UUID. Check the model in the UI for a deployment still coming up; if there is none, run a **new** build and deploy:

```bash
python3 scripts/cml/deploy_models.py --project triton --only classify_vessel
```

If **POST …/builds** fails with **`buildModelNotFound`**, the model name exists in API v2 but not in the workbench (orphaned after failed deploys). Delete and re-register, then build:

```bash
python3 scripts/cml/deploy_models.py --project triton --only classify_vessel --recreate-model
```

When DELETE is supported, this removes the old model and reuses the same name. On sandboxes that return **HTTP 501** for DELETE, the script registers **`classify_vessel_v2`** (or the next free `_vN` name) and leaves the broken entry in the UI for manual cleanup. Override with `--register-as my_model_name`.

Manual alternative: **Models → classify_vessel → Delete** in the UI, then run without `--recreate-model`:

```bash
python3 scripts/cml/deploy_models.py --project triton --only classify_vessel
```

See [`lidar-vessel-classifier/README.md`](../../cai-workbench/lidar-vessel-classifier/README.md) and [`das-cable-classifier/README.md`](../../cai-workbench/das-cable-classifier/README.md).

## Applications via API (`triton-ui`)

Manifest: [`triton-applications.json`](triton-applications.json)

| Application | Script | Subdomain |
|---------------|--------|-----------|
| `triton-ui` | `triton-ui/entry.py` | `triton-ui` |

TRINO / S3 secrets: set on the **project** with [`set_project_environment.py`](set_project_environment.py) (`triton-project.env.local`). The manifest only sets non-secret defaults (`CDSW_APP_POLLING_ENDPOINT=/healthz`, data-engine flags).

**DCS / Ranger / CDP IAM** (only on the **Application** `triton-ui`): [`set_application_environment.py`](set_application_environment.py) + [`triton-application-dcs.env.example`](triton-application-dcs.env.example) → copy to `triton-application-dcs.env.local`:

```bash
python3 scripts/cml/set_application_environment.py \
  --project triton \
  --application triton-ui \
  --env-file scripts/cml/triton-application-dcs.env.local \
  --restart
```

**SOCMINT over OpenSearch (Knox):** set `OPENSEARCH_KNOX_URL` + `OPENSEARCH_KNOX_TOKEN` (+ optional `OPENSEARCH_INDEX`) in the same application env file; `#socmint` then queries `triton_ops_text` via `GET /api/socmint/opensearch/search`.

```bash
export CML_HOST='https://your-workbench.cloudera.site'
export CML_API_KEY='...'
export CML_RUNTIME_IDENTIFIER='docker.repository.cloudera.com/...python3.13-standard:...'

# Persist dist/ + node_modules in project storage (once, or after UI deps change):
bash triton-ui/cdsw-build.sh

python3 scripts/cml/deploy_applications.py --project triton --dry-run
python3 scripts/cml/deploy_applications.py --project triton --upsert
```

API: `POST /api/v2/projects/{id}/applications` (create + start), or `PATCH` + `POST …/restart` with `--upsert`. See [`triton-ui/README.md`](../../triton-ui/README.md) and [`triton-ui/APPLICATION_TROUBLESHOOTING.md`](../../triton-ui/APPLICATION_TROUBLESHOOTING.md).

## Prerequisites

1. **API key:** Cloudera AI → User Settings → **API Keys** → Create (Audience: **API**).
2. **Host:** workbench URL, e.g. `https://ml-xxxxxx.cloudera.site` (no trailing path).
3. **Local secrets file** (never commit):

   ```bash
   cp scripts/cml/triton-project.env.example scripts/cml/triton-project.env.local
   # or SE sandbox: cp scripts/cml/triton-project.env.sample triton-project.env.local
   # edit triton-project.env.local — passwords and API keys
   ```

## Run

```bash
export CML_API_KEY='your-api-key'
export CML_HOST='https://your-workbench.cloudera.site'

python3 scripts/cml/set_project_environment.py \
  --project your-cml-project-name \
  --env-file scripts/cml/triton-project.env.local \
  --dry-run

# then without --dry-run
python3 scripts/cml/set_project_environment.py \
  --project your-cml-project-name \
  --env-file scripts/cml/triton-project.env.local
```

`searchFilter` on the API must be JSON, e.g. `{"name":"triton-lidar"}` — the script builds that from `--project`.

Optional:

- `--project-id <uuid>` if name search is ambiguous.
- `--replace` to overwrite the whole project `environment` map (default **merges** with existing).
- `--use-cmlapi` after `pip3 install $CML_HOST/api/v2/python.tar.gz`.
- `--ca-cert /path/to/ca.pem` for custom TLS (or `CML_CA_CERT`).

## curl equivalent (single key)

```bash
curl -sS -X PATCH \
  -H "Authorization: Bearer $CML_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"environment":{"TRINO_USER":"..."}}' \
  "$CML_HOST/api/v2/projects/$PROJECT_ID"
```

Prefer the Python script to **merge** many keys from `triton-project.env.local`.

## Security

- `*.local.env` and `*cml-secrets*` under this folder are **gitignored**.
- Do not paste production passwords into git, chat, or `triton-project.env.example`.

## Download today’s S3 artifacts (SITREP / LiDAR / DAS)

After prefixes and workload keys are in `triton-project.env.local`:

```bash
aws sso login --profile triton-cdp
./scripts/download-today-s3-artifacts.sh \
  --env-file scripts/cml/triton-project.env.local \
  --profile triton-cdp
```

See [`../download-today-s3-artifacts.md`](../download-today-s3-artifacts.md).
- Applications must **inherit** project environment (or set the same vars on each Application).