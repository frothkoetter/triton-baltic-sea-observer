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
| Job environment overrides | `environment` object `{ "KEY": "value" }` (not the project-env JSON string) |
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

## Prerequisites

1. **API key:** Cloudera AI → User Settings → **API Keys** → Create (Audience: **API**).
2. **Host:** workbench URL, e.g. `https://ml-xxxxxx.cloudera.site` (no trailing path).
3. **Local secrets file** (never commit):

   ```bash
   cp scripts/cml/triton-project.env.example scripts/cml/triton-project.env.local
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