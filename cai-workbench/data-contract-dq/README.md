# Data contract DQ — CML Python / Spark (not CDE Airflow)

Runs **ODCS-style contract checks** for **UC1** and **UC2** as **Cloudera AI scheduled jobs**. Validation uses **Trino** (default) and optional **PySpark** on Iceberg — aligned with the agentic governance pattern, but **without** deploying CDE Airflow DAGs from [data-quality-cde-mcp-server](https://github.com/frothkoetter/data-quality-cde-mcp-server).

| Concern | This module | data-quality-cde-mcp-server |
|---------|-------------|-------------------------------|
| Scheduler | **CML** `cml_job.py` | CDE Airflow |
| UC1 / UC2 coupling | `DQ_PROFILE`, `DQ_CONTRACT_GATE` | Separate deploy |
| Spark | `DQ_EXECUTION_MODE=spark\|both` | `execution_mode=spark` child job |
| Atlas / Ranger | Use MCP servers from an agent; artifacts gate pipelines here |

## CML scheduled jobs

| Cron (example) | Script | Job env |
|----------------|--------|---------|
| `58 * * * *` | `cai-workbench/data-contract-dq/cml_job.py` | `DQ_PROFILE=uc1` |
| `4 * * * *` | same | `DQ_PROFILE=uc2` |

Runs **after** Trino batch (`TRINO_JOB=outliers`) and **before** UC1 (`:00`) / UC2 (`:05`). See [`../CML_UC_JOBS_SETUP.md`](../CML_UC_JOBS_SETUP.md).

**Build once:** `bash cai-workbench/data-contract-dq/cdsw-build.sh`

### Environment

| Variable | Default | Purpose |
|----------|---------|---------|
| `DQ_PROFILE` | `all` | `uc1`, `uc2`, or `uc1,uc2` |
| `DQ_EXECUTION_MODE` | `trino` | `trino`, `spark`, or `both` |
| `DQ_CONTRACT_GATE` | off | `1` on UC1/UC2 jobs to abort when latest DQ failed |
| `DQ_CONTRACT_GATE_ALLOW_MISSING` | off | `1` = allow UC run if `latest_*.json` missing (still blocks on fail/stale) |
| `DQ_GATE_MAX_AGE_MINUTES` | `120` | Stale artifact threshold |
| `DQ_FAIL_ON_VIOLATION` | `1` | Exit code for CML |
| `DQ_ARTIFACTS_DIR` | `…/artifacts` | `latest_uc1.json`, `latest_uc2.json` |
| `TRINO_*` / `LAGEBILD_TRINO_*` | — | Same as other CAI jobs |

**Spark (optional):** `pyspark` on the engine; `DQ_SPARK_CONF_JSON` for Iceberg catalog extras.

## Contracts

- [`contracts/uc1.contract.json`](./contracts/uc1.contract.json) — `lagebild`, `vessel_outliers`
- [`contracts/uc2.contract.json`](./contracts/uc2.contract.json) — `nba_incidents`, `ships`

Edit JSON and re-run; Atlas registration remains optional via [data-contract-mcp-server](https://github.com/frothkoetter/data-contract-mcp-server).

## Local smoke

```bash
cd cai-workbench/data-contract-dq
export TRINO_USER=… TRINO_PASSWORD=… TRINO_HOST=…
python3 run_contract_dq.py   # or DQ_PROFILE=uc1 cml_job.py
python3 -m unittest tests.test_contract_sql -v
```

## UC1 / UC2 gates

When `DQ_CONTRACT_GATE=1` on the situation-awareness or next-best-action job, the pipeline reads `artifacts/latest_uc1.json` / `latest_uc2.json` before running.

**Order:** schedule **DQ jobs** (`:58` UC1, `:04` UC2) *before* enabling the gate on UC1 (`:00`) / UC2 (`:05`). On first deploy, either run DQ once in a Session or set `DQ_CONTRACT_GATE_ALLOW_MISSING=1` until artifacts exist.