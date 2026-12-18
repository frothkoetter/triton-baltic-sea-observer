# Situation awareness (Lagebild)

**CML job setup (UC1 + UC2):** [`../CML_UC_JOBS_SETUP.md`](../CML_UC_JOBS_SETUP.md)

Modular Cloudera AI Workbench project for **Baltic maritime situation pictures**: query `defense.lagebild`, summarise for LLM context, generate Mistral reports, PDF artifacts, and 24h/48h comparisons.

## Quickstart (notebook)

On CML, `CDSW_WORKING_DIRECTORY` is often **unset** or `/` — do **not** use `cd "$CDSW_WORKING_DIRECTORY/..."` alone.

```bash
# From any session (recommended):
bash "$(find ~ -maxdepth 5 -path '*/situation-awareness/run-from-session.sh' 2>/dev/null | head -1)" --use-sample --skip-llm
# Or if repo is at /home/cdsw (typical):
cd /home/cdsw/cai-workbench/situation-awareness
bash run-from-session.sh --use-sample --skip-llm
```

```bash
cd cai-workbench/situation-awareness
./cdsw-build.sh
export LAGEBILD_USE_SAMPLE=1   # offline without CML connection
jupyter notebook lagebild.ipynb
```

With a live cluster: set `LAGEBILD_CONNECTION_NAME` to your **Trino** or legacy **Impala** data connection, configure `LAGEBILD_LLM_BASE_URL` + `LAGEBILD_API_KEY` (or JWT at `LAGEBILD_JWT_PATH`), then run the notebook without `LAGEBILD_USE_SAMPLE`.

## Hourly job (CML / CDSW)

| Field | Value |
|-------|--------|
| Type | **Scheduled Job** |
| **Python script** (CML wählt nur `.py`) | **`cml_job.py`** in this folder (alternativ `entry.py`) |
| **Kernel** | Python 3 / ML Runtime |
| **Build** | `bash cdsw-build.sh` oder `pip install -r requirements.txt` (**nach Runtime-Wechsel z. B. Python 3.13 erneut**) |
| **UC1 deps** | PDF braucht **`fpdf2`** (Import `from fpdf import FPDF`) — steht in `requirements.txt` |
| **Argumente** | Keine — alles über **Job Environment** (siehe `.env.example`) |
| Schedule | `0 * * * *` |

Session: `python3 cml_job.py` aus diesem Ordner (nach `git pull`).

**Job-Modus:** Wenn das Log `Cell In[…]` und `No module named 'run_hourly'` zeigt, führt CML **Notebook-Zellen** aus, nicht das ganze Skript. Im Job: **Script** = `cml_job.py`, **nicht** „Python 3“-Editor/Run-all-cells; Kernel = Python 3 **Scheduled** (kein interaktives Notebook).

If the log shows `Cell In[8]`, `cml_root`, or `__file__ is not defined`, the job runs as a **notebook cell**. Fix: job command `bash run-from-session.sh` (absolute: `bash /home/cdsw/cai-workbench/situation-awareness/run-from-session.sh`).

`SystemExit: 0` + **Engine exited with status 1** ⇒ Jupyter-Kernel; der Job war oft **erfolgreich**, wird aber als Failure gewertet. Use `bash run-from-session.sh` (newer code avoids raising exit 0 in-kernel).

Optional flags: `python run_hourly.py --use-sample` (offline), `python run_hourly.py --skip-llm` (PDF shell without model).

Enable SQL persistence: `LAGEBILD_INSERT_SQL=1` (writes to `defense.Situation_Awareness_Summary`).

## PDF (NATO SITREP — ADatP-03 / APP-11 Joint Maritime)

Each run writes `artifacts/reports/nato_sitrep_<timestamp>.pdf` in **Combined Joint Task Force** style:

- **APP-11 message prologue** (`OPER/`, `MSGID/SITREP/…`, `REF/`, `ORDOC/`, trailing `GENTEXT/REMARKS/…`) in Courier, plus classification banner, DTG, precedence, and the four-column situation summary table.
- **J-staff narrative (J2–J6)** from the LLM: enemy situation (maritime / air / assessment / SOCMINT), own operations, logistics, C2/comms (incl. GPS jamming), commander’s assessment, and hotspot/sanctions annex tables.
- **Graphic annexes** (after narrative): Baltic harbour map, data-visualization composite, and Zebra-style Δ analytics — same Trino `lagebild` data as before.

Companion plain text (`.txt`) repeats the APP-11 prologue plus markdown body. Visual reference: [`templates/nato_sitrep_reference.pdf`](templates/nato_sitrep_reference.pdf).

Optional: `LAGEBILD_ADATP_OPER`, `LAGEBILD_MSGID_UNIT`, `LAGEBILD_ADATP_REF` (see `.env.example`).

**Live Trino column shapes:** `src/lagebild_viz_prep.normalize_lagebild_frame` standardizes harbour/source/timestamp names and infers **severity** from `details` text when Trino omits a severity column. Source labels are rolled up for pies/radar (tail → **Other**; small **SOCMINT** slices may fold into **Other**). On a **first run** with comparison text that is not delta-shaped, chart panel 4 falls back to **Events by data source (stacked)** instead of an empty delta panel.

Optional overrides: `LAGEBILD_CLASSIFICATION`, `LAGEBILD_THEATRE`, `LAGEBILD_PRECEDENCE`, `LAGEBILD_PRECEDENCE_ESCALATED` (defaults to `FLASH / IMMEDIATE` when comparison contains `ESCALATED`).

## Data sources

| Engine | View (snapshot) | View (24h stream) |
|--------|-----------------|-------------------|
| Impala (legacy) | `defense.lagebild` | `defense.lagebild_all_events` |
| Trino / Iceberg | `iceberg.defense.lagebild` | `iceberg.defense.lagebild_all_events` |

**`defense.lagebild`** keeps the latest row per entity and harbour (24h window). **`defense.lagebild_all_events`** emits every qualifying row in that window (higher volume for AIS/Marine/RUS and all GPS jamming events). **`AIS_Outlier`** rows come from `vessel_outliers` (see [`cai-workbench/trino-jobs`](../trino-jobs/README.md) for the hourly Trino job). Compare counts with [`cdw-analyse/lagebild_volume_compare.sql`](../../cdw-analyse/lagebild_volume_compare.sql). Enable the stream in this pipeline with `LAGEBILD_ALL_EVENTS=1` or `LAGEBILD_VIEW=lagebild_all_events`.

Default SQL loads **all Baltic harbours** from `defense.baltic_sea_harbours` plus offshore rows (`harbour_name IS NULL`) and explicit feeds (`GPS_Jammer`, `REF` area violations, `RUS_Fleet`, **`SocialMedia` / SOCMINT** from `social_media_messages`). Set `LAGEBILD_GERMAN_ONLY=1` to restore the former German-only harbour filter (SOCMINT rows still included via `Data_Source='SocialMedia'`). Override entirely with `LAGEBILD_SQL`.

**LLM geography:** **Baltiysk** is **Russia** (Kaliningrad), not a German port — prompts and `harbour_country` / `harbour_affiliation` columns ground the model. If the draft still mislabels ports, **`LAGEBILD_GEO_REWRITE=1`** (default) runs a **second LLM pass** plus regex fallback; logs: `INFO: geography rewrite …`.

Offline sample: `cai-workbench/data/lagebild/sample_lagebild.csv`.

## Environment variables

See [`.env.example`](.env.example). Key settings:

| Variable | Purpose |
|----------|---------|
| `LAGEBILD_CONNECTION_NAME` | CML data connection |
| `LAGEBILD_TRINO_CATALOG` | `iceberg` for Trino; empty for Impala names |
| `LAGEBILD_SQL` | Optional query override |
| `LAGEBILD_GERMAN_ONLY` | `1` = German harbours only (legacy default SQL) |
| `LAGEBILD_ALL_EVENTS` | `1` = query `lagebild_all_events` (full 24h stream) |
| `LAGEBILD_VIEW` | Override Trino/Impala view name (e.g. `lagebild_all_events`) |
| `LAGEBILD_LLM_BASE_URL` | Model serving OpenAI-compatible base URL |
| `LAGEBILD_MODEL_ID` | Default Mistral 7B instruct |
| `LAGEBILD_API_KEY` / `LAGEBILD_JWT_PATH` | Auth |
| `LAGEBILD_MAX_CHAR_LIMIT` | Markdown table char budget (~32k) |
| `LAGEBILD_INSERT_SQL` | Gate bulk insert |

Reports land in `artifacts/reports/` (`latest.pdf`, `index.json`).

### Object storage (triton-ui)

Set in the **hourly job** environment (and mirror on the NATO UI Application):

| Variable | Purpose |
|----------|---------|
| `LAGEBILD_S3_UPLOAD` | `1` to upload after each run |
| `LAGEBILD_S3_PREFIX` | e.g. `s3a://bucket/path/situation-awareness/reports/` |
| `S3_WORKLOAD_USER` / `S3_WORKLOAD_PASSWORD` | CDP workload access key + secret |

Uploads: PDF, PNGs, text, per-run JSON, `index.json`, `latest.pdf`. **triton-ui** tab **SITREP** (`#sitrep`) reads the same prefix via `SITREP_S3_PREFIX`.

## Tests

```bash
cd cai-workbench/situation-awareness
pip install -r requirements.txt   # includes cartopy for geographic harbour map; works without network at render time
python -m unittest discover -s tests -p 'test_*.py'
```

## Layout

```
situation-awareness/
  lagebild.py          # run_pipeline()
  run_hourly.py        # CML job entry
  lagebild.ipynb       # Demo notebook
  src/                 # data_access, prompts, llm_client, report_pdf, lagebild_viz_prep, lagebild_zebra, config
  tests/
```

Architecture: see project docs `situation-awareness-architecture.md` in Cursor Project store.
