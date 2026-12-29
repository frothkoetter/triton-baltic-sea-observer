# NiFi Python processors

Layout:

| Directory | Purpose |
|-----------|---------|
| **`upload/`** | **Sync this folder only** to NiFi `python/extensions/` (Python Auto-Loader / S3). |
| **`tests/`** | Regression tests — not uploaded to NiFi. |
| **`dev/`** | Local LAS export, legacy scripts, `requirements-dev.txt`. |

See **`upload/README.md`** for the file list and roles.

**Migration Python → Java NAR:** [`docs/IMPLEMENTIERUNGSPLAN_JAVA_NAR.md`](docs/IMPLEMENTIERUNGSPLAN_JAVA_NAR.md). **Alternative (external Python → ListenHTTP):** [`docs/ALTERNATIVE_PYTHON_HTTP_INGEST.md`](docs/ALTERNATIVE_PYTHON_HTTP_INGEST.md). **Simulation server (S3 + control loop):** [`sim_server/`](sim_server/).

## Local setup

```bash
cd nifi-processors/dev
python3 -m pip install -r requirements-dev.txt
PYTHONPATH=../upload python3 ../upload/LidarSimulator.py
```

`LidarSimulator.py` needs **laspy** and **pyproj** (in `requirements-dev.txt`; NiFi installs them via `ProcessorDetails.dependencies`).

Each LiDAR run generates **one random vessel type** as EPSG:4326 LAS on Baltic water. About **10%** of runs are **unclassified** (class `0`). Optional **Random Seed** and **Unclassified Fraction** on the processor.

| Error | Fix |
|-------|-----|
| `No module named 'laspy'` | `pip install -r dev/requirements-dev.txt` |
| Wrong **pyroj** package | Uninstall pyroj; `pip install pyproj` |

### Tests

```bash
cd nifi-processors
PYTHONPATH=upload:tests python3 -m unittest discover -s tests -p 'test_*.py' -v
PYTHONPATH=upload:tests python3 tests/test_baltic_ship_routing.py
```

Coast pins live in **`tests/baltic_coast_pins.py`** (tests only).

### Vessel LAS samples (dev)

```bash
cd nifi-processors/dev
PYTHONPATH=../upload python3 export_vessel_samples.py
```

Writes to **`dev/samples/`**. Open in CloudCompare; color by **Classification**.

## NiFi deploy

1. Upload **contents of `upload/`** (flat — no `upload/` prefix on the cluster).
2. Do **not** upload `tests/`, `dev/`, or `test_*.py`.
3. Reload Python extensions after changes.

On NiFi, shared **`upload/requirements.txt`** must stay **empty** (NiFi runs it for every processor). Each processor adds what it needs via **`ProcessorDetails.dependencies`** (`numpy`, `pyproj`, `laspy`, …).

**PutCssVector** (`upload/PutCssVector.py`, **1.2.11**) — the [nifi-css-embeddings](https://github.com/frothkoetter/nifi-css-embeddings) processor. `missing a string 'text' field` on SOCMINT JSONL means the body is `tweet`, not `text`; the processor embeds that field. A stuck `docs.count` of 100 with a climbing `indexing.index_total` means the same `_id`s are overwritten; leave **Document ID Field Name** empty so 1.2.11 hashes each record. Knox HTTP 500 `NonRepeatableRequestException` on `/_bulk` is a chunked bulk body; 1.2.10 posts one document at a time with `Content-Length`. `ModuleNotFoundError: No module named 'azure'` means **azure-core** was not installed (`openai==1.58.1`, `azure-core==1.32.0`, `langchain==0.1.11`, `opensearch-py==2.4.2` on `ProcessorDetails.dependencies`). After a dependency change, delete `/var/opt/nifi/python/work/extensions/PutCssVector/` and start the processor so pip runs. A code-only upgrade reloads with the new version. Details: [`docs/PUT_CSS_VECTOR.md`](docs/PUT_CSS_VECTOR.md).

**TwitterMessageGenerator not loading:** Check `nifi-app.log` for `Failed to load code for Python Processor ... (TwitterMessageGenerator)`.

- **`ModuleNotFoundError: No module named 'socmint_catalog'`** — deploy **`socmint_catalog.py`** next to **`MessengerSimulator.py`** under `python/extensions/` (full `upload/` sync). `MessengerSimulator` adds `python/extensions` to `sys.path` like `STANAGSimulator`; without both files the processor stays invalid.
- **`Failed to install requirements`** — often **`[Errno 28] No space left on device`** while pip installs shared `requirements.txt` into `/var/opt/nifi/python/work/extensions/...`. Fix: empty `requirements.txt` on the NiFi host, delete stale dirs under `.../python/work/extensions/`, redeploy `MessengerSimulator.py` (`dependencies = []`), restart processor.

**DAS cable:** **`upload/DasCableAcousticSimulator.py` 1.2.2** — `Cable Asset` includes **RANDOM**; unique `filename` for PutCDPObjectStore; WGS84 attrs; optional CML **`das-cable-classifier`** (`predict.py`, 11 classes) → `predicted_threat_type` — [`cai-workbench/das-cable-classifier/README.md`](../cai-workbench/das-cable-classifier/README.md), [`docs/DAS_NIFI_AND_UI_FORMAT.md`](../docs/DAS_NIFI_AND_UI_FORMAT.md).

**STANAG:** **`upload/STANAGSimulator.py` 2.0.0** — exercise traffic profiles (`watch_section`, `major_exercise`, …), HQ ↔ unit ↔ unit mixes, `text_bundle` or `ndjson`. Engine: **`stanag_message_engine.py`**. Tests: `tests/test_stanag_message_engine.py`.

**Ship AIS:** **`upload/ShipSimulationRoutesGemini.py`** — civilian `ShipSimulationProcessor`. **`MarineShipSimulator` 1.8.0** — German Navy mission pattern (`ship.simulation.route` = `german_navy_missions`): home bases Kiel / Wilhelmshaven / Eckernförde / Warnemünde, Baltic or coastal patrol 1–4 weeks, configurable port stay. NiFi properties: **Mission Eligible Fraction** (default `0.65`), **Port Stay Days** (`2`), **Home Port Departure Probability** (`0.10` — idle units at home sortie over time; without this, ~⅔ of the fleet stayed anchored forever), **Anchor Probability**. Delete `/tmp/marineship_state.json` (and bump any property) after upgrading from 1.7.x / harbor-hopping 1.6.x.

**Route state reset:** Include **`upload/BalticShipRouteStateReset.py`** (**1.2.0**) in the sync bundle (with `baltic_ship_sim_state.py`, `marine_fleet_registry.py`). With **Dump State To Payload** = true (default), each run embeds pre-reset `/tmp` JSON under `snapshots` in the outgoing FlowFile, then deletes or clears routes—useful when the NiFi pod `/tmp` is not reachable.

**LiDAR disk:** Failed pip installs often trace to **`No space left on device`** under `/var/opt/nifi/python/work/extensions/`. Keep **`requirements.txt`** minimal; prune stale venv dirs. **LidarSimulator** does not keep `.las` on disk (temp dir only); full queues or a full **content repository** cause `FlowFileAccessException` — see [`docs/LIDAR_NIFI_DISK.md`](docs/LIDAR_NIFI_DISK.md).

**Russian Baltic Fleet:** `upload/RusFleetPositionSimulator.py` with `rus_fleet_registry.py` / `rus_fleet_sim_engine.py`. FlowFile attribute `ship.simulation.route` = `rus_fleet_positions`; state `/tmp/rus_fleet_state.json`. Reset via **Reset RUS Fleet State** on `BalticShipRouteStateReset`. Details in `upload/README.md`.

**North Sea ↔ Baltic trade:** `upload/NorthSeaBalticTradeSimulator.py` (**1.0.0**) — `north_sea_baltic_trade`, default **1000** ships, MMSI **311040001+**, moored fast-path + hub↔port route cache. State `/tmp/nsb_trade_state.json`. Benchmark `tests/benchmark_nsb_trade_runtime.py`. **`ships`**: run `dev/generate_nsb_ships_sql.py` or `cdw-analyse/ships_nsb_trade_1000.sql`.

**German fishing boats:** `upload/FishingBoatSimulator.py` (**1.0.0**) with `fishing_fleet_registry.py` / `fishing_boat_mission_engine.py`. Route attribute `ship.simulation.route` = `german_fishing_tours`. NiFi property **Number of Fishing Boats** (default **10**, max 20). State `/tmp/fishing_boat_state.json`. Reset via **Reset Fishing Boat State** on `BalticShipRouteStateReset` **1.2.0**. LiDAR type **`fishing_boat`** (LAS class **11**; class **10** is sea surface only) in `LidarSimulator` **4.5.1** — property **Target Vessel Type** = `fishing_boat` to force every file.

**Ghost processor:** If the flow references an old bundle (e.g. **1.2.9**), set **`ShipSimulationProcessor`** to **1.3.0** and remove obsolete extension files from the node.

**Simulation Control (geplant):** Szenarien Standard / Vollstopp / Anker / Heimathafen per Command Store — [`../docs/IMPLEMENTIERUNGSPLAN_SIM_CONTROL.md`](../docs/IMPLEMENTIERUNGSPLAN_SIM_CONTROL.md).
