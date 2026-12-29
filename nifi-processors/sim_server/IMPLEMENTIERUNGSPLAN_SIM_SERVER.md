# Implementierungsplan: Triton Simulation Server → S3 → NiFi ListenHTTP

Stand: Dezember 2026. Ersetzt **NiFi Python extensions** und **CML Job Scheduler** für Simulatoren durch einen **dauerhaft laufenden Python-Dienst** mit **Control-API** (Pause / Resume / Stop / Shutdown).

## 1. Ziele

| # | Ziel |
|---|------|
| G1 | **LiDAR** (`.las`) und **DAS** (`.h5`) zuerst nach **S3**; NiFi erhält nur **JSON** mit `s3_uri` + Metadaten-Attribute. |
| G2 | **AIS/STANAG/SOCMINT** (optional): NDJSON/Text direkt im HTTP-Body (klein). |
| G3 | **Endlosschleife** mit konfigurierbaren Intervallen; Steuerung über **HTTP Control API**, nicht CML Cron. |
| G4 | Gleiche Simulationslogik wie heute: Import aus [`../upload/`](../upload/). |

## 2. Architektur

```mermaid
flowchart TB
  subgraph sim_pod [Simulation Server Process]
    CTL[Control API :8765]
    SUP[Supervisor loop]
    L[lidar adapter]
    D[das adapter]
    A[ais adapter]
    S3u[S3 upload]
    EM[NiFi emit client]
    CTL --> SUP
    SUP --> L --> S3u
    SUP --> D --> S3u
    SUP --> A
    S3u --> EM
    L --> EM
    D --> EM
    A --> EM
  end
  S3[(S3 Object Store)]
  NIFI[NiFi ListenHTTP]
  S3u --> S3
  EM -->|POST JSON| NIFI
  NIFI --> UA[UpdateAttribute / Route]
  UA --> ICE[Iceberg / InvokeHTTP / …]
```

### Pro Tick (LiDAR / DAS)

1. Adapter ruft bestehende Engine auf (`build_single_vessel_points` / `generate_das_batch`).
2. Bytes → `put_object` → `s3a://{bucket}/{prefix}{filename}`.
3. `POST` an `{NIFI_INGEST_URL}` mit JSON (siehe §4).
4. NiFi: `ListenHTTP` → `EvaluateJsonPath` / `AttributesFromJSON` → setzt `hadoop.file.url`, `das.*`, `lidar.*` → bestehende Downstream-Kette.

## 3. Komponenten (Repo)

| Pfad | Rolle |
|------|--------|
| [`triton_sim/main.py`](triton_sim/main.py) | Entry: Control-Thread + Supervisor |
| [`triton_sim/supervisor.py`](triton_sim/supervisor.py) | Endlosschleife, Pause, per-Sim-Timer |
| [`triton_sim/control_api.py`](triton_sim/control_api.py) | REST Steuerung |
| [`triton_sim/nifi_emit.py`](triton_sim/nifi_emit.py) | HTTP Client → NiFi |
| [`triton_sim/s3_upload.py`](triton_sim/s3_upload.py) | S3 upload + URI |
| [`triton_sim/config.py`](triton_sim/config.py) | YAML + Env |
| [`triton_sim/adapters/lidar.py`](triton_sim/adapters/lidar.py) | LiDAR tick |
| [`triton_sim/adapters/das.py`](triton_sim/adapters/das.py) | DAS tick |
| [`triton_sim/adapters/ais.py`](triton_sim/adapters/ais.py) | AIS NDJSON tick (optional) |
| [`config.example.yaml`](config.example.yaml) | Vorlage |
| [`Dockerfile`](Dockerfile) | Optional K8s |

Start (Entwicklung):

```bash
cd nifi-processors/sim_server
python3 -m pip install -r requirements.txt
export PYTHONPATH="$(pwd)/../upload:$(pwd)"
export SIM_CONFIG=config.example.yaml
python3 -m triton_sim.main
```

## 4. NiFi-Ingest-Vertrag

**Content-Type:** `application/json`  
**Authorization:** `Bearer {NIFI_INGEST_TOKEN}` (wenn ListenHTTP / Reverse-Proxy es verlangt)

### 4.1 LiDAR (S3-Zeiger)

```json
{
  "schema": "triton/nifi-ingest/v1",
  "simulator": "lidar",
  "content_type": "application/json",
  "body": {
    "s3_uri": "s3a://bucket/prefix/scan_20251204T120000Z_abc.las",
    "lidar.filename": "scan_20251204T120000Z_abc.las",
    "lidar.point_count": "12450",
    "lidar.vessel_type": "fishing_boat",
    "lidar.center.lat": "54.32",
    "lidar.center.lon": "13.08"
  },
  "attributes": {
    "mime.type": "application/json",
    "format": "lidar_s3_pointer",
    "simulator.source": "triton_sim_server",
    "hadoop.file.url": "s3a://bucket/prefix/scan_20251204T120000Z_abc.las"
  }
}
```

NiFi-Flow (neu oder erweitert):

1. `ListenHTTP` — Listening Path `/triton/ingest/sim`
2. `EvaluateJsonPath` — `$.attributes.*` → FlowFile-Attribute (oder ExecuteScript einmalig)
3. `RouteOnAttribute` — `simulator` = `lidar` | `das` | `ais`
4. LiDAR-Zweig: ggf. **kein** erneutes PutCDPObjectStore (Datei schon in S3); direkt `ReplaceText` / Classifier-JSON wie Showcase, mit `s3_uri` aus JSON.

### 4.2 DAS (S3-Zeiger)

```json
{
  "schema": "triton/nifi-ingest/v1",
  "simulator": "das",
  "content_type": "application/json",
  "body": {
    "s3_uri": "s3a://bucket/prefix/das_balticconnector_6seg_….h5",
    "segment_index": "2",
    "das.cable.asset": "BALTICCONNECTOR"
  },
  "attributes": {
    "mime.type": "application/json",
    "format": "das_s3_pointer",
    "das.schema": "triton/das-cable/v1",
    "das.cable.asset": "BALTICCONNECTOR",
    "das.segment.index": "2",
    "hadoop.file.url": "s3a://…",
    "filename": "das_….h5"
  }
}
```

Downstream InvokeHTTP zum DAS-Modell: Body `{"request":{"uri":"…","segment_index":"2"}}` wie [`das-cable-classifier/NIFI_INVOKEHTTP.md`](../../cai-workbench/das-cable-classifier/NIFI_INVOKEHTTP.md).

### 4.3 AIS (klein, optional)

`content_type`: `application/x-ndjson` — Feld `body_text` mit NDJSON; Attribute `ship.simulation.route`, etc.

## 5. Control API

Bind: `control.bind` in YAML (Default `127.0.0.1:8765`). Header: `Authorization: Bearer {SIM_CONTROL_TOKEN}`.

| Methode | Pfad | Body | Wirkung |
|---------|------|------|---------|
| GET | `/health` | — | `{"ok": true}` |
| GET | `/v1/status` | — | `state`, pro Simulator: `enabled`, `last_tick`, `last_error`, `ticks` |
| POST | `/v1/control` | `{"command":"pause"}` | Global pause |
| POST | `/v1/control` | `{"command":"resume"}` | Global resume |
| POST | `/v1/control` | `{"command":"stop"}` | Stop loop (Prozess läuft, kein Tick) |
| POST | `/v1/control` | `{"command":"start"}` | Nach `stop` wieder starten |
| POST | `/v1/control` | `{"command":"shutdown"}` | Sauberer Exit (SIGTERM nach Flush) |
| POST | `/v1/simulators/{name}` | `{"enabled":false}` | Ein Simulator an/aus |
| POST | `/v1/simulators/{name}/tick` | — | **Ein** manueller Tick (Debug) |

**State machine (global):** `running` → `paused` → `stopped` → `shutdown`.

## 6. Konfiguration

Siehe [`config.example.yaml`](config.example.yaml). Wichtige Env-Overrides:

| Env | Bedeutung |
|-----|-----------|
| `SIM_CONFIG` | Pfad zur YAML |
| `SIM_CONTROL_TOKEN` | Control API Bearer |
| `NIFI_INGEST_URL` | z. B. `https://nifi-ingest…/triton/ingest/sim` |
| `NIFI_INGEST_TOKEN` | Bearer für NiFi |
| `SIM_S3_BUCKET` | Ziel-Bucket |
| `SIM_STATE_DIR` | AIS-Staat (`ship_state.json`, …) |

## 7. Deployment (ohne CML Scheduler)

| Option | Beschreibung |
|--------|--------------|
| **K8s Deployment** | 1 Replica, `liveness` → `/health`, PVC für `SIM_STATE_DIR` |
| **systemd** | `triton-sim-server.service`, `Restart=on-failure` |
| **Docker Compose** | Neben NiFi-Netzwerk, `extra_hosts` |

**Nicht:** CML `create_scheduled_jobs.py` — der Server **ist** der Scheduler.

Ressourcen: LiDAR/DAS CPU-bound; 1–2 Cores, 2–4 GiB RAM; S3-Netzwerk zum CDP Object Store.

## 8. Phasen

| Phase | Lieferung | Akzeptanz |
|-------|-----------|-----------|
| **S1** | Server + LiDAR + DAS + Control API (dieses Paket) | Manueller Tick → S3-Objekt + HTTP 2xx von NiFi |
| **S2** | NiFi Flow `ListenHTTP` + Route LiDAR/DAS | Showcase ohne `LidarSimulator`/`DasCable`-Python-Processor |
| **S3** | AIS + STANAG Adapter | NDJSON an gleichen Endpoint |
| **S4** | K8s Helm/manifest, Metrics (`/v1/status` Prometheus text) | Soak 48h |

## 9. Tests

```bash
cd nifi-processors/sim_server
PYTHONPATH=../upload:. python3 -m pytest tests/ -q
```

- Unit: S3 URI builder, JSON envelope
- Integration (optional): `NIFI_INGEST_URL` mock (`httpbin.org/post`)

## 10. Risiken

| Risiko | Mitigation |
|--------|------------|
| NiFi mapping JSON → Attribute | Einmal `JoltTransformJSON` oder kleines `ExecuteScript` |
| S3 Credentials auf Sim-Pod | CDP workload identity / gleiche Keys wie NiFi Connection |
| Doppel-Upload (Sim + PutCDPObjectStore) | LiDAR-Flow nach Migration **ohne** zweites Put |
| Server-Ausfall | K8s restart; Lücken in Zeitreihe akzeptabel für Demo |

## 11. NiFi-Flow-Anpassung (`proj_triton_showcase-version-9`)

**Referenz-Export:** [`../../nifi-flow/proj_triton_showcase-version-9.json`](../../nifi-flow/proj_triton_showcase-version-9.json)  
**Root Process Group:** `proj_triton_showcase`

### 11.1 Ist-Übersicht (Python-Simulatoren)

| Process Group | Trigger | Python processor | Downstream (Kurz) |
|---------------|---------|------------------|-------------------|
| **LiDar Simulation** | `GenerateFlowFile` **10 min** | `LidarSimulator` | PutCDPObjectStore → UpdateAttribute → ReplaceText → **ML Model Vessel Classifier** (InvokeHTTP) → EvaluateJsonPath → AttributesToJSON → MergeContent → PutIceberg |
| **DAS Simulation** | `GenerateFlowFile` **1 min** | `DasCableAcousticSimulator` | PutCDPObjectStore → ReplaceText `{}` → UpdateAttribute → ReplaceText (classifier JSON) → **ML Model DAS Classifier** → EvaluateJsonPath → AttributesToJSON → MergeContent → PutIceberg |
| AIS Event Simulator | 1 min (+ routes) | Ship / Fishing / NSB Trade | Kafka + Iceberg |
| RUSFleetSimulator | GenerateFlowFile | RusFleet… | Iceberg / Kafka |
| MarineShipSimulator | GenerateFlowFile | Marine + STANAG | Kafka + Iceberg |
| Social Media / GPS / Buoj | GenerateFlowFile | Twitter / GPS / Buoy | Kafka / Iceberg |
| SimulationResetState | manuell | BalticShipRouteStateReset | — |

**Phase S2 (dieses Projekt)** betrifft zuerst **LiDar Simulation** und **DAS Simulation** (S3 bereits durch Sim-Server). Andere PGs können in **S3** folgen (gleicher Ingest-Pfad, `simulator`-Routing).

### 11.2 Zielbild (gemeinsamer Ingest)

Neue Process Group auf Root-Ebene (oder eine PG pro Lane — empfohlen: **eine** PG `Triton Sim Ingest`):

```mermaid
flowchart LR
  HTTP[ListenHTTP /triton/ingest/sim]
  RT[RouteOnAttribute simulator]
  LID[LiDAR branch]
  DASb[DAS branch]
  HTTP --> EXP[EvaluateJsonPath envelope]
  EXP --> RT
  RT -->|lidar| LID
  RT -->|das| DASb
```

**ListenHTTP** (Standard-NAR):

| Property | Wert |
|----------|------|
| Listening Port | z. B. Parameter `#{triton.sim.ingest.port}` oder fest 9443 (TLS über Reverse-Proxy) |
| Base Path | `/triton/ingest/sim` |
| HTTP Context Map | optional für Authorization-Header |
| Allowed Paths | `/triton/ingest/sim` |

Ingress-URL muss zu `NIFI_INGEST_URL` im Sim-Server passen (inkl. Pfad).

### 11.3 Envelope → FlowFile (alle Lanes)

Direkt nach `ListenHTTP` (Content = POST-JSON):

**Processor `EvaluateJsonPath`** (oder `AttributesFromJSON` auf Body, falls ihr den Body als Attribut haltet):

| Attribut | JsonPath |
|----------|----------|
| `simulator` | `$.simulator` |
| `format` | `$.attributes.format` |
| `hadoop.file.url` | `$.attributes.hadoop.file.url` |
| `mime.type` | `$.attributes.mime.type` |
| `lidar.vessel_type` | `$.body.lidar.vessel_type` oder `$.attributes.lidar.vessel_type` |
| `lidar.center.lat` | `$.body.lidar.center.lat` |
| `lidar.center.lon` | `$.body.lidar.center.lon` |
| `lidar.point_count` | `$.body.lidar.point_count` |
| `lidar.classification` | `$.body.lidar.classification` |
| `lidar.vessel_name` | `$.body.lidar.vessel_name` |
| `lidar.heading_deg` | `$.body.lidar.heading_deg` |
| `das.cable.asset` | `$.attributes.das.cable.asset` |
| `das.segment.index` | `$.attributes.das.segment.index` |
| `das.chainage_m` | `$.attributes.das.chainage_m` |
| `das.threat_class` | `$.attributes.das.threat_class` |
| `filename` | `$.attributes.filename` |
| … | weitere `das.*` aus Sim-Server [`adapters/das.py`](triton_sim/adapters/das.py) |

**ReplaceText** (optional): FlowFile-Content auf `{}` setzen (wie DAS-Zweig nach PutCDP), damit InvokeHTTP nur JSON im Body hat.

**RouteOnAttribute:** `simulator` ∈ `lidar` | `das` | `ais` → Ausgang zu jeweiliger PG oder Fork innerhalb Ingest-PG.

---

### 11.4 Änderungen PG **LiDar Simulation** (version-9)

**Aktuelle Kette (version-9):**

```
GenerateFlowFile (10 min)
  → LidarSimulator
  → PutCDPObjectStore (#{s3 lidar Directory})
  → UpdateAttribute (center_lat, vessel_type, hadoop_file_url, …)
  → ReplaceText (classifier: s3_uri=${hadoop.file.url})
  → ML Model Vessel Classifier (#{Lidar Classifier URL})
  → EvaluateJsonPath (predicted_vessel_type, model_confidence)
  → AttributesToJSON → MergeContent → PutIceberg
```

**Ziel-Kette (nach Migration):**

```
ListenHTTP / Fork from Triton Sim Ingest (simulator=lidar)
  → [NEU] EvaluateJsonPath ingest (falls nicht zentral erledigt)
  → UpdateAttribute (UNVERÄNDERT — gleiche Property-Zuordnung)
  → ReplaceText (UNVERÄNDERT)
  → ML Model Vessel Classifier (UNVERÄNDERT)
  → EvaluateJsonPath (UNVERÄNDERT)
  → AttributesToJSON → MergeContent → PutIceberg (UNVERÄNDERT)
```

| Aktion | Processor | Anmerkung |
|--------|-----------|-----------|
| **Stoppen + entfernen** | `GenerateFlowFile` | Scheduler liegt im Sim-Server (`interval_seconds: 60` o. ä.) |
| **Stoppen + entfernen** | `LidarSimulator` | Logik extern |
| **Stoppen + entfernen** | `PutCDPObjectStore` | LAS liegt bereits unter `hadoop.file.url` (Sim-Server-Upload); **kein** zweites Upload |
| **Beibehalten** | `UpdateAttribute` | Erwartet weiterhin `${lidar.*}` + `${hadoop.file.url}` auf dem FlowFile |
| **Beibehalten** | `ReplaceText` | `{"accessKey":"#{Lidar Classification Access Key}","request":{"s3_uri":"${hadoop.file.url}"}}` |
| **Beibehalten** | `ML Model Vessel Classifier`, `EvaluateJsonPath`, `AttributesToJSON`, `MergeContent`, `PutIceberg` | Parameter Context unverändert |

**Neue Verbindung:** Ausgang `lidar` der Ingest-Route → Eingang von `UpdateAttribute` (oder vorherige EvaluateJsonPath-Stufe).

**S3-Prefix:** Sim-Server `prefix_lidar` sollte in dasselbe Bucket/Prefix zeigen wie früher `#{s3 lidar Directory}` (Objekte weiterhin für UI / Classifier erreichbar).

**Timing:** Showcase hatte **10 min** NiFi-Timer; Sim-Server kann `60s` nutzen — bewusst entscheiden (Demo-Frequenz).

---

### 11.5 Änderungen PG **DAS Simulation** (version-9)

**Aktuelle Kette:**

```
GenerateFlowFile (1 min)
  → DasCableAcousticSimulator
  → PutCDPObjectStore (#{s3 das directory})
  → ReplaceText → `{}` (leerer Body, Attribute vom Simulator/PutCDP)
  → UpdateAttribute (cable_asset, segment_index, threat_class, hadoop_file_url, …)
  → ReplaceText (classifier JSON mit s3_uri)
  → ML Model DAS Classifier (#{DAS Classifier URL})
  → EvaluateJsonPath (predicted_threat_type, model_confidence)
  → AttributesToJSON → MergeContent → PutIceberg
```

**Ziel-Kette:**

```
ListenHTTP / Fork (simulator=das)
  → EvaluateJsonPath ingest (alle das.* + hadoop.file.url + filename)
  → ReplaceText `{}` (wie bisher fd50eba4-Zweig)
  → UpdateAttribute (UNVERÄNDERT)
  → ReplaceText classifier (UNVERÄNDERT)
  → ML Model DAS Classifier → … (UNVERÄNDERT)
```

| Aktion | Processor |
|--------|-----------|
| **Entfernen** | `GenerateFlowFile`, `DasCableAcousticSimulator`, `PutCDPObjectStore` |
| **Beibehalten** | beide `ReplaceText`, `UpdateAttribute`, InvokeHTTP, EvaluateJsonPath, Merge, Iceberg |

**Classifier-Body** bleibt:

```json
{"accessKey":"#{DAS Classification Access Key}","request":{"s3_uri":"${hadoop.file.url}"}}
```

Optional `segment_index` aus Attribut `${das.segment.index}` per zweites ReplaceText-Feld oder erweitertes Replacement Template (falls Modell Segment braucht — siehe NIFI_INVOKEHTTP-Doku).

**S3:** `prefix_das` = früheres `#{s3 das directory}`.

---

### 11.6 Spätere PGs (Phase S3, gleiches Muster)

| PG | Entfernen | Ingest `simulator` | Downstream |
|----|-----------|-------------------|------------|
| AIS Event Simulator | GFF + Ship/NSB/Fishing Python | `ais` (+ `ship.simulation.route` Attribut) | bestehende RouteOnAttribute / Kafka |
| RUSFleetSimulator | GFF + RusFleet Python | `ais` / eigenes `rus` | UpdateAttribute → Iceberg |
| MarineShipSimulator | GFF + Marine/STANAG | `marine` + `stanag` oder kombiniertes JSON | Kafka / Iceberg |
| GPS / SOCMINT / Buoy | GFF + Python | `gps`, `socmint`, `buoy` | unverändert nach Attribut-Mapping |

STANAG heute **inline** nach MarineShip im Flow: Sim-Server kann **ein** NDJSON-Event liefern oder zwei POSTs — dann kurze **Wait/merge**-Logik in NiFi vermeiden (bevorzugt: ein Emit pro Tick).

**SimulationResetState:** `BalticShipRouteStateReset` entfällt auf NiFi, wenn State nur noch unter `SIM_STATE_DIR` auf dem Sim-Server liegt; Reset dann via Control API + Datei löschen (Doku).

### 11.7 Parameter Context / Sicherheit

- Neue Parameter: `triton.sim.ingest.url` (intern), TLS-Zertifikat am Ingress.
- `ListenHTTP` nur aus Cluster-Netz / Sim-Server-NS erreichbar; Bearer wie `NIFI_INGEST_TOKEN`.
- Bestehende Parameter **unverändert:** `Lidar Classifier URL`, `DAS Classifier URL`, Access Keys, S3-Bucket-Variablen (nur noch für Konsistenz-Prefix, nicht für PutCDP in LiDAR/DAS-PG).

### 11.8 Migrations-Checkliste (UI)

1. Flow aus version-9 importieren / klonen → **version-10-dev**.
2. PG `Triton Sim Ingest` anlegen + `ListenHTTP` testen (manueller `curl` mit Envelope).
3. **LiDar Simulation:** drei Processor entfernen, Verbindung von Ingest → `UpdateAttribute` ziehen, PG starten.
4. **DAS Simulation:** drei Processor entfernen, Ingest → `ReplaceText {}` oder `UpdateAttribute` wie oben.
5. Sim-Server `--start-running`; prüfen Iceberg-Zeilen + Classifier-Attribute (`predicted_*`).
6. Python-Extensions aus Cluster löschen (LiDAR/DAS) nach Soak.
7. Export als `proj_triton_showcase-version-10.json` ins Repo unter [`nifi-flow/`](../../nifi-flow/).

### 11.9 Akzeptanz (S2)

- Kein `GenerateFlowFile` / kein Python-Processor mehr in LiDAR- und DAS-PG.
- Pro LiDAR-Tick: genau **ein** Objekt in S3 + **ein** FlowFile bis PutIceberg.
- `hadoop_file_url` / `predicted_vessel_type` / `predicted_threat_type` weiter befüllt wie version-9.

## 12. Referenzen

- [`../../nifi-flow/proj_triton_showcase-version-9.json`](../../nifi-flow/proj_triton_showcase-version-9.json)
- [`../docs/ALTERNATIVE_PYTHON_HTTP_INGEST.md`](../docs/ALTERNATIVE_PYTHON_HTTP_INGEST.md)
- [`../docs/LIDAR_NIFI_DISK.md`](../docs/LIDAR_NIFI_DISK.md)
- [`../upload/README.md`](../upload/README.md)