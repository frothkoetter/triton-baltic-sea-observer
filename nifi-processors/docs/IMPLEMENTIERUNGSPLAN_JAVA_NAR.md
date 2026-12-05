# Implementierungsplan: Custom NiFi processors Python → Java NAR

Stand: Dezember 2026. Bezieht sich auf [`upload/`](../upload/) (14 Python `FlowFileTransform` Prozessoren, ~8.8k LOC) und CDP/Data Flow mit **NiFi 2.4** (`nifi-standard-nar` **2.4.0.4.3.3.0-40** in [`nifi-flow/`](../../nifi-flow/)).

## 1. Ziele und Abgrenzung

### Ziele

| # | Ziel |
|---|------|
| G1 | Alle **Triton-Demo-/Simulations-Prozessoren** als **eine oder mehrere NARs** bereitstellen (Maven, CI, versioniertes Artefakt). |
| G2 | **Parität** zu heutigen FlowFiles: gleiche **Attribute**, **Content-Typen** (NDJSON, HDF5, LAS, Text), **Properties** (wo sinnvoll gleiche Namen für Flow-Migration). |
| G3 | **Regression**: bestehende [`tests/`](../tests/) als Golden-/Contract-Tests abbilden (Routing, DAS, STANAG, Flotten). |
| G4 | Betrieb ohne **per-Processor-pip** unter `/var/opt/nifi/python/work/extensions/` (vgl. [`LIDAR_NIFI_DISK.md`](LIDAR_NIFI_DISK.md)). |

### Nicht-Ziele (Phase 1)

| # | Ausgeschlossen |
|---|----------------|
| N1 | Kein Rewrite von **standard** NiFi-Prozessoren (InvokeHTTP, PutCDPObjectStore, …). |
| N2 | Keine Änderung an **Iceberg-Schemas** oder CDW-DDL ohne separates Data-Engineering-Epic. |
| N3 | Kein Ersatz der **CML-Modelle** (LiDAR/DAS Classifier bleiben Python auf CML). |
| N4 | Kein Big-Bang ohne **Parallelbetrieb** auf mindestens einem Dev-/Showcase-Flow. |

### Strategische Option (empfohlen)

**Hybrid-Zielbild:** Java NAR für **AIS + STANAG + SOCMINT + GPS + Route-Reset** (Phasen 0–2); **LiDAR + DAS** vorerst Python **oder** eigene Phase 3 mit explizitem ML/NiFi-Gate. Reduziert Risiko und liefert früh operativen Nutzen.

---

## 2. Ist-Architektur (Kurz)

```mermaid
flowchart LR
  subgraph deploy [Deploy heute]
    Git[Repo upload/]
    S3[S3 / Auto-Loader]
    NiFiPy[NiFi Python extensions]
  end
  subgraph proc [14 Prozessoren]
    AIS[AIS + Flotten x5]
    Lidar[LiDAR]
    DAS[DAS HDF5]
    Msg[STANAG / SOCMINT / GPS / Reset]
  end
  subgraph downstream [Unverändert angestrebt]
    UA[UpdateAttribute]
    OS[PutCDPObjectStore]
    HTTP[InvokeHTTP → CML]
    Ice[Iceberg ingest]
  end
  Git --> S3 --> NiFiPy --> proc --> downstream
```

**Shared modules (nicht als Processor exportiert, aber Logik-Träger):**

| Modul | LOC ~ | Nutzer |
|-------|-------|--------|
| `baltic_ship_routing.py` | 970 | Alle AIS-Simulatoren |
| `baltic_water_placement.py` | 460 | Routing, LiDAR |
| `stanag_message_engine.py` | 810 | STANAG |
| `das_acoustic_engine.py` | 520 | DAS + **CML** `das-cable-classifier` |
| `lidar_vessel_geometry.py` | 380 | LiDAR |

---

## 3. Soll-Architektur

```mermaid
flowchart TB
  subgraph maven [Maven]
    Common[triton-nifi-common.jar]
    Proc[triton-nifi-processors.jar]
    Nar[triton-simulators.nar]
  end
  Common --> Proc --> Nar
  subgraph nifi [NiFi node]
    Lib[lib/ oder extensions/]
    JVM[AbstractProcessor]
  end
  Nar --> Lib --> JVM
```

| Artefakt | Inhalt |
|----------|--------|
| `triton-nifi-common` | Routing, Wasser-Maske, Fleet-Registry, STANAG/SOCMINT-Templates, Cable-WKT, State-File-IO, Geo-Hilfen |
| `triton-nifi-processors` | Eine Klasse pro Processor, PropertyDescriptors, Relationships |
| `triton-simulators-nar` | `META-INF/services/org.apache.nifi.processor.Processor`, Abhängigkeiten (JTS, Proj4j, JHDF5, …) |

**Java-Bibliotheken (Vorschlag, in Spike validieren):**

| Python | Java (Kandidat) |
|--------|-----------------|
| pyproj | [Proj4j](https://github.com/locationtech/proj4j) |
| numpy-Geo / Routes | [JTS](https://github.com/locationtech/jts) |
| h5py | [JHDF5](https://github.com/jchambers/jhdf) |
| FFT / STFT | Apache Commons Math / JTransforms |
| laspy | **Spike erforderlich** (eigener minimaler LAS-Writer vs. PDAL subprocess) |
| Faker | Java Faker |

**NiFi-API:** `nifi-api` / parent POM Version = **exakt** die des Cloudera-NiFi-Builds (aus Flow-JSON oder Cluster-About). Kein „vanilla“ Apache-NiFi-Version-Drift.

---

## 4. Phasen, Epics, Akzeptanzkriterien

### Phase 0 — Plattform und Vertrag (Gate für alles Weitere)

| Epic | Arbeit | Akzeptanzkriterien |
|------|--------|-------------------|
| **P0-E1** | Maven-Parent `nifi-processors/java/` (oder Top-Level `triton-nifi/`), Modulstruktur, Checkstyle, CI `mvn package` | NAR baut grün auf `main`; Artefakt in CI als Workflow-Artifact |
| **P0-E2** | **NiFi-Version-Pin** dokumentiert (`README`, Property `nifi.version`) | Install auf **Dev-CDP**-NiFi ohne `NoClassDefFoundError` |
| **P0-E3** | **Contract-Test-Framework**: FlowFile = Attribute-Map + byte[] Content; Fixtures aus Python-Tests exportieren | Mind. 1 Fixture pro Content-Typ (NDJSON, HDF5, LAS) diffbar |
| **P0-E4** | **Pilot-Processor** `GPSJammerSimulator` (Java) — klein, stdlib-ähnlich | Showcase-Flow: GPS-Zweig parallel testbar; Attribute-Set = Python-Referenz |
| **P0-E5** | CDP-Deploy-Runbook: NAR installieren, NiFi restart, Extension-Verzeichnis | Ops-Doku in [`nifi-processors/README.md`](../README.md) verlinkt |

**Phase-0-Exit:** Pilot-NAR auf Dev-Cluster; Team kann Processor hinzufügen ohne neue NiFi-API-Recherche.

---

### Phase 1 — Text-/State-Prozessoren (niedriges numerisches Risiko)

| Processor (Python) | Java-Klasse (Vorschlag) | Epic | Akzeptanzkriterien |
|--------------------|-------------------------|------|-------------------|
| `GPSJammerSimulator` | `…GPSJammerProcessor` | P1-E1 | (falls nicht in P0) Parität GPS-Attribute |
| `TwitterMessageGenerator` | `…SocmintProcessor` | P1-E2 | NDJSON/Text; `socmint_catalog`-Szenarien stichprobenartig gleich |
| `StanagMessageGenerator` | `…StanagProcessor` | P1-E3 | Profile `watch_section` / `major_exercise`; Attribute `message_*`, `stanag.traffic.*` |
| `BalticShipRouteStateReset` | `…RouteStateResetProcessor` | P1-E4 | `/tmp`-Pfade wie Python; optional Snapshot im FlowFile |

**Tests:** Port oder spiegeln `test_socmint_messages`, `test_stanag_message_engine`, `test_stanag_marine_align`.

**Phase-1-Exit:** Surveillance-Report-Process-Group kann auf Java umgestellt werden (ohne AIS/LiDAR/DAS).

---

### Phase 2 — AIS-Kern (höchster gemeinsamer Nutzen)

| Epic | Arbeit | Akzeptanzkriterien |
|------|--------|-------------------|
| **P2-E1** | `baltic_water_placement` + **`baltic_ship_routing`** nach Java (`triton-nifi-common`) | `test_baltic_ship_routing` + `test_baltic_water_placement` grün (Toleranz für Float dokumentiert) |
| **P2-E2** | State-Files: `ship_state`, `marineship_state`, `rus_fleet_state`, `fishing_boat_state`, `nsb_trade_state` + Version-Files | Gleiche JSON-Struktur wie Python; Reset-Processor kompatibel |
| **P2-E3** | Mission-Engines: `german_navy`, `fishing_boat`, `rus_fleet`, `north_sea_baltic_transit` | Jeweils `test_*_mission_sim` / `test_rus_fleet_sim` / `test_nsb_trade_unittest` |
| **P2-E4** | Processors: `ShipSimulationProcessor`, `MarineShipSimulator`, `FishingBoatSimulator`, `RusFleetPositionSimulator`, `NorthSeaBalticTradeSimulator` | Benchmark: `benchmark_ais_sim_runtime` / `benchmark_nsb_trade_runtime` innerhalb **2×** Python-Laufzeit auf gleicher Hardware |
| **P2-E5** | Property-Parität | Dokumentierte Tabelle Python-Property → Java-Property (Alias wo nötig) |

**Phase-2-Exit:** AIS Event Simulator Process-Group auf Java; TCP/Listen-Pfade unverändert; `ship.simulation.route`-Routing identisch.

---

### Phase 3 — Binärformate (LiDAR, DAS, Buoy)

| Processor | Epic | Akzeptanzkriterien | Besonderes Risiko |
|-----------|------|-------------------|-------------------|
| `DasCableAcousticSimulator` | **P3-E1** | HDF5-Gruppe `segments/seg_*`, Attribute laut [`DAS_NIFI_METADATA_MAP.md`](DAS_NIFI_METADATA_MAP.md); `test_das_cable_acoustic` | **`das_acoustic_engine`** = CML-Training — siehe §5 |
| `LidarSimulator` | **P3-E2** | LAS EPSG:4326; Klassen-/Unclassified-Anteil; [`lidar_simulation_metadata.avsc`](../schemas/lidar_simulation_metadata.avsc) Attribute | laspy-Ersatz |
| `BuoySensorSimulator` | **P3-E3** | Attribut-Set Bojen/MAD; Faker-Felder | mittel |

**Phase-3-Exit:** LiDAR- und DAS-Showcase-Zweige vollständig Java **oder** bewusst ausgenommen mit documented exception.

---

## 5. Cross-Repo: DAS und CML

`cai-workbench/das-cable-classifier` importiert heute **`nifi-processors/upload/das_acoustic_engine.py`**.

| Option | Beschreibung | Empfehlung |
|--------|--------------|------------|
| **A — Zwei Implementierungen** | Java für NiFi, Python für CML | Nur mit **Golden-HDF5** + Feature-Vektor-Tests |
| **B — Python bleibt Single Source** | DAS Processor ruft weiterhin Python (ExecuteProcess) | Widerspricht G1 für DAS |
| **C — Extraktion Spec** | `docs/DAS_HDF5_GENERATION_SPEC.md` + Tests in beiden Sprachen | **Empfohlen** vor P3-E1 |

**Lieferobjekt P3-E0 (Vor-Epic):** Spezifikation Segment-Layout, STFT-Parameter, Threat-Injection; 3 Referenz-HDF5-Dateien im Repo (klein, git-lfs optional).

---

## 6. Processor-Migrationsreihenfolge (Gesamt)

| Reihenfolge | Processor | Phase | Begründung |
|-------------|-----------|-------|------------|
| 1 | GPSJammerSimulator | 0/1 | Pilot |
| 2 | BalticShipRouteStateReset | 1 | Voraussetzung für AIS-Tests |
| 3 | StanagMessageGenerator | 1 | Showcase Surveillance |
| 4 | TwitterMessageGenerator | 1 | Showcase Surveillance |
| 5 | ShipSimulationProcessor | 2 | Zentral + Routing |
| 6 | MarineShipSimulator | 2 | STANAG-Upstream |
| 7 | FishingBoat / RusFleet / NSB Trade | 2 | Gleiche Patterns |
| 8 | DasCableAcousticSimulator | 3 | HDF5 + CML |
| 9 | LidarSimulator | 3 | LAS |
| 10 | BuoySensorSimulator | 3 | |

---

## 7. Flow-Migration (Checkliste pro Process Group)

Quellen: [`nifi-flow/proj_triton_showcase-version-2.json`](../../nifi-flow/proj_triton_showcase-version-2.json), `Triton_Data_Simulator*.json`, `proj_triton-version-11.json`.

| Schritt | Aktion |
|---------|--------|
| F1 | Inventory: alle `type` mit `python-extensions` / Custom-Class-Namen exportieren |
| F2 | Mapping-Tabelle: `StanagMessageGenerator` → `com.cloudera.triton.nifi.StanagProcessor` (Beispiel-Paket) |
| F3 | **Bundle** in Flow JSON: `group`/`artifact`/`version` auf NAR GAV |
| F4 | Properties 1:1 prüfen; wo geändert: NiFi **Parameter Context** oder Migrations-Skript |
| F5 | Regression auf Dev: gleiche Queue-Größen, Backpressure, Proveance-Stichprobe |
| F6 | Python-Extension aus Node entfernen **erst** nach erfolgreichem Soak (48h) |
| F7 | Version-Bump in README [`upload/README.md`](../upload/README.md) + Java `@Tags` / `VERSION` |

**Tool-Idee:** kleines Python-Skript `scripts/nifi/migrate_flow_python_to_java.py` — liest Flow JSON, ersetzt `type`/`bundle` anhand YAML-Map (nicht in Phase 0 zwingend).

---

## 8. Teststrategie

| Ebene | Inhalt |
|-------|--------|
| **Unit** | Common-Module (Routing, STANAG, Registry) — JUnit 5 |
| **Contract** | Attribute + Content-Hash gegen Python-Referenz-FlowFiles (CI) |
| **Integration** | NiFi `TestRunner` (nifi-mock) pro Processor |
| **System** | Dev-Flow: GenerateFlowFile → Processor → AttributesToJSON → Assert |
| **Performance** | Bestehende Benchmark-Skripte mit Java-CLI oder JMH für NSB 1000 Schiffe |

**Bestehende Python-Tests nicht löschen**, bis Java-Phase abgeschlossen und Flow umgestellt (Dual-Maintenance-Zeitraum).

---

## 9. Risiken und Mitigation

| Risiko | Impact | Mitigation |
|--------|--------|------------|
| NiFi-API-Mismatch CDP vs. Maven Central | NAR lädt nicht | P0-E2 Spike auf echtem Cluster |
| Routing-Abweichung (Küsten-Pins) | Falsche AIS-Positionen | Golden-Tests mit `baltic_coast_pins` |
| HDF5/LAS nicht bitidentisch | ML bricht | P3-E0 Spec + CML `validate_nifi_ml` |
| Flow-Property-Umbenennung | Stille Fehler in Prod | Alias-Properties + Deprecated-Log |
| Team-Know-how Java/NiFi | Verzögerung | Phase 0 Pairing; ein Owner pro Phase |
| `/tmp` State auf K8s | Stateful-Verhalten | Documented PVC oder State-Provider später (Out of Scope) |

**Rollback:** Python-`upload/` Bundle parallel bereithalten; Flow-JSON-Version in Registry zurückrollen.

---

## 10. Definition of Done (gesamt)

- [ ] NAR(s) in CI gebaut und signiert/versioniert
- [ ] Alle **in Scope** Processoren mit Paritäts-Tests
- [ ] Showcase-Flow(s) auf Java ohne Python-Extension für in-Scope-Prozessoren
- [ ] Ops-Runbook (Install, Upgrade, Troubleshooting)
- [ ] [`upload/README.md`](../upload/README.md): „Legacy Python“ vs. „Java NAR“ klar getrennt
- [ ] CML/DAS-Doku aktualisiert falls Engine dual ist

---

## 11. Arbeitspakete (Backlog-Stichworte)

Kann 1:1 in Jira/Linear als Epics/Stories übernommen werden.

```
TRITON-NIFI-J0   Maven parent + NAR shell + CI
TRITON-NIFI-J0b  NiFi version pin + dev cluster install
TRITON-NIFI-J0c  Golden FlowFile exporter (Python one-shot)
TRITON-NIFI-J1   GPSJammer Java
TRITON-NIFI-J2   RouteStateReset Java
TRITON-NIFI-J3   STANAG engine + processor Java
TRITON-NIFI-J4   SOCMINT processor Java
TRITON-NIFI-J5   baltic_water_placement Java
TRITON-NIFI-J6   baltic_ship_routing Java (+ tests)
TRITON-NIFI-J7   Fleet registries + mission engines Java
TRITON-NIFI-J8   ShipSimulationProcessor Java
TRITON-NIFI-J9   Marine / Fishing / Rus / NSB processors Java
TRITON-NIFI-J10  Flow migration Surveillance PG
TRITON-NIFI-J11  Flow migration AIS PG
TRITON-NIFI-J12  DAS HDF5 spec (P3-E0)
TRITON-NIFI-J13  DasCableAcoustic Java
TRITON-NIFI-J14  Lidar LAS spike + LidarSimulator Java
TRITON-NIFI-J15  BuoySensor Java
TRITON-NIFI-J16  Deprecate Python upload bundle (optional)
```

---

## 12. Referenzen

| Dokument | Pfad |
|----------|------|
| Upload-Bundle | [`upload/README.md`](../upload/README.md) |
| DAS → Iceberg | [`DAS_NIFI_METADATA_MAP.md`](DAS_NIFI_METADATA_MAP.md) |
| LiDAR Disk / Python ops | [`LIDAR_NIFI_DISK.md`](LIDAR_NIFI_DISK.md) |
| DAS End-to-End | [`../../docs/DAS_NIFI_AND_UI_FORMAT.md`](../../docs/DAS_NIFI_AND_UI_FORMAT.md) |
| Python tests | [`tests/README.md`](../tests/README.md) |
| Cloudera API v2 (NiFi adjazent) | CML/NiFi getrennt; NAR = NiFi-Dokumentation des Cluster-Builds |

---

## 13. Entscheidungspunkte (vor Start Phase 2)

| ID | Frage | Optionen |
|----|-------|----------|
| D1 | Ein NAR vs. mehrere (`triton-ais.nar`, `triton-sensors.nar`) | Ops-Simplizität vs. kleinere Deploy-Einheiten |
| D2 | LiDAR/DAS in Scope Wave 1? | Hybrid empfohlen: **Nein** |
| D3 | Paketname / GroupId | z. B. `com.cloudera.triton.nifi` vs. `com.github.frothkoetter.triton` |
| D4 | State in `/tmp` beibehalten? | Ja (Parität) / Nein → später Stateful-Processor |

Nach Freigabe von **D1–D4** kann Phase 0 als Sprint mit klarem Exit gestartet werden.

---

## 14. Alternative (Kurzvergleich)

**Externe Python-Programme → NiFi `ListenHTTP`:** Simulationscode bleibt in Python; kein NAR, kein pip auf NiFi. Aufwand typisch **deutlich unter** vollem Java-NAR (siehe [`ALTERNATIVE_PYTHON_HTTP_INGEST.md`](ALTERNATIVE_PYTHON_HTTP_INGEST.md)). Sinnvoll, wenn Hauptproblem Extension-Disk/pip ist oder LiDAR/DAS ohne Port bleiben sollen.