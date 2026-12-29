# Alternative: external Python simulators → NiFi `ListenHTTP`

Stand: Dezember 2026. Gegenstück zum Java-NAR-Plan [`IMPLEMENTIERUNGSPLAN_JAVA_NAR.md`](IMPLEMENTIERUNGSPLAN_JAVA_NAR.md).

## Idea

Run today’s simulation logic as **ordinary Python** (venv on CML, K8s Job/CronJob, or VM) and **POST** each synthetic event to NiFi’s **`ListenHTTP`** (or cluster ingress → `ListenHTTP`). NiFi keeps **standard** processors only downstream (UpdateAttribute, PutCDPObjectStore, InvokeHTTP, Iceberg).

```mermaid
flowchart LR
  subgraph runners [Python runners]
    AIS[ais_tick.py]
    Lidar[lidar_tick.py]
    DAS[das_tick.py]
  end
  subgraph nifi [NiFi]
    LH[ListenHTTP]
    UA[UpdateAttribute]
    Sink[Object Store / Iceberg]
  end
  AIS -->|HTTP POST| LH
  Lidar -->|HTTP POST| LH
  DAS -->|HTTP POST| LH
  LH --> UA --> Sink
```

**Note:** Triton already uses **`ListenTCP`** for some AIS paths (`nifi-flow/Triton_Data_Simulator.json`, port 63888). HTTP is the same pattern with a different ingress processor and better fit for TLS, load balancers, and firewalls.

---

## Payload contract (recommended)

NiFi `ListenHTTP` maps **request headers** and **body** to a FlowFile. For parity with Python processors, use a **JSON envelope** for small/medium bodies:

```json
{
  "simulator": "ship_ais",
  "attributes": {
    "format": "ndjson",
    "ship.simulation": "true",
    "ship.simulation.route": "german_navy_missions"
  },
  "content_type": "application/x-ndjson",
  "body_base64": "<optional; omit for plain text body>"
}
```

**Variants:**

| Payload | Envelope | NiFi downstream |
|---------|----------|-----------------|
| AIS / STANAG / SOCMINT NDJSON | Plain body = NDJSON; attributes via `X-Triton-Attr-*` headers or `ExtractRecord` | Unchanged |
| LiDAR LAS (~300 KB+) | **Raw `application/octet-stream` POST** + attributes in headers; or upload S3 first, POST JSON pointer only | Matches existing “S3 + small JSON” path |
| DAS HDF5 | Same as LAS — prefer **S3 pointer JSON** if HTTP max body &lt; file size | Matches PutCDPObjectStore flow |

After `ListenHTTP`, add **`UpdateAttribute`** / **`AttributesFromJSON`** (if body is envelope) to restore today’s attribute names for Iceberg mappings.

---

## Code changes (vs. today)

| Work | Effort | Detail |
|------|--------|--------|
| **Extract `run_*` APIs** from 14 processors | **Medium** | Move core logic out of `transform()` into functions `(config) -> tuple[bytes, dict]`; keep `upload/` modules; processors become thin wrappers **or** deprecated |
| **Shared `triton_nifi_emit` client** | **Small** | `post_flowfile(url, body, attributes, auth)`; retries, 503 backoff, optional multipart |
| **Scheduler** | **Small–medium** | One process per simulator or single `sim_runner` with YAML manifest; interval from env (replaces `GenerateFlowFile` CRON) |
| **State files** | **Small** | Move `/tmp/*_state.json` to runner volume (`STATE_DIR`); same JSON schema |
| **NiFi flow refactor** | **Medium** | Per showcase PG: remove Python processor + `GenerateFlowFile`; add `ListenHTTP` (+ path per lane or router); wire existing downstream |
| **Security** | **Small** | Bearer token on `ListenHTTP` / IP allowlist / mTLS; secrets not in git |
| **Tests** | **Small** | Reuse existing unit tests on engines; contract test envelope → attributes |

**Not required:** Java, NAR, pip on NiFi nodes, or rewriting routing/LAS/HDF5 libraries.

---

## Effort comparison (order of magnitude)

Relative scale: **S** = small focused epic, **M** = multi-sprint subsystem, **L** = program (Java NAR full parity).

| Approach | AIS + messaging | LiDAR + DAS | NiFi ops pain | Total |
|----------|-----------------|-------------|--------------|-------|
| **Stay on Python extensions** | — | — | Ongoing pip/disk | Baseline |
| **External Python + ListenHTTP** | **M** | **S–M** (same code) | **Low** on NiFi | **~M** for full cutover |
| **Java NAR (full plan)** | **L** (routing port) | **L** each | Low after migration | **~L** |

**Rough engineering slices (external Python path):**

| Phase | Scope | Size |
|-------|--------|------|
| **H0** | Envelope spec, one `ListenHTTP` PG, pilot **GPSJammer** or STANAG poster | **S** |
| **H1** | Refactor + poster for STANAG, SOCMINT, GPS, route-reset (no state coupling) | **S** |
| **H2** | AIS family (shared routing); state on runner PVC; optional **ListenTCP** compatibility | **M** |
| **H3** | LiDAR + DAS schedulers; large-payload policy (direct POST vs S3-first) | **S–M** |
| **H4** | Remove Python extensions from cluster; soak + flow JSON cleanup | **S** |

**Indicative total:** about **½ to ⅓** of the Java NAR program for equivalent behaviour, because **~8.8k LOC stays Python**.

---

## Advantages

- Reuses **numpy, laspy, h5py, pyproj** and **`das_acoustic_engine`** alignment with CML unchanged.
- **No pip / extension disk** on NiFi (`LIDAR_NIFI_DISK.md` Python venv issue goes away on sim side).
- Simulators can run on **CML** (scheduled job + project venv) while NiFi stays ingest-only.
- Debug sim logic with normal `python3` / breakpoints without NiFi UI.
- **`benchmark_*.py`** already runs engines without NiFi (`mock nifiapi`).

---

## Disadvantages / risks

| Risk | Mitigation |
|------|------------|
| **HTTP body size** (LAS/HDF5) | Cap in `ListenHTTP`; S3-first + small JSON FlowFile (already partial pattern for LiDAR) |
| **Lost in-flow wiring** (e.g. Marine → STANAG) | Single Python job emits combined NDJSON **or** ordered double POST; document in manifest |
| **Provenance** starts at ListenHTTP, not GenerateFlowFile | Accept or add `lineage.source` attribute |
| **Two runtimes to operate** (NiFi + sim runners) | Helm/CML jobs, health checks, alert on POST failures |
| **Backpressure** | Runner must respect HTTP 503 / queue depth metric; do not unbounded buffer |
| **Clock / schedule drift** | Cron on runner vs former NiFi timer — document intervals |
| **Duplicate delivery** | Idempotent keys in attributes; downstream dedupe if at-least-once POST |

---

## NiFi-side template (per lane)

1. **`ListenHTTP`** — Base path `/triton/ingest/ais` (example); Authorized user / token.
2. **`RouteOnAttribute`** or **`RouteOnContent`** — optional fan-in from one listener.
3. **`UpdateAttribute`** — map headers / JSON envelope → `format`, `ship.simulation.route`, `das.*`, …
4. Existing **PutCDPObjectStore**, **InvokeHTTP**, **PutIceberg**, etc.

Existing flow exports: `nifi-flow/proj_triton_showcase-version-2.json`, `Triton_Data_Simulator*.json`.

---

## Where to run Python

| Host | Fit |
|------|-----|
| **CML project `triton`** scheduled job | Same repo checkout, venv, secrets; cron via `create_scheduled_jobs.py` pattern |
| **K8s CronJob** next to NiFi | Low latency POST to cluster-local `ListenHTTP` Service |
| **Sidecar** in NiFi pod | Possible but reintroduces pip/disk on pod — **not recommended** |

---

## Decision guide

| Prefer HTTP external Python when… | Prefer Java NAR when… |
|-----------------------------------|------------------------|
| Team is Python-heavy | Policy: no Python in production paths |
| Need LiDAR/DAS soon without port | Single JVM artifact and NiFi-native processors mandatory |
| NiFi disk/pip is the main pain | Willing to pay full routing/HDF5/LAS port cost |
| CML already runs triton repo | — |

**Hybrid:** external Python for **all simulators** + Java NAR never; or external Python **only LiDAR/DAS** and keep AIS on NiFi Python until stable.

---

## Suggested next step

1. Use **[`sim_server/`](../sim_server/)** — long-running supervisor, S3 upload for LiDAR/DAS, Control API (see [`IMPLEMENTIERUNGSPLAN_SIM_SERVER.md`](../sim_server/IMPLEMENTIERUNGSPLAN_SIM_SERVER.md)).
2. Wire showcase **ListenHTTP** branch; map `triton/nifi-ingest/v1` JSON to FlowFile attributes.
3. Revisit Java NAR plan scope (may shrink to zero if HTTP path wins).