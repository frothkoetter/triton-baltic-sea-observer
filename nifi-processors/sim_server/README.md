# Triton simulation server

Long-running Python service: run LiDAR/DAS/AIS simulators from [`../upload/`](../upload/), **upload binaries to S3**, POST **JSON envelopes** to NiFi **ListenHTTP**. Controlled via HTTP API (pause / resume / stop / shutdown) — **not** CML scheduled jobs.

**Full plan:** [`IMPLEMENTIERUNGSPLAN_SIM_SERVER.md`](IMPLEMENTIERUNGSPLAN_SIM_SERVER.md)

## Quick start

```bash
cd nifi-processors/sim_server
python3 -m pip install -r requirements.txt
cp config.example.yaml config.yaml
# edit bucket + URLs; export secrets:
export SIM_CONTROL_TOKEN='dev-control-secret'
export NIFI_INGEST_TOKEN='…'
export NIFI_INGEST_URL='https://…/triton/ingest/sim'
export SIM_S3_BUCKET='your-bucket'
export AWS_ENDPOINT_URL='https://…'   # CDP object store if needed

export PYTHONPATH="$(pwd)/../upload:$(pwd)"
python3 -m triton_sim.main -v --start-running
```

## Control API (default `0.0.0.0:8765`)

```bash
export CTL="http://127.0.0.1:8765"
export HDR="Authorization: Bearer $SIM_CONTROL_TOKEN"

curl -sS -H "$HDR" "$CTL/v1/status" | jq .
curl -sS -X POST -H "$HDR" -H "Content-Type: application/json" \
  -d '{"command":"pause"}' "$CTL/v1/control"
curl -sS -X POST -H "$HDR" -H "Content-Type: application/json" \
  -d '{"command":"resume"}' "$CTL/v1/control"
curl -sS -X POST -H "$HDR" -X POST "$CTL/v1/simulators/lidar/tick"
curl -sS -X POST -H "$HDR" -H "Content-Type: application/json" \
  -d '{"command":"shutdown"}' "$CTL/v1/control"
```

Default process state is **stopped** until `{"command":"start"}` or `--start-running`.

## NiFi

Configure **ListenHTTP** on the same path as `NIFI_INGEST_URL`. Route on `simulator` / `format` (`lidar_s3_pointer`, `das_s3_pointer`). Map JSON `body.s3_uri` and envelope `attributes` to FlowFile attributes (`hadoop.file.url`, `das.*`, `lidar.*`).

## Docker

```bash
docker build -t triton-sim-server .
docker run --rm -p 8765:8765 \
  -e SIM_CONFIG=/config/config.yaml \
  -v "$PWD/config.yaml:/config/config.yaml:ro" \
  -e SIM_CONTROL_TOKEN -e NIFI_INGEST_URL -e NIFI_INGEST_TOKEN \
  -e SIM_S3_BUCKET -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_ENDPOINT_URL \
  triton-sim-server
```