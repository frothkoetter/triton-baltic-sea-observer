# NiFi flow definitions (Cloudera Data Flow)

Import these JSON exports into a DF **Flow** or NiFi Registry version.

| File | Flow name | Notes |
|------|-----------|--------|
| **`proj_triton_showcase-version-10.json`** | `proj_triton_showcase` | **Latest** showcase export — import this in DF/NiFi Registry |
| `proj_triton_showcase-version-2.json` | `proj_triton_showcase` | Older showcase snapshot (superseded by v10) |
| `proj_triton-version-11.json` | `proj_triton` | Earlier full project export |
| `proj_triton-version-2.json` | Triton Data Simulator | Legacy simulator-focused export |
| `Triton_Data_Simulator_V2.json` | Triton Data Simulator | Simulator variant |

Supporting files:

- `triton-parameter-groups.json` — parameter context for deployment (`flow_create.sh`)
- `triton-custom-python-config.json` — Python extension bundle config for DF

Python processors live under `nifi-processors/upload/` (sync to NiFi extensions before starting the flow).
