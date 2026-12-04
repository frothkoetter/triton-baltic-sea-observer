# Triton Ostsee — CMEMS Baltic MFC Mapping

Stand: Abgleich mit NBA Physics-Gate (`env_provider`, `cmems_baltic.py`).

## Drei Produkte (gleiches ~2×2 km Gitter, +144 h)

| Rolle | Produkt-ID | Typisches Dataset |
|-------|------------|-------------------|
| Physik 3D | `BALTICSEA_ANALYSISFORECAST_PHY_003_006` | `cmems_mod_bal_phy_anfc_PT1H-i` |
| Bathymetrie | (static Teil von PHY) | `cmems_mod_bal_phy_anfc_static` → `deptho` |
| Seegang | `BALTICSEA_ANALYSISFORECAST_WAV_003_010` | `cmems_mod_bal_wav_anfc_PT1H-i` → `VHM0`, `VTPK`, `VMDR` |
| BGC / Optik | `BALTICSEA_ANALYSISFORECAST_BGC_003_007` | bevorzugt `cmems_mod_bal_bgc_anfc_PT1H-i`; falls Katalog nur täglich: `cmems_mod_bal_bgc_anfc_P1D-m` → `chl`, `kd`, `zsd` |

**Wichtig:** Signifikante Wellenhöhe und Chlorophyll liegen **nicht** in PHY_003_006 — WAV und BGC sind Pflicht für Seegangs- und ALB-Gates.

## Triton-Feld → CMEMS

| Triton | Produkt | Variable / Ableitung |
|--------|---------|-------------------|
| `significant_wave_height_m` | WAV | `VHM0` |
| `mean_wave_period_s` | WAV | `VTPK` |
| `water_depth_m` | PHY static | `deptho` |
| `surface_salinity_psu` / `deep_salinity_psu` | PHY | `so` Profil 0.5 m vs. Boden |
| `halocline_depth_m` | PHY | max \|d(so)/dz\| über Profil; Flachwasser: kein Layer in Säule wenn ΔS < 1.5 PSU |
| `thermocline_depth_m` | PHY | max \|d(thetao)/dz\| |
| `chlorophyll_mg_m3` | BGC | `chl` |
| `kd_490_m_inv` / `secchi_depth_m` | BGC | `kd`, `zsd` → ALB-Penetration |
| `sea_ice_concentration` | PHY | `siconc` (Winter-Gate) |
| `current_u_ms`, `current_v_ms` | PHY | `uo`, `vo` (Bojen-Drift, optional) |

## Gateway-Contract (empfohlen)

`GET {NBA_CMEMS_API_URL}/subset/baltic?lat=&lon=&time=&radius_km=&products=phy,wav,bgc`

```json
{
  "valid_time": "2026-11-15T22:00:00Z",
  "products": {
    "phy": "BALTICSEA_ANALYSISFORECAST_PHY_003_006",
    "wav": "BALTICSEA_ANALYSISFORECAST_WAV_003_010",
    "bgc": "BALTICSEA_ANALYSISFORECAST_BGC_003_007"
  },
  "phy": {
    "deptho": 18.0,
    "bottomT": 4.2,
    "profile": [
      {"depth_m": 0.5, "so": 7.8, "thetao": 11.2},
      {"depth_m": 12.0, "so": 8.1, "thetao": 9.5}
    ]
  },
  "wav": {"VHM0": 2.1, "VTPK": 6.8, "VMDR": 245},
  "bgc": {"chl": 2.4, "kd": 0.42, "zsd": 3.1}
}
```

Legacy: flaches `cmems: { ... }` Objekt (nur PHY-Mix) bleibt unterstützt.

## Theater-Abruf (~85 km)

Bounding-Box bei ~54.5°N: lat ±0.77°, lon ±1.35° (siehe `NBA_WEATHER_MAP_RADIUS_KM`). Gateway soll `copernicusmarine.open_dataset` / Zarr-Subset nutzen, nicht Voll-Datei-Download.

## Adlergrund Flachwasser

Tiefe oft 6–15 m: homogene Säule → `shallow_homogeneous_column` / `acoustic_halocline_ok` nur bei ΔS ≥ 1.5 PSU über die volle Wassersäule, keine künstliche Mikro-Halokline.