#!/usr/bin/env python3
"""Regenerate baltic_weather_map_theater.json (Baltic theater ICON fallback grid)."""

from __future__ import annotations

import json
import math
from pathlib import Path

RES_DEG = 1.0 / 3.0  # 3× finer than former 1° grid (~1525 cells)


def main() -> None:
    south, north, west, east = 53.5, 61.5, 10.0, 30.0
    cells = []
    lat = south
    while lat <= north + 1e-9:
        lon = west
        while lon <= east + 1e-9:
            open_sea = 1.0 if lon > 16 and 55 < lat < 60 else 0.35
            cloud = 52 + 22 * open_sea + 8 * math.sin(math.radians(lon * 3.1 + lat * 2.4))
            if lon < 16.5 and lat < 56.0:
                cloud += 18
            cloud = int(max(15, min(98, cloud)))
            wind10 = 6.5 + 4.0 * open_sea + 1.5 * math.sin(math.radians(lon * 2 + lat))
            wind10 = round(max(3.0, min(18.0, wind10)), 1)
            wind80 = round(wind10 * (1.15 + 0.05 * open_sea), 1)
            vis = int(12000 - 5000 * (cloud / 100) - 1500 * open_sea)
            vis = max(1500, min(15000, vis))
            precip = round(max(0, (cloud - 70) / 80 + 0.1 * open_sea), 2)
            cells.append(
                {
                    "lat": round(lat, 3),
                    "lon": round(lon, 3),
                    "cloud_cover_total_pct": cloud,
                    "wind_speed_10m_ms": wind10,
                    "wind_speed_80m_ms": wind80,
                    "visibility_m": vis,
                    "precipitation_mm_h": precip,
                }
            )
            lon += RES_DEG
        lat += RES_DEG
    out = {
        "source": "DWD ICON-EU (theater fallback)",
        "model": "icon-eu-theater-1-3deg",
        "valid_time": "2026-11-15T21:00:00Z",
        "run_cycle": "2026-11-15T12:00:00Z",
        "bbox": {"south": south, "north": north, "west": west, "east": east},
        "resolution_deg": round(RES_DEG, 6),
        "layers": [
            "cloud_cover_total_pct",
            "wind_speed_10m_ms",
            "wind_speed_80m_ms",
            "visibility_m",
            "precipitation_mm_h",
        ],
        "cells": cells,
    }
    out_path = (
        Path(__file__).resolve().parents[1]
        / "data"
        / "env_fixtures"
        / "baltic_weather_map_theater.json"
    )
    out_path.write_text(json.dumps(out, indent=2), encoding="utf-8")
    print(f"Wrote {len(cells)} cells → {out_path}")


if __name__ == "__main__":
    main()