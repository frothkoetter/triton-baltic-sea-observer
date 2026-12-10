#!/usr/bin/env python3
"""
Easter egg: one frigate + one U-boat on Jezioro Dzierzgoń (~53.891555, 18.405835).

Writes two LAS files and prints metadata rows for defense.lidar_simulation_metadata.

  cd nifi-processors
  python3 -m pip install -r requirements.txt
  python3 scripts/generate_lidar_lake_fun.py --out /tmp/lidar-lake-fun
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import replace
from pathlib import Path

_UPLOAD = Path(__file__).resolve().parents[1] / "upload"
sys.path.insert(0, _UPLOAD.as_posix())

from LidarSimulator import build_vessel_points_at, write_baltic_lidar  # noqa: E402
from lidar_vessel_geometry import VesselSpec  # noqa: E402

LAKE_LAT = 53.891555
LAKE_LON = 18.405835

SCENES = [
    {
        "filename": "lake_fun_frigate_531.las",
        "vessel_name": "FGS Dzierzgoń See (sim)",
        "vessel_type": "frigate",
        "classification": 7,
        "center_lat": LAKE_LAT,
        "center_lon": LAKE_LON - 0.00012,
        "heading_deg": 42.0,
        "seed": 531,
        "spec": VesselSpec("frigate", "Frigate (lake exercise)", 124, 15, 22, 28_000, heading_deg=42),
        "sea_surface_budget": 400,
    },
    {
        "filename": "lake_fun_uboat_532.las",
        "vessel_name": "U-Lake Stingray (sim)",
        "vessel_type": "submarine",
        "classification": 8,
        "center_lat": LAKE_LAT + 0.00008,
        "center_lon": LAKE_LON + 0.00018,
        "heading_deg": 215.0,
        "seed": 532,
        "spec": VesselSpec("submarine", "Diesel U-boat (lake lurker)", 73, 10, 12, 22_000, heading_deg=215),
        "sea_surface_budget": 200,
    },
]


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate lake fun LiDAR LAS pair")
    parser.add_argument(
        "--out",
        type=Path,
        default=Path("out/lidar-lake-fun"),
        help="Output directory for .las files",
    )
    parser.add_argument(
        "--s3-prefix",
        default="s3a://goes-se-sandbox/data/geospatial/transformer/",
        help="Prefix for hadoop_file_url in printed metadata",
    )
    args = parser.parse_args()
    out_dir = args.out.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    metadata_rows = []
    for scene in SCENES:
        spec = replace(scene["spec"], heading_deg=scene["heading_deg"])
        pts, cls, _ = build_vessel_points_at(
            scene["center_lon"],
            scene["center_lat"],
            spec,
            seed=scene["seed"],
            sea_surface_budget=scene["sea_surface_budget"],
            wave_amplitude_m=0.15,
            wave_length_m=8.0,
        )
        las_path = out_dir / scene["filename"]
        write_baltic_lidar(str(las_path), points=pts, classification=cls)
        row = {
            "filename": scene["filename"],
            "vessel_name": scene["vessel_name"],
            "vessel_type": scene["vessel_type"],
            "classification": scene["classification"],
            "center_lat": scene["center_lat"],
            "center_lon": scene["center_lon"],
            "heading_deg": scene["heading_deg"],
            "point_count": int(len(pts)),
            "hadoop_file_url": f"{args.s3_prefix.rstrip('/')}/{scene['filename']}",
            "predicted_vessel_type": scene["vessel_type"],
            "model_confidence": 0.97 if scene["vessel_type"] == "frigate" else 0.93,
            "row_releasable_to": "NATO,POL",
            "row_near_country": "POL",
            "row_classification_level": 3,
        }
        metadata_rows.append(row)
        print(f"Wrote {las_path} ({row['point_count']} points)")

    print("\n--- metadata (upload LAS then INSERT into defense.lidar_simulation_metadata) ---")
    print(json.dumps(metadata_rows, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())