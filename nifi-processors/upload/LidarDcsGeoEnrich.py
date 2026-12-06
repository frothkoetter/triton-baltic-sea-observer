"""
NiFi: enrich LiDAR FlowFiles with DCS row attributes (nearest land / Releasable To).

Reads lidar.classification, lidar.center.lat, lidar.center.lon (from LidarSimulator or upstream).
Does not compute geo at query time — O(harbour seeds) per FlowFile.
"""

from __future__ import annotations

import sys
from pathlib import Path

_EXTENSIONS_DIR = Path(__file__).resolve().parent
if _EXTENSIONS_DIR.as_posix() not in sys.path:
    sys.path.insert(0, _EXTENSIONS_DIR.as_posix())

from nifiapi.flowfiletransform import FlowFileTransform, FlowFileTransformResult

from lidar_dcs_attributes import lidar_dcs_nifi_attributes


class LidarDcsGeoEnrich(FlowFileTransform):
    class ProcessorDetails:
        version = "1.0.0"
        description = (
            "Sets dcs.row_* FlowFile attributes for protected LiDAR scenes "
            "(classification 0,6,7,8,9): nearest Baltic state (STANAG 1059), "
            "Releasable To, GEHEIM level 3. Civilian classes unchanged."
        )
        dependencies = []

    def transform(self, context, flowfile):
        attrs = dict(flowfile.getAttributes())
        try:
            classification = int(attrs.get("lidar.classification", ""))
            lat = float(attrs["lidar.center.lat"])
            lon = float(attrs["lidar.center.lon"])
        except (KeyError, TypeError, ValueError) as exc:
            return FlowFileTransformResult(
                relationship="failure",
                attributes={"dcs.enrich.error": str(exc)},
                contents=flowfile.getContentsAsBytes(),
            )

        dcs = lidar_dcs_nifi_attributes(classification, lat, lon)
        if dcs:
            attrs.update(dcs)
        else:
            attrs["dcs.mls_applies"] = "false"

        return FlowFileTransformResult(
            relationship="success",
            attributes=attrs,
            contents=flowfile.getContentsAsBytes(),
        )