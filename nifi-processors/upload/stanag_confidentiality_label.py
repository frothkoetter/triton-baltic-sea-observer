"""
STANAG 4774-inspired confidentiality labels for Triton NiFi pipelines (showcase).

Not a certified NATO implementation — demonstrates JSON label shape, SPIF rule lookup,
and STANAG 4778-style data binding metadata (hash + mode).
"""

from __future__ import annotations

import hashlib
import json
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

DEFAULT_POLICY_ID = "urn:nato:policy:triton-baltic-demo"
LABEL_PROFILE = "4774:2021-triton-demo"

_FEED_TO_RULE = {
    "ais_civilian": "rule-ais-civil",
    "ais_naval": "rule-ais-naval",
    "lidar_survey": "rule-lidar-ops",
    "lidar_training": "rule-lidar-training",
    "das_cable_alarm": "rule-das-alarm",
    "stanag_operational": "rule-stanag-ops",
}

_DEFAULT_CLASSIFICATION_BY_RULE = {
    "rule-ais-civil": "NATO UNCLASSIFIED",
    "rule-ais-naval": "NATO RESTRICTED",
    "rule-lidar-ops": "NATO RESTRICTED",
    "rule-lidar-training": "NATO UNCLASSIFIED",
    "rule-das-alarm": "NATO SECRET",
    "rule-stanag-ops": "NATO RESTRICTED",
}


@dataclass(frozen=True)
class SpifPolicy:
    policy_identifier: str
    classifications: Dict[str, str]  # id -> name
    releasable_to: List[str]
    rule_classification: Dict[str, str]  # rule id -> classification name

    @classmethod
    def load_demo(cls, spif_path: Optional[Union[str, Path]] = None) -> "SpifPolicy":
        if spif_path is None:
            repo_root = Path(__file__).resolve().parents[2]
            spif_path = repo_root / "governance" / "spif" / "triton_baltic_demo.spif.xml"
        path = Path(spif_path)
        tree = ET.parse(path)
        root = tree.getroot()

        def local_name(tag: str) -> str:
            return tag.split("}", 1)[-1] if "}" in tag else tag

        policy_id = DEFAULT_POLICY_ID
        classifications: Dict[str, str] = {}
        releasable: List[str] = []
        rule_classification: Dict[str, str] = {}

        for elem in root.iter():
            tag = local_name(elem.tag)
            if tag == "policyIdentifier" and elem.text:
                policy_id = elem.text.strip()
            elif tag == "classification":
                cid = elem.attrib.get("id", "")
                name = elem.attrib.get("name", "")
                if cid and name:
                    classifications[cid] = name
            elif tag == "country":
                code = elem.attrib.get("code")
                if code:
                    releasable.append(code)
            elif tag == "rule":
                rid = elem.attrib.get("id", "")
                cref = elem.attrib.get("classificationRef", "")
                if rid and cref:
                    rule_classification[rid] = classifications.get(cref, cref)

        return cls(
            policy_identifier=policy_id,
            classifications=classifications,
            releasable_to=releasable,
            rule_classification=rule_classification,
        )


def resolve_feed_profile(feed: str) -> str:
    """Map a Triton feed key to a SPIF rule id."""
    if feed not in _FEED_TO_RULE:
        raise ValueError(f"Unknown feed profile: {feed!r}")
    return _FEED_TO_RULE[feed]


def classification_for_feed(feed: str, policy: Optional[SpifPolicy] = None) -> str:
    rule_id = resolve_feed_profile(feed)
    if policy is not None and rule_id in policy.rule_classification:
        return policy.rule_classification[rule_id]
    return _DEFAULT_CLASSIFICATION_BY_RULE[rule_id]


def sha256_data_binding(payload: bytes) -> str:
    digest = hashlib.sha256(payload).hexdigest()
    return f"sha256:{digest}"


def build_confidentiality_label_json(
    *,
    feed: str,
    payload: bytes = b"",
    binding_mode: str = "embedded",
    policy: Optional[SpifPolicy] = None,
    releasable_to: Optional[List[str]] = None,
    portion_markings: Optional[List[str]] = None,
    extra: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
  Build a JSON object suitable for NiFi attributes / Kafka headers / sidecar files.
    """
    if binding_mode not in ("embedded", "encapsulating", "detached"):
        raise ValueError(f"Invalid binding_mode: {binding_mode!r}")

    pol = policy or SpifPolicy.load_demo()
    classification = classification_for_feed(feed, pol)
    release = list(releasable_to if releasable_to is not None else pol.releasable_to)

    label: Dict[str, Any] = {
        "confidentialityLabelVersion": LABEL_PROFILE,
        "policyIdentifier": pol.policy_identifier,
        "classification": classification,
        "releasableTo": release,
        "feedProfile": feed,
        "spifRuleId": resolve_feed_profile(feed),
        "binding": {
            "mechanism": "4778",
            "mode": binding_mode,
            "dataHash": sha256_data_binding(payload) if payload else None,
        },
    }
    if portion_markings:
        label["portionMarkings"] = list(portion_markings)
    if extra:
        label.update(extra)
    return label


def label_to_compact_json(label: Dict[str, Any]) -> str:
    return json.dumps(label, separators=(",", ":"), sort_keys=True)


def infer_feed_from_nifi_context(
    *,
    route: Optional[str] = None,
    alarm_level: Optional[str] = None,
    lidar_unclassified: Optional[bool] = None,
) -> str:
    """Heuristic mapping from existing Triton FlowFile attributes."""
    if alarm_level and str(alarm_level).upper() == "ALARM":
        return "das_cable_alarm"
    if route and "marine" in route.lower():
        return "ais_naval"
    if lidar_unclassified is True:
        return "lidar_training"
    if route and "lidar" in route.lower():
        return "lidar_survey"
    if route and "stanag" in route.lower():
        return "stanag_operational"
    return "ais_civilian"