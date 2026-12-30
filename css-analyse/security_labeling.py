"""Infer document-level security fields from message text (showcase heuristics).

security_level: integer 1 (lowest / UNCLASS training) … 6 (highest markers in text).
released_to: NATO-style release string for OpenSearch filters / Ranger mapping.

Not a substitute for authoritative security markings — training data only.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

# Ordered high → low; first match wins (except default).
_LEVEL_PATTERNS: list[tuple[int, re.Pattern[str]]] = [
    (
        6,
        re.compile(
            r"\b(top\s*secret[/\s]*sci|ts[/\s]*sci|cosmic\s*top\s*secret|"
            r"streng\s*geheim[/\s]*vs|NATO\s*Cosmic)\b",
            re.I,
        ),
    ),
    (
        5,
        re.compile(
            r"\b(top\s*secret|streng\s*geheim|NATO\s*TOP\s*SECRET|"
            r"\bTS\b(?![\w-]))",
            re.I,
        ),
    ),
    (
        4,
        re.compile(
            r"\b(secret|geheim|NATO\s*SECRET|VERSCHLUSSSACHE|VS-\s*VERTRAULICH)\b",
            re.I,
        ),
    ),
    (
        3,
        re.compile(
            r"\b(confidential|vertraulich|NATO\s*CONFIDENTIAL|"
            r"VS-\s*NUR\s*FÜR\s*DEN\s*DIENSTGEBRAUCH|VS-NfD)\b",
            re.I,
        ),
    ),
    (
        2,
        re.compile(
            r"\b(restricted|NATO\s*RESTRICTED|"
            r"\bCUI\b|\bFOUO\b|"
            r"VS-\s*NUR\s*FÜR\s*DEN\s*BEHÖRDENINTERNEN\s*GEBRAUCH|"
            r"NICHT\s*FÜR\s*DIE\s*ÖFFENTLICHKEIT)\b",
            re.I,
        ),
    ),
]

_RELEASE_HINT = re.compile(
    r"\b(REL\s*TO|RELEASEABLE\s*TO|RELEASABLE\s*TO)\s*([A-Z0-9_,\s-]{2,80})",
    re.I,
)

_FVEY = re.compile(r"\b(FVEY|FIVE\s*EYES|UKUSA)\b", re.I)
_NATO_ONLY = re.compile(r"\b(NATO\s*ONLY|NATO\s*EYES\s*ONLY)\b", re.I)
_EU_ONLY = re.compile(r"\b(EU\s*ONLY|EUMS\s*ONLY)\b", re.I)
_DEU = re.compile(r"\b(DEU|GER|DEU\s*ONLY|NUR\s*DEU)\b", re.I)

_DEFAULT_LEVEL = 1
_DEFAULT_RELEASED = "NATO_UNCLASSIFIED_TRAINING"


@dataclass(frozen=True)
class SecurityLabels:
    security_level: int
    released_to: str
    ranger_role: list[str]


def _clamp_level(level: int) -> int:
    return max(1, min(6, level))


def infer_security_level(text: str) -> int:
    """Return 1–6 from explicit classification strings in *text*."""
    if not text or not text.strip():
        return _DEFAULT_LEVEL
    for level, pattern in _LEVEL_PATTERNS:
        if pattern.search(text):
            return _clamp_level(level)
    return _DEFAULT_LEVEL


# STANAG / surveillance: default band 2–6 from message class + ops sensitivity (training heuristics).
_STANAG_CLASS_BASE: dict[str, int] = {
    "POSREP": 2,
    "OTHER": 2,
    "SITREP": 3,
    "SOCINT": 3,
    "SPOT": 3,
    "FRAGO": 4,
    "WMSG": 4,
}

_STANAG_SENSITIVITY: list[tuple[int, re.Pattern[str]]] = [
    (
        6,
        re.compile(
            r"\b(top\s*secret|ts[/\s]*sci|cosmic|nuclear\s*message|"
            r"strategic\s*weapons|WEAPON\s*RELEASE\s*AUTH)\b",
            re.I,
        ),
    ),
    (
        5,
        re.compile(
            r"\b(submarine\s*contact|sonar\s*contact|special\s*forces|"
            r"special\s*ops|vip\s*movement|cryptographic|key\s*material)\b",
            re.I,
        ),
    ),
    (
        4,
        re.compile(
            r"\b(FRAGO|WMSG|FRAGMENTARY\s*ORDER|WARNING\s*ORDER|"
            r"mine[-\s]like|MILCO|hostile\s*intent|weapons\s*tight|"
            r"EMCON\s*ALPHA|NOFORN)\b",
            re.I,
        ),
    ),
    (
        3,
        re.compile(
            r"\b(SITREP|SOCINT|INTREP|SPOT\s*REP|contact\s*report|"
            r"ROE\b|rules\s*of\s*engagement|OPSEC|EMCON|EW\b|"
            r"jamming|GPS\s*integrity|IW[/\s]|disinfo|dark\s*vessel)\b",
            re.I,
        ),
    ),
    (
        2,
        re.compile(
            r"\b(POSREP|POSITION\s*REPORT|routine\s*patrol|LOGCELL|"
            r"fuel\s*state|chop\s*order|OPTASK)\b",
            re.I,
        ),
    ),
]


def infer_surveillance_security_level(
    text: str,
    report_class: str | None = None,
) -> int:
    """Marine/STANAG traffic: levels 2–6 from markings, report class, and ops keywords."""
    marked = infer_security_level(text)
    if marked >= 2:
        return marked

    rc = (report_class or "OTHER").strip().upper() or "OTHER"
    level = _STANAG_CLASS_BASE.get(rc, 2)

    combined = text or ""
    for bump, pattern in _STANAG_SENSITIVITY:
        if pattern.search(combined):
            level = max(level, bump)

    return _clamp_level(max(2, min(6, level)))


def infer_released_to(text: str, security_level: int) -> str:
    """Derive release category; honor REL TO … when present."""
    if text:
        m = _RELEASE_HINT.search(text)
        if m:
            tail = " ".join(m.group(2).split())
            return f"REL_TO_{tail}"[:120]

        if _NATO_ONLY.search(text):
            return "NATO_ONLY"
        if _FVEY.search(text):
            return "REL_TO_FVEY"
        if _EU_ONLY.search(text):
            return "EU_ONLY"
        if _DEU.search(text):
            return "DEU_ONLY"

    if security_level >= 5:
        return "NATO_SECRET_DEFAULT"
    if security_level == 4:
        return "NATO_SECRET"
    if security_level == 3:
        return "NATO_CONFIDENTIAL"
    if security_level == 2:
        return "NATO_RESTRICTED"
    return _DEFAULT_RELEASED


def ranger_roles_for(security_level: int, released_to: str) -> list[str]:
    """Knox/Ranger DLS keyword roles (Phase-1 ingest — align policies in Ranger)."""
    roles = ["triton_ops_read"]
    if security_level >= 3:
        roles.append("triton_ops_confidential_read")
    if security_level >= 4:
        roles.append("triton_ops_secret_read")
    if security_level >= 5:
        roles.append("triton_ops_top_secret_read")
    rt = (released_to or "").upper()
    if rt.startswith("REL_TO_FVEY") or "FVEY" in rt:
        roles.append("triton_ops_fvey_read")
    if rt.startswith("DEU"):
        roles.append("triton_ops_deu_read")
    return sorted(set(roles))


def label_document(
    text: str,
    *,
    source_type: str | None = None,
    report_class: str | None = None,
) -> SecurityLabels:
    st = (source_type or "").strip().lower()
    if st == "surveillance":
        level = infer_surveillance_security_level(text, report_class)
    else:
        level = infer_security_level(text)
    released = infer_released_to(text, level)
    return SecurityLabels(
        security_level=level,
        released_to=released,
        ranger_role=ranger_roles_for(level, released),
    )