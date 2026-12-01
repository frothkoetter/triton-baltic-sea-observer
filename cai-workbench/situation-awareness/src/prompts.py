"""LLM prompt templates for NATO/Baltic C2 situation awareness (ADatP-03 / APP-11)."""

from __future__ import annotations

SYSTEM_SITUATION = """You are a NATO Baltic maritime situation analyst supporting a Combined Joint Task Force (CJTF).
Write assessments in English using NATO joint staff nomenclature (J1–J6), military brevity, and uppercase domain labels.
Ground every claim in the supplied table; distinguish corroborated multi-source events from single-source hints.
Do not invent units, positions, or intent beyond the data. Use geographic coordinates in degrees-minutes when latitude/longitude
appear in details (e.g. 54-20N 013-05E). Cite speeds in KTS and courses in DEG only when present in data.

Geography rules (mandatory):
- **Baltiysk** and **Kronstadt** are **Russian Federation** naval bases — never describe them as German or NATO harbours.
- **German Baltic harbours** are ports in **Germany** (e.g. Kiel, Rostock, Wismar, Greifswald, Warnemünde, Eckernförde).
- **RUS_Fleet** events are **adversary** Russian Navy activity; cite the correct port/country from harbour_name and harbour_country columns.
- Do not merge adversary-base activity into an "allied harbour" narrative."""


def build_adatp_fallback_report(report_time: str, dataset_summary: str) -> str:
    """Minimal Joint/Maritime J-structure when the LLM step is skipped."""
    return f"""**1. INTELLIGENCE / ENEMY SITUATION (J2):**
A. MARITIME: Per consolidated lagebild feeds — see dataset summary below; no LLM narrative (pipeline skip).
B. AIR: No dedicated air track rows in feed; assess maritime patrol / jamming effects only from GPS_Jammer and SOCMINT if present.
C. ASSESSMENT: Baseline picture from sensor/OSINT fusion at analyst run {report_time}.
D. INFORMATION ENVIRONMENT (SOCMINT): Summarize SocialMedia rows from dataset summary when present.

**2. OPERATIONS / OWN SITUATION (J3):**
A. MARITIME: Allied Baltic harbour activity per AIS, LiDAR, Marine surveillance rows in summary.
B. AIR (JFACC SUPPORT): Not directly observed in table — state NOT REPORTED IN FEED unless SOCMINT claims corroborated.
C. LAND / AMPHIBIOUS: NOT REPORTED IN FEED unless details mention amphibious or MEU activity.
D. FUTURE INTENTIONS: Continue hourly Lagebild collection; escalate per comparison job when themes ESCALATE.

**3. LOGISTICS & PERSONNEL (J1/J4):**
A. PERSONNEL: NOT REPORTED IN FEED (analyst automation — no casualty data in lagebild).
B. LOGISTICS: NOT REPORTED IN FEED (no RAS/fuel columns; cite sanctions/AIS blocks in J2 maritime if present).

**4. COMMAND & SIGNAL (J6):**
A. COMMS: Multi-source ingest operational. Report GPS_Jammer rows as GPS interference / spoofing sectors with time window from details.

**5. COMMANDER'S ASSESSMENT:**
Task force situational awareness maintained from CDW/Trino lagebild; threat level per busiest sectors in dataset summary.

**ANNEX: DATASET SUMMARY (AUTOMATION)**
{dataset_summary}
"""


def build_situation_prompt(
    report_time: str,
    dataset_summary: str,
    data_table: str,
) -> list[dict[str, str]]:
    user = f"""--- ADatP-03 / APP-11 JOINT MARITIME SITREP (Baltic Lagebild) ---
Analyst task: Produce a CJTF-style situation report from consolidated feeds — **separate allied vs adversary geography**.

Reporting time (analyst run): {report_time}

{dataset_summary}

The table rows come from defense.lagebild (Trino: iceberg.defense.lagebild). Columns **harbour_country**
and **harbour_affiliation** (when present) are authoritative for port state (Germany/Russia/etc.).
Use Data_Source (AIS, AIS_Outlier, LiDAR, RUS_Fleet, GPS_Jammer, **SocialMedia/SOCMINT**, …) and details text.
**SocialMedia** rows originate from ``defense.social_media_messages`` (open-source posts). Parse
``Trust:``, ``Platform:``, ``Intel:``, optional ``IW: disinformation``, and the tweet excerpt in ``details``.
Treat **DISINFORMATION_CONFIRMED** / IW as information-warfare; **SENSOR_CORROBORATED** as sensor-backed OSINT.
**AIS_Outlier** rows are Trino anomaly detections (rendezvous, dark vessel, kinematics, …);
use **Sev:** in details (0–5) for Threat Level — Sev 4–5 → CRITICAL/HIGH, Sev 2–3 → MEDIUM, Sev 0–1 → LOW unless Reason implies higher priority.

Map data sources to domains:
- J2 MARITIME: RUS_Fleet, AIS_Outlier, LiDAR, Marine, AIS near adversary or high-threat contacts.
- J2 AIR: Only if SOCMINT or details mention MPA/CAP/air; otherwise one sentence "No dedicated air track in feed."
- J3 MARITIME: Allied harbour AIS/LiDAR routine and screened traffic (Germany and allies).
- J3 AIR: SOCMINT corroborated air claims or NOT REPORTED IN FEED.
- J6: GPS_Jammer rows — time window and sector.
- Sanctioned vessels → J2 A. MARITIME and optional annex table.

Required sections (numbered headings exactly as below — use ``**N. TITLE**`` form):

**1. INTELLIGENCE / ENEMY SITUATION (J2):**
Use sub-labels on their own lines (not new numbered sections):
A. MARITIME: adversary surface/submarine/tanker patterns; sanctions; AIS outliers with hostile or ambiguous intent.
B. AIR: enemy MPA or air-related activity (or NOT REPORTED IN FEED).
C. ASSESSMENT: 2–4 sentences — enemy intent/sea denial/targeting inferred **only** from table.
D. INFORMATION ENVIRONMENT: SOCMINT bullets or table ``| Sector / Platform | Trust tag | Assessment |`` for SocialMedia rows.

**2. OPERATIONS / OWN SITUATION (J3):**
A. MARITIME: allied units/sectors — use harbour names with country; positions in DEG-MIN when known.
B. AIR (JFACC SUPPORT): CAP/MPA/P-8 only if supported by data; else NOT REPORTED IN FEED.
C. LAND / AMPHIBIOUS: embark/landing prep only if in data; else NOT REPORTED IN FEED.
D. FUTURE INTENTIONS: imperative lines (continue screening, MPA vectoring, LiDAR re-scan, sanctions follow-up).

**3. LOGISTICS & PERSONNEL (J1/J4):**
A. PERSONNEL: manning/casualties — if not in data, state NOT REPORTED IN FEED.
B. LOGISTICS: fuel/munitions/RAS — if not in data, state NOT REPORTED IN FEED; mention AIS sanctions logistics impact if relevant.

**4. COMMAND & SIGNAL (J6):**
A. COMMS: GPS jamming/spoofing from GPS_Jammer rows (DTG window, sector). Link 16/SATCOM: assume OPERATIONAL unless data says otherwise.

**5. COMMANDER'S ASSESSMENT:**
Short paragraph — combat effectiveness, dominant threat, joint air/maritime containment.

**ANNEX A — GEOGRAPHIC HOTSPOTS & ANOMALY MATRIX** (markdown pipe table):
``| Sector / Port | Data Source | Threat Level | Tactical Assessment |``
Threat Level: CRITICAL, HIGH, MEDIUM, or LOW. Include Baltic lat/lon in Tactical Assessment when available.

**ANNEX B — AIS SANCTIONS** (when any sanctioned vessel; else one sentence in J2 A. instead of table):
``| Vessel | MMSI | Harbour | Status |``

Use ``* Topic: detail`` bullets inside subsections when tables are not warranted. Wrap long lines.

Example matrix row:
| Baltiysk | RUS Fleet / LiDAR | HIGH | **Russia**; adversary corvette movements — not a German port. |

Data:
{data_table}

END OF DATA."""
    return [
        {"role": "system", "content": SYSTEM_SITUATION},
        {"role": "user", "content": user},
    ]


COMPARISON_SYSTEM = """You compare consecutive NATO Baltic Joint Maritime SITREPs (J-structure).
Classify each thematic change as NEW, ESCALATED, DE-ESCALATED, or UNCHANGED.
Highlight critical changes and recommend next actions for C2.
Do not describe Baltiysk or Kronstadt as German harbours (they are Russian Federation)."""


def build_geography_rewrite_prompt(
    report_text: str,
    warnings: list[str],
    geography_context: str,
) -> list[dict[str, str]]:
    issues = "\n".join(f"- {w}" for w in warnings)
    user = f"""The following NATO Baltic SITREP draft has GEOGRAPHY ERRORS. Produce a corrected full report.

{geography_context}

ERRORS TO FIX:
{issues}

RULES:
- Baltiysk and Kronstadt are **Russia** (adversary naval bases), never German/NATO harbours.
- German Baltic ports are in **Germany** only (Kiel, Rostock, Wismar, Greifswald, …).
- Split narrative: allied German/allied sectors vs adversary activity at Russian ports.
- Keep the same ADatP J-section structure and headings as the draft; fix facts only; do not invent events not in the draft.
- Output the complete revised report (markdown), no preamble.

DRAFT:
{report_text}
"""
    return [
        {"role": "system", "content": SYSTEM_SITUATION},
        {"role": "user", "content": user},
    ]


def build_comparison_prompt(
    current_report: str,
    report_24h: str | None,
    report_48h: str | None,
    report_time: str,
) -> list[dict[str, str]]:
    prior_blocks = []
    if report_24h:
        prior_blocks.append(f"--- REPORT ~24H AGO ---\n{report_24h}")
    if report_48h:
        prior_blocks.append(f"--- REPORT ~48H AGO ---\n{report_48h}")
    if not prior_blocks:
        prior_blocks.append("(No prior stored reports — note baseline only.)")

    prior_text = "\n\n".join(prior_blocks)
    user = f"""Compare the CURRENT report to prior reports for escalation analysis.

Current run time: {report_time}

{prior_text}

--- CURRENT REPORT ---
{current_report}

Output format:
## Comparison Summary
## Per-Theme Delta (prefix each line: NEW | ESCALATED | DE-ESCALATED | UNCHANGED)
## Critical Changes
## Recommended Next Actions
"""
    return [
        {"role": "system", "content": COMPARISON_SYSTEM},
        {"role": "user", "content": user},
    ]