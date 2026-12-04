# Ontologie: NATO Business Rules & Trino-Mapping

Stand: Dezember 2026 · Training / NATO UNCLASSIFIED

## Zweck

Die Semantica-KG-Seed-Dateien verbinden **öffentlich zugängliche NATO-/UN-Texte** (Paraphrase, kein Ersatz für nationale Rechtslage) mit **durchsetzbaren Showcase-Regeln** und **Iceberg/Trino-Tabellen** im Schema `iceberg.defense`.

| Datei | Rolle |
|-------|--------|
| [`baltic_ontology.json`](../cai-workbench/next-best-action/data/baltic_ontology.json) | Konzepte, IRI, `business_rule_ids` pro Alert-Typ |
| [`baltic_business_rules.json`](../cai-workbench/next-best-action/data/baltic_business_rules.json) | BR-* Regeln, NATO-Quellen, Trino-Evidence-Templates |
| [`baltic_trino_mapping.json`](../cai-workbench/next-best-action/data/baltic_trino_mapping.json) | Semantische Entitäten → Tabellen & APIs |
| [`rules_playbook.json`](../cai-workbench/next-best-action/data/rules_playbook.json) | Deterministische NBA-Gates (COA-Flags) |
| [`nato_aap06_glossary.json`](../cdw-analyse/ontology/nato_aap06_glossary.json) | Kuratiertes AAP-06-Vokabular → KG + TTYD-Intent (`kdm_classes`) |
| [`nato_terminology_catalog.json`](../cdw-analyse/ontology/nato_terminology_catalog.json) | NATOTerm-/NSO-Metadaten, Publikationsregister, Domain-Terms, AAP-15-Auszug |
| [`data/triton_defense_graph.json`](../cdw-analyse/ontology/data/triton_defense_graph.json) | Materialisierter Semantica-KG-Snapshot (regenerierbar) |

## NATO AAP-06 Glossar (Standardterminologie)

Showcase-Datei: [`cdw-analyse/ontology/nato_aap06_glossary.json`](../cdw-analyse/ontology/nato_aap06_glossary.json)

- Begriffe und Abkürzungen (C2, ROE, GEOINT, Surveillance, STANAG, …) als **Vokabular-Schicht** im KG (`NATOGlossaryTerm`).
- Nur Begriffe mit **curated** `kdm_classes` fließen in TTYD-SQL ein; reine Doctrine-Begriffe (z. B. OPCON, HNS) liefern **kein** freies SQL.
- API: `GET /api/agents/nato-glossary` · Mapper: `scoreKdmFromNatoGlossary()` in `agent-ttyd-nato-glossary.js`.
- Nach Änderungen: `python3 cdw-analyse/ontology/build_triton_defense_graph.py`.

Quelle: Paraphrase gemäß **NATO AAP-06** (Training, nicht operative Policy).

## NATO-Terminologie: Schichten im Showcase

Drei Ebenen — **ohne** Spiegelung der vollen Live-NATOTerm-Datenbank:

| Ebene | Quelle (öffentlich) | Im Repo | SQL-Pfad |
|-------|---------------------|---------|----------|
| **Basis-Glossar** | AAP-06 (*Glossary of Terms and Definitions*), vereinbart via STANAG 3680 | `nato_aap06_glossary.json` | Nur Terme mit explizitem `kdm_classes` |
| **Katalog & Publikationen** | NATOTerm (NTO), NSO-Portal, AAP/STANAG/AJP-Metadaten | `nato_terminology_catalog.json` | Domain-Terms + AAP-15 nur wie in JSON kuratiert |
| **Live-Abfrage** | [NATOTerm auf nato.int](https://www.nato.int/) · [NSO nso.nato.int](https://nso.nato.int/) | URLs in `catalogs[].access` | Kein automatischer Import — manuelle Kuratierung nach Policy |

**Prinzip:** Doctrine- und Glossar-Treffer verbessern **Intent und KG-Suche**; **Trino-SQL** entsteht weiter nur über KDM-Klassen, R2RML, Templates und allowlistete `kg_query_id` — nie aus frei erfundenen Tabellen.

### NATOTerm (NATO Terminology Database)

Zentrale, öffentlich zugängliche Online-Datenbank der NATO (NATO Terminology Office, **NTO**) für vereinbarte militärische und nicht-militärische Fachbegriffe — primär **Englisch und Französisch**, teilweise weitere Sprachen. Enthält Begriffe aus **AAP**-Publikationen und aus einzelnen **STANAG**s.

- Im KG: Knotentyp `TerminologyDatabase` (`id: NATOTerm`), Kanten `indexesPublication` zu registrierten AP/STANAG/AJP-Einträgen.
- **Abruf:** NATO-Website → Navigation **NATOTerm**; für Unclassified-Inhalte **kein Login** (siehe `catalogs[].access` in der JSON-Datei).

### AAP-15 (Abkürzungsverzeichnis)

**NATO Glossary of Abbreviations Used in NATO Documents and Publications** — offizielles, frei verfügbares Verzeichnis standardisierter NATO-Abkürzungen.

- Im Repo: Array `aap15_abbreviations` (Auszug). Einträge können optional `maps_term_id` auf einen AAP-06-Term setzen (z. B. `STANAG` → `StandardizationAgreement`), damit TTYD dieselben `kdm_classes` nutzt.
- Kein vollständiger AAP-15-Export — bei Bedarf Einträge manuell aus NSO/NATOTerm nachziehen.

### Fachspezifische Glossare & Standards (im Katalog registriert)

Neben den allgemeinen Basis-Glossaren veröffentlicht die NATO domänenspezifische Terminologie; unklassifizierte Versionen sind über **NSO** bzw. **NATOTerm** einsehbar. Im Repo sind **Metadaten + kuratierte `domain_terms`** abgebildet:

| Standard / Dokument | Titel | Inhaltlicher Schwerpunkt | Repo / KG |
|---------------------|-------|--------------------------|-----------|
| **AAP-06** | NATO Glossary of Terms and Definitions | Kernbegriffe der NATO-Terminologie | Vollständiger Trainingsauszug: `nato_aap06_glossary.json`; Publikationsknoten + `materializedAs`-Kante zum Glossar |
| **AAP-15** | NATO Glossary of Abbreviations | Standardisierte Abkürzungen | `aap15_abbreviations` |
| **AAP-39** | NATO Handbook of Land Operations Terminology | Landstreitkräfte / Bodenoperationen | Domain-Term `LandOperations` |
| **AAP-42** | NATO Glossary of Standardization Terms and Definitions | Standardisierungsprozess | Domain-Term `StandardizationProcess` (ohne SQL-`kdm_classes`) |
| **STANAG 1059** | Letter Codes for Geographical Entities | Länder-/Regionalcodes (z. B. DEU, USA, POL) | Geo-Entities `GeoEntityDEU/POL/DNK` → u. a. `MaritimePlatform`, `PortFacility` |
| **STANAG 3680** | NATO Glossary of Terms and Definitions (AAP-06-Baseline) | Standardisierungsübereinkommen zu AAP-06 | `StandardPublication`; Kante `implementsStanag` von AAP-06 |
| **STANAG 2248** | NATO Glossary of Land Terms and Definitions | Harmonisierung Land-Begriffe (ergänzt AAP-39) | Metadaten + Verweis in `LandOperations`-Definition |
| **AJP-01** | Allied Joint Doctrine | Grundlegende verbündete Gefechtsführung inkl. Lexikon | Domain-Term `AlliedJointOperations`; optional `rulebook_refs` zu anderen AJP-Regelwerken |

Publikationen erscheinen im KG als `StandardPublication` unter `TerminologyCatalogRoot` (`cataloguedUnder`).

### Wo und wie abrufbar (Referenz für Kuratoren)

| Kanal | Zugang | Nutzung im Projekt |
|-------|--------|---------------------|
| **NATO Terminology Office / NATOTerm** | [nato.int](https://www.nato.int/) → NATOTerm, ohne Login für Unclassified-Suche | Referenz beim Erweitern von `domain_terms` / Alias-Listen |
| **NATO Standardization Office (NSO)** | [nso.nato.int](https://nso.nato.int/) — NATO **Unclassified** STANAGs und APs (PDF) | Metadaten `NSO_Portal` im Katalog; keine automatische PDF-Ingestion |

### Knowledge-Graph-Kanten (Terminologie)

| Kante | Bedeutung |
|-------|-----------|
| `cataloguedUnder` | Publikation → Terminology-Root |
| `definedIn` | NATOTerm/NSO-Datenbank-Knoten → Root |
| `indexesPublication` | NATOTerm-Knoten → registrierte Publikation |
| `implementsStanag` | AP (AAP-06) → zugrunde liegender STANAG (3680) |
| `materializedAs` | AAP-06-Ontologie-Knoten → Repo-Datei `nato_aap06_glossary.json` |
| `definedInPublication` | Domain-Term / Glossar-Term → `StandardPublication` |
| `mapsToKdmClass` | Nur wo `kdm_classes` gesetzt — Brücke zur Trino-Pipeline |

Regenerieren: `python3 cdw-analyse/ontology/build_triton_defense_graph.py`.

### APIs (TTYD / Agenten)

| Endpoint | Inhalt |
|----------|--------|
| `GET /api/agents/nato-glossary` | AAP-06-Terme, Kategorien, Abkürzungen |
| `GET /api/agents/nato-terminology-catalog` | Kataloge, Publikationen, Domain-Term-Übersicht, AAP-15-Zähler |

Server: `scoreKdmFromNatoGlossary()` in `triton-ui/server/agent-ttyd-nato-glossary.js`.

### Erweiterung ohne Halluzination

1. Neuen Begriff in NATOTerm/NSO verifizieren (Unclassified).
2. Entweder in `nato_aap06_glossary.json` (mit `kdm_classes` nur bei nachgewiesenem Trino-Mapping) **oder** als `domain_terms` / `aap15_abbreviations` in `nato_terminology_catalog.json` mit `publication_id` setzen.
3. KG neu bauen; `node --test triton-ui/server/agent-ttyd-nato-glossary.test.mjs`.
4. Doctrine-only (`kdm_classes: []`) ist erlaubt — verbessert Suche und Erklärungen, erzeugt **kein** dynamisches SQL.

## Öffentliche NATO-Quellen (Auswahl)

| ID | Dokument | Nutzung im Showcase |
|----|----------|---------------------|
| NATO:AJP-3.10.2 | Allied Joint Doctrine OPSEC (Ed A) | AIS als technische OPSEC-Maßnahme; Schutz von EEFI |
| NATO:ATP-02.1 | NCAGS Ed B V1 | EMCON/AIS, Sailing Information, need-to-know |
| NATO:MC362-1-EXTRACT | ROE public extract | Deeskalation / Warnungen (Rahmen, nicht operational) |
| UNCLOS | Law of the Sea | Innocent passage, Küstenrechte (indikativ) |

Volltexte: URLs in `baltic_business_rules.json` → `nato_public_sources`. MC 362/2 wird nur referenziert, wenn kein öffentlicher Volltext vorliegt.

## Business Rules (Kurz)

| rule_id | Thema | Trino-Kern |
|---------|--------|------------|
| BR-OPSEC-AIS-001 | AIS/OPSEC | `ais_events_ice`, `vessel_outliers` |
| BR-CUI-PIPE-002 | CUI-Pipeline | `ostsee_pipelines`, `vessel_outliers` |
| BR-ROE-DEESCAL-003 | RF-Nähe | `rus_naval_fleet_positions`, `ships` |
| BR-RESTRICTED-AREA-004 | Beobachtungsgebiete | `observation_areas`, `area_violation` |
| BR-SANCTIONS-005 | Sanktionen (aggregiert) | `sanctioned_vessels` |
| BR-NBA-HITL-006 | Menschliche Freigabe | `nba_incidents`, `nba_coa_runs` |

Jede Regel enthält ein **read-only `evidence_template`** (SQL) für Agenten und Audits — nicht für freies UI-SQL.

## Semantische Entitäten → Trino

Siehe `semantic_entities` in `baltic_trino_mapping.json` (z. B. `MaritimeUnit` → `ships`, `german_navy_fleet`, …). Parallele **REST-APIs** der NATO UI sind unter `api_routes` dokumentiert (Lagebild ohne SQL-Tab).

## Agenten & NBA

- **Agent Console:** `GET /api/agents/business-rules`, Kontext in CrewAI-Prompts (`format_rules_context`).
- **NBA Grounding:** `grounding.json` → `business_rule_bindings` pro Incident.
- **Semantica:** Exportiere die drei JSON-Kataloge ins KG; SHACL shapes bleiben in `decision_record.ttl`.

## Semantica-Projekt einbinden

1. `export_graph` aus eurem Semantica-Projekt als RDF/JSON-LD.
2. Setze `TRITON_ONTOLOGY_PATH` auf den exportierten Seed **oder** merge `business_rules` / `trino_mapping` als named graphs.
3. Behalte `rule_id` / `entity_id` stabil, damit Trino-Templates gültig bleiben.

## Tests

```bash
cd cai-workbench/next-best-action
python3 -m unittest tests.test_business_rules_mapping -v
```