# BSI / CERT-Bund Feed-Probe (Live)

Stand der Messung: **01.12.2026, 04:38 (Europe/Vienna)** · ausgeführt von Cloud-Agent (`GET`/`urllib`, User-Agent `Triton-BSI-Feed-Probe/1.0`).  
**Keine Integration** — nur Dokumentation für geplantes `iceberg.defense.bsi_cyber_advisories`.  
Siehe auch: [IMPLEMENTIERUNGSPLAN_BSI_CYBER_HYBRID.md](./IMPLEMENTIERUNGSPLAN_BSI_CYBER_HYBRID.md).

---

## 1. Kurzfazit

| Priorität | Feed | Eignung Triton (Ostsee / hybrid) |
| :-- | :-- | :-- |
| **P1** | [WID Security Advisory RSS](https://wid.cert-bund.de/content/public/securityAdvisory/rss) | Hohe **Aktualität** (250 Items), strukturierte Felder; Inhalt = **CVE/Produktschwachstellen**, selten maritim/GNSS |
| **P2** | [BSI BITS / CSW RSS](https://www.bsi.bund.de/SiteGlobals/Functions/RSSFeed/RSSNewsfeed/RSSNewsfeed_CSW.xml) | **Cybersicherheitswarnungen**; `description` oft leer → Volltext auf verlinkter HTML-Seite |
| **P3** | [BSI Presse RSS](https://www.bsi.bund.de/SiteGlobals/Functions/RSSFeed/RSSNewsfeed/RSSNewsfeed_Presse_Veranstaltungen.xml) | **Lage / Kampagne** (z. B. agentische KI), kein Feed für KRITIS-Sektor-Ereignisse |
| **Optional** | [Bürger-CERT RSS](https://wid.cert-bund.de/content/public/buergercert/rss) | Verbraucher-Software; für Showcase **ausblenden** |
| **Manuell** | BSI-Lagebericht (PDF) | **Kein** zuverlässiger RSS; jährlicher Import als `source_feed=bsi_lagebericht` |

**Detail-URLs WID:** `…/portal/wid/securityadvisory?name=WID-SEC-…` liefern per einfachem HTTP nur eine **SPA-Hülle** (~2,7 KB HTML); CVE-Listen **nicht** im RSS — JSON-Guesses unter `wid.cert-bund.de/content/public/…` → **404** (Stand Probe).

---

## 2. Erreichbare Feeds (Stichprobe)

| ID | `source_feed` (Vorschlag) | URL | HTTP | Items | `Content-Type` |
| :-- | :-- | :-- | :-- | :-- | :-- |
| F1 | `cert_bund_wid_sec` | `https://wid.cert-bund.de/content/public/securityAdvisory/rss` | 200 | 250 | `application/rss+xml` |
| F2 | `cert_bund_buergercert` | `https://wid.cert-bund.de/content/public/buergercert/rss` | 200 | 100 | `application/rss+xml` |
| F3 | `bsi_csw_bits` | `https://www.bsi.bund.de/…/RSSNewsfeed_CSW.xml` | 200 | 50 | `text/xml` |
| F4 | `bsi_presse` | `https://www.bsi.bund.de/…/RSSNewsfeed_Presse_Veranstaltungen.xml` | 200 | 40 | `text/xml` |
| F5 | `bsi_acs` | `https://www.bsi.bund.de/…/ACS_RSSNewsfeed.xml` | 200 | 27 | `text/xml` |
| F6 | `bsi_nesas` | `https://www.bsi.bund.de/…/RSSNewsfeed_NESAS.xml` | 200 | 30 | `text/xml` |

Vollständige BSI-Übersicht: [bsi.bund.de RSS-Seite](https://www.bsi.bund.de/DE/Service-Navi/Abonnements/RSS/rss_node.html). Mehrere legacy-Pfade (`RSSKurzinfo.xml`, `RSSBITS.xml`) → **404**; Kurzinfos ≈ **F1**.

### Keyword-Relevanz (F1, 250 Items)

| Muster | Treffer | Hinweis |
| :-- | :--: | :-- |
| maritim / Hafen / port | 0 | — |
| GNSS / GPS / Galileo | 0 | — |
| Seekabel / Untersee | 0 | — |
| Schiff / AIS | 0 | — |
| SCADA / OT / ICS | 13 | Viele **False Positives** (z. B. „OT“ in „OpenSSL“) |

---

## 3. Feld-Mapping → `iceberg.defense.bsi_cyber_advisories`

Zieltabelle (Plan):

```sql
-- cdw-analyse/ (geplant)
advisory_id, source_feed, published_at, ingested_at,
title, summary, severity, cve_ids, tags,
link_url, content_sha256, bsi_category
```

### 3.1 Feed F1 — WID Security Advisory (`cert_bund_wid_sec`)

| Iceberg-Spalte | RSS 2.0 Quelle | Transform / Regel |
| :-- | :-- | :-- |
| `advisory_id` | `item/link` | Query-Parameter `name=` extrahieren, z. B. `WID-SEC-2026-4658`; **PK** |
| `source_feed` | Konstante | `'cert_bund_wid_sec'` |
| `published_at` | `item/pubDate` | RFC-822 → `TIMESTAMP WITH TIME ZONE` (UTC) |
| `ingested_at` | Laufzeit NiFi | `now()` UTC beim Commit |
| `title` | `item/title` | Plain text; Prefix `[NEU]`/`[UPDATE]` beibehalten oder in `tags` |
| `summary` | `item/description` | HTML entfernen falls vorhanden; max. Länge z. B. 8k |
| `severity` | `item/category` **und** `title` | siehe **Schweregrad-Mapping** unten |
| `cve_ids` | — | **nicht** im RSS; `ARRAY[]` oder später nach Detail-API/HTML |
| `tags` | `item/category` + Title-Prefix | z. B. `['hoch']`, optional `['UPDATE']` aus Titel |
| `link_url` | `item/link` | Voll-URL unverändert |
| `content_sha256` | — | `SHA256(title + '|' + summary + '|' + link)` |
| `bsi_category` | Heuristik | Default `Produktschwachstelle`; bei Keyword-Match siehe §3.6 |

**Schweregrad-Mapping (F1):**

| RSS-Signal | `severity` |
| :-- | :-- |
| `category` = `kritisch` oder Titel `[kritisch]` | `critical` |
| `category` = `hoch` oder Titel `[hoch]` | `high` |
| `category` = `mittel` oder Titel `[mittel]` | `medium` |
| `category` = `niedrig` / `gering` oder Titel `[niedrig]` | `low` |
| kein Treffer | `medium` (Default) oder `unknown` |

**Dedup:** gleiches `advisory_id` → Upsert nur wenn `content_sha256` weicht (Updates im Titel `[UPDATE]`).

---

### 3.2 Feed F2 — Bürger-CERT (`cert_bund_buergercert`)

| Iceberg-Spalte | RSS-Quelle | Transform |
| :-- | :-- | :-- |
| `advisory_id` | `item/link` | Query `uuid=` → z. B. `BUERGER-009cfe17-a599-48b9-8cbb-063426d5e77b` |
| `source_feed` | — | `'cert_bund_buergercert'` |
| `published_at` | `item/pubDate` | wie F1 |
| `title` | `item/title` | — |
| `summary` | `item/description` | — |
| `severity` | — | meist **keine** `category`; aus Titel „kritisch/hoch“ parsen oder `unknown` |
| `cve_ids` | — | `ARRAY[]` |
| `tags` | — | `['buergercert']` |
| `link_url` | `item/link` | — |
| `content_sha256` | — | wie F1 |
| `bsi_category` | — | `Verbraucher_Software` |

**Showcase-Empfehlung:** In Trino ingest **filter** `source_feed != cert_bund_buergercert` oder separater Flag `include_buergercert=0`.

---

### 3.3 Feed F3 — BSI BITS / CSW (`bsi_csw_bits`)

| Iceberg-Spalte | RSS-Quelle | Transform |
| :-- | :-- | :-- |
| `advisory_id` | `item/link` | Letztes Pfadsegment oder BITS-ID aus URL, z. B. `BITS-2026-306805-1032` aus `…/2026-306805-1032_bits.html` |
| `source_feed` | — | `'bsi_csw_bits'` |
| `published_at` | `item/pubDate` **falls leer** | `dc:date` / erster Parse aus `link` oder `ingested_at` |
| `title` | `item/title` | z. B. `Version 1.0: NGINX - …` |
| `summary` | `item/description` | oft **leer** → optional zweiter Fetch HTML `<main>`-Teaser (nicht in RSS-Probe) |
| `severity` | `item/title` | „kritisch“ → `critical`; „hoch“ → `high`; sonst `medium` |
| `cve_ids` | — | `ARRAY[]` bis BITS-HTML geparst |
| `tags` | — | `['BITS']` |
| `link_url` | `item/link` | `https://www.bsi.bund.de/SharedDocs/Cybersicherheitswarnungen/…` |
| `content_sha256` | — | wie F1 |
| `bsi_category` | — | `Cybersicherheitswarnung` |

---

### 3.4 Feed F4 — BSI Presse (`bsi_presse`)

| Iceberg-Spalte | RSS-Quelle | Transform |
| :-- | :-- | :-- |
| `advisory_id` | `item/link` | Slug aus HTML-URL, z. B. `261126_agentische-KI` |
| `source_feed` | — | `'bsi_presse'` |
| `published_at` | `item/pubDate` | — |
| `title` | `item/title` | — |
| `summary` | `item/description` | Presse-Teaser |
| `severity` | — | **kein** CVE-Schweregrad; `NULL` oder fest `informational` |
| `cve_ids` | — | `ARRAY[]` |
| `tags` | — | `['presse']` |
| `link_url` | `item/link` | — |
| `content_sha256` | — | — |
| `bsi_category` | Heuristik | `Lagekommunikation` / bei Match `Hybride_Bedrohung` |

---

### 3.5 Manuell — BSI-Lagebericht (`bsi_lagebericht`)

| Iceberg-Spalte | Quelle | Transform |
| :-- | :-- | :-- |
| `advisory_id` | Redaktion | z. B. `BSI-LAGEBERICHT-2025` |
| `source_feed` | — | `'bsi_lagebericht'` |
| `published_at` | PDF-Metadaten / Presse | Erscheinungsdatum |
| `title` | — | z. B. `BSI-Lagebericht zur IT-Sicherheit 2025` |
| `summary` | Kurzfassung / Kap.-Abstract | pro Kapitel optional **mehrere Zeilen** mit Suffix `-KRITIS`, `-GNSS` |
| `severity` | — | `NULL` |
| `tags` | Kapitel | `['KRITIS','Maritim',…]` |
| `bsi_category` | Kapitel | z. B. `KRITIS_Stoerung`, `GNSS_Stoerung` |

Kein RSS in der Probe — Import **Batch**, nicht stündlich.

---

### 3.6 Heuristik `bsi_category` (Triton-Ostsee, optional)

Nur auf `title` + `summary` (Groß-/Kleinschreibung egal); erste Trefferregel gewinnt:

| Regex (vereinfacht) | `bsi_category` |
| :-- | :-- |
| `GNSS\|GPS\|Galileo\|PNT\|Spoofing\|Jamming` | `GNSS_Stoerung` |
| `Seekabel\|Untersee.*[Kk]abel\|pipeline` | `Sabotage_Leitungsinfra` |
| `Hafen\|maritim\|[Ss]chiff\|AIS\|Hafenanlage` | `Hybride_Bedrohung` (maritim) |
| `SCADA\|ICS\|OT[^a-z]\|Industrie` | `KRITIS_Stoerung` (OT; Vorsicht False Positives) |
| `APT\|Angreifergruppe\|staatlich` | `APT_Aufklaerung` |
| sonst (F1/F3) | `Produktschwachstelle` |
| F4 | `Lagekommunikation` |

---

## 4. NiFi-Normalform (JSON pro FlowFile, Vorschlag)

Ein Record **nach** RSS-Parse, **vor** Kafka/Iceberg:

```json
{
  "advisory_id": "WID-SEC-2026-4658",
  "source_feed": "cert_bund_wid_sec",
  "published_at": "2026-11-30T12:49:06Z",
  "title": "[UPDATE] [hoch] NGINX: Mehrere Schwachstellen",
  "summary": "Ein entfernter, anonymer Angreifer kann …",
  "severity": "high",
  "cve_ids": [],
  "tags": ["hoch", "UPDATE"],
  "link_url": "https://wid.cert-bund.de/portal/wid/securityadvisory?name=WID-SEC-2026-4658",
  "content_sha256": "hex…",
  "bsi_category": "Produktschwachstelle"
}
```

`ingested_at` setzt der Sink beim Schreiben, nicht der Parser.

---

## 5. Offene Punkte (vor Implementierung)

1. **CVE-IDs:** nur über WID-Detail (SPA) oder CSAF — nicht in RSS; Phase 1 kann `cve_ids = []` belassen.  
2. **BITS/Presse-Volltext:** optional HTML-Fetch + `summary`-Anreicherung (Rate-Limit beachten).  
3. **Severity `informational`:** nicht in geplanter CHECK-Constraint — DDL ggf. erweitern oder Presse-severity `NULL`.  
4. **Recht:** nur öffentliche Feeds; Speicherung von Teaser-Texten im Lakehouse dokumentieren.

---

*Probe-Report — Showcase / Training. Keine amtliche BSI-CERT-Freigabe.*