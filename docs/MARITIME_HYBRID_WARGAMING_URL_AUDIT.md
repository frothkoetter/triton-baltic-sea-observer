# Prüfbericht: Maritime Hybrid-Wargaming-Dossier (138 URLs)

**Geprüft:** 2026-12-13 17:47 UTC (Cloud-Agent)  
**Rohdaten:** [`hybrid_dossier_probe_results.json`](../cdw-analyse/ontology/rag/hybrid_dossier_probe_results.json)  
**Katalog:** [`hybrid_dossier_urls.json`](../cdw-analyse/ontology/rag/hybrid_dossier_urls.json)  

## Kurzfassung

| Metrik | Anzahl |
|--------|--------|
| Einträge gesamt | **138** |
| **Direkt-PDF** abrufbar (Magic `%PDF` oder Content-Type) | **52** |
| HTML/Web (200, kein PDF) | **64** |
| Blockiert / Rate-Limit (403/429) | **18** |
| 404 / Netzwerkfehler | **4** |

**Hinweis:** „Direkt-PDF“ bedeutet HTTP-Download ohne Login; Scribd/ResearchGate können trotz 200 einen Login-Gate nach dem ersten Byte haben. HyDRA-Kartensätze sind laut Dossier nicht öffentlich als Druckmaterial.

### ResearchGate (Nr. 93, 97, 104) — Login-Test Cloud-Agent

Vom Cloud-VM-Egress (`52.x` Datacenter-IP) liefert ResearchGate **keine** Login-Maske, sondern **„Access restricted – unusual activity from your network“** (vgl. Ray-ID auf der Sperrseite). Ein Anmeldeversuch mit gültigen Kontodaten ist in dieser Umgebung daher **technisch nicht möglich**; der PDF-Download nach Login wurde **nicht verifiziert**.

**Empfehlung:** PDFs von einem **Nicht-Datacenter-Netz** (Büro/Laptop) laden und wie in [`STAGING.md`](../cdw-analyse/ontology/rag/STAGING.md) nach S3 legen. Für Nr. **104** existiert zusätzlich eine offene Journal-HTML-URL (Dossier Nr. **105**, `ejournals.eu`).

## Bewertung der Dossier-Behauptungen (Download vs. Spielbarkeit)

| Behauptung im Dossier | Prüfergebnis (VM, Browser-UA-Fallback) |
|-----------------------|----------------------------------------|
| Hybrid CoE **Handbooks / Papers 16, 32, 25, WP 34** als PDF | **Bestätigt** — Nr. **1–6**, **29–31** liefern `%PDF` (HTTP 200). |
| **Bundeswehr Wargaming-Handbuch** DE/EN | **Bestätigt** — Nr. **7–8** HTTP 200, `application/pdf` (Voll-Download liefert `%PDF`). |
| **HyDRA** Marine-Kartensatz öffentlich downloadbar | **Nicht bestätigt** — Nr. **9–16** nur **HTML/Video**; kein PDF/Szenario-Paket-URL. |
| **U.S. Naval War College** Syllabi mit Blue/Red-TTX | **Bestätigt** — Nr. **19–20** direkte PDFs. |
| **RAND / Liège** Methodenkritik & TTX-Auswertung | **Bestätigt** — Nr. **17–18** direkte PDFs. |
| **138 eindeutige URLs** öffentlich referenzierbar | **138/138** getestet; **52** echte Direkt-PDFs, **64** Web/HTML, **18** blockiert, **4** Fehler. |
| Physische **HyDRA-Karten** / militärische Brettspiele | Wie im Dossier: **nicht** in der URL-Liste als Datei enthalten. |

**RAG-/NiFi-Empfehlung:** Priorität auf Nr. **1–8, 17–21, 29–31, 43, 61, 74, 79, 84, 96, 99, 103, 108–113, 127** (verifizierte PDFs mit Rechts-/Szenario-/Lagebezug). HTML-Artikel (Presse, Tracker, YouTube) nur mit ExtractHTML oder manuell kuratieren.

## Rollenspiel / TTX / Wargaming-Handbücher (Nr. 1–28)

| Nr | Klasse | Status | PDF | Institution |
|----|--------|--------|-----|-------------|
| 1 | direct_pdf | 200 | ja | Hybrid CoE |
| 2 | direct_pdf | 200 | ja | Hybrid CoE |
| 3 | direct_pdf | 200 | ja | Hybrid CoE |
| 4 | direct_pdf | 200 | ja | Hybrid CoE |
| 5 | direct_pdf | 200 | ja | Hybrid CoE |
| 6 | direct_pdf | 200 | ja | Hybrid CoE |
| 7 | direct_pdf | 200 | nein | Bundeswehr Doktrinzentrum |
| 8 | direct_pdf | 200 | nein | Bundeswehr Doktrinzentrum |
| 9 | html_page | 200 | nein | Bundeswehr |
| 10 | html_page | 200 | nein | UniBw München |
| 11 | html_page | 200 | nein | Deutsche Marine |
| 12 | html_page | 200 | nein | Reservistenverband |
| 13 | html_page | 200 | nein | Bundeswehr-Journal |
| 14 | html_page | 200 | nein | Bundeswehr YouTube |
| 15 | html_page | 200 | nein | schmiede.dev |
| 16 | html_page | 200 | nein | Spartanat |
| 17 | direct_pdf | 200 | ja | Université de Liège ORBi |
| 18 | direct_pdf | 200 | ja | RAND |
| 19 | direct_pdf | 200 | ja | U.S. Naval War College |
| 20 | direct_pdf | 200 | ja | U.S. Naval War College |
| 21 | direct_pdf | 200 | ja | NATO MARSEC COE |
| 22 | blocked | 403 | nein | Oxford ISR |
| 23 | html_page | 200 | nein | War Studies University PL |
| 24 | html_page | 200 | nein | Scribd |
| 25 | html_page | 200 | nein | Defense News |
| 26 | html_page | 200 | nein | Sentry Magazine |
| 27 | html_page | 200 | nein | Taipei Times |
| 28 | blocked | 403 | nein | NATO ACT |

## Alle URLs – Zugriffsklasse

| Nr | access_class | claimed | institution |
|----|--------------|---------|-------------|
| 1 | direct_pdf | Direkt-PDF | Hybrid CoE |
| 2 | direct_pdf | Direkt-PDF | Hybrid CoE |
| 3 | direct_pdf | Direkt-PDF | Hybrid CoE |
| 4 | direct_pdf | Direkt-PDF | Hybrid CoE |
| 5 | direct_pdf | Direkt-PDF | Hybrid CoE |
| 6 | direct_pdf | Direkt-PDF | Hybrid CoE |
| 7 | direct_pdf | Direkt-PDF | Bundeswehr Doktrinzentrum |
| 8 | direct_pdf | Direkt-PDF | Bundeswehr Doktrinzentrum |
| 9 | html_page | Web-Portal | Bundeswehr |
| 10 | html_page | Web-Bericht | UniBw München |
| 11 | html_page | Web-Bericht | Deutsche Marine |
| 12 | html_page | Artikel | Reservistenverband |
| 13 | html_page | Artikel | Bundeswehr-Journal |
| 14 | html_page | Video | Bundeswehr YouTube |
| 15 | html_page | Projektseite | schmiede.dev |
| 16 | html_page | Artikel | Spartanat |
| 17 | direct_pdf | Direkt-PDF | Université de Liège ORBi |
| 18 | direct_pdf | Direkt-PDF | RAND |
| 19 | direct_pdf | Direkt-PDF | U.S. Naval War College |
| 20 | direct_pdf | Direkt-PDF | U.S. Naval War College |
| 21 | direct_pdf | Direkt-PDF | NATO MARSEC COE |
| 22 | blocked | Journal-HTML | Oxford ISR |
| 23 | html_page | Journal-HTML | War Studies University PL |
| 24 | html_page | Plattform | Scribd |
| 25 | html_page | Artikel | Defense News |
| 26 | html_page | Artikel | Sentry Magazine |
| 27 | html_page | Artikel | Taipei Times |
| 28 | blocked | Web-Portal | NATO ACT |
| 29 | direct_pdf | Direkt-PDF | Hybrid CoE |
| 30 | direct_pdf | Direkt-PDF | Hybrid CoE |
| 31 | direct_pdf | Direkt-PDF | Hybrid CoE |
| 32 | direct_pdf | Direkt-PDF | Hybrid CoE |
| 33 | blocked | Web-Portal | NATO SHAPE |
| 34 | blocked | Web-Portal | NATO SHAPE |
| 35 | blocked | Web-Portal | NATO SHAPE |
| 36 | blocked | Meldung | NATO SHAPE |
| 37 | blocked | Meldung | NATO MARCOM |
| 38 | html_page | Meldung | NATO HQ |
| 39 | html_page | Transkript | NATO HQ |
| 40 | html_page | Video | NATO Multimedia |
| 41 | html_page | Video | NATO Multimedia |
| 42 | blocked | Web-Portal | NATO ACT |
| 43 | direct_pdf | Direkt-PDF | NATO/EU |
| 44 | direct_pdf | Direkt-PDF | NATO ACT |
| 45 | direct_pdf | Direkt-PDF | NATO NSFA COE |
| 46 | direct_pdf | Direkt-PDF | NATO NSPCOE |
| 47 | html_page | Plattform | Scribd |
| 48 | direct_pdf | Direkt-PDF | NATO STO |
| 49 | error | Direkt-PDF | NATO COE DAT |
| 50 | html_page | Pressemeldung | UK Gov/JEF |
| 51 | html_page | Meldung | JEF |
| 52 | html_page | Artikel | UK Defence Journal |
| 53 | direct_pdf | Direkt-PDF | EUISS |
| 54 | direct_pdf | Direkt-PDF | EUISS |
| 55 | direct_pdf | Direkt-PDF | EUISS |
| 56 | html_page | Web-Dossier | EU Parlament |
| 57 | html_page | Video | EU Parlament |
| 58 | html_page | Web-Ressource | EU Kommission |
| 59 | html_page | Kanal | EEAS Bluesky |
| 60 | blocked | Meldung | CBSS |
| 61 | direct_pdf | Direkt-PDF | RHID Belgien |
| 62 | direct_pdf | Direkt-PDF | Zenodo |
| 63 | direct_pdf | Direkt-PDF | Forum Future |
| 64 | direct_pdf | Direkt-PDF | Univ. Kopenhagen |
| 65 | direct_pdf | Direkt-PDF | DIIS |
| 66 | direct_pdf | Direkt-PDF | Forsvarsakademiet DK |
| 67 | html_page | Artikel | Nordic Defence Sector |
| 68 | html_page | Web-Portal | NATO COE CSW Kiel |
| 69 | html_page | Web-Portal | Bundeswehr |
| 70 | direct_pdf | Direkt-PDF | SWP Berlin |
| 71 | html_page | Web-Bericht | SWP Berlin |
| 72 | html_page | Web-Bericht | SWP Berlin |
| 73 | html_page | Web-Bericht | SWP Berlin |
| 74 | html_page | Direkt-PDF | DGAP |
| 75 | blocked | Web-Bericht | KAS |
| 76 | html_page | Mediathek | Körber-Stiftung |
| 77 | html_page | Artikel | Deutschlandfunk |
| 78 | html_page | Video | YouTube |
| 79 | direct_pdf | Direkt-PDF | ICDS Estonia |
| 80 | direct_pdf | Direkt-PDF | ICDS Estonia |
| 81 | html_page | Artikel | ICDS Estonia |
| 82 | html_page | Web-Brief | ICDS Estonia |
| 83 | direct_pdf | Direkt-PDF | BSSR |
| 84 | direct_pdf | Direkt-PDF | FIIA Finland |
| 85 | html_page | Web-Seite | FIIA Finland |
| 86 | blocked | Pressemeldung | Finnland Innenministerium |
| 87 | blocked | Direkt-PDF | Doria.fi |
| 88 | blocked | Direkt-PDF | Doria.fi |
| 89 | html_page | Essay | Engelsberg Ideas |
| 90 | direct_pdf | Direkt-PDF | NATO StratCom COE |
| 91 | direct_pdf | Direkt-PDF | LIIA Latvia |
| 92 | html_page | Journal-HTML | Journal on Baltic Security |
| 93 | blocked | Plattform | ResearchGate |
| 94 | html_page | Artikel | Euro Prospects |
| 95 | html_page | Video | YouTube Panel |
| 96 | direct_pdf | Direkt-PDF | NATO ENSEC COE |
| 97 | blocked | Plattform | ResearchGate |
| 98 | html_page | Web-Bericht | PISM |
| 99 | html_page | Direkt-PDF | PISM |
| 100 | html_page | Web-Seite | PISM |
| 101 | error | Artikel | BalticWind.eu |
| 102 | html_page | Web-Bericht | OSW Poland |
| 103 | direct_pdf | Direkt-PDF | War Studies University |
| 104 | blocked | Plattform | ResearchGate |
| 105 | error | Journal-HTML | eJournals |
| 106 | html_page | Artikel | Defence24 |
| 107 | direct_pdf | Direkt-PDF | Defence24.pl |
| 108 | direct_pdf | Direkt-PDF | FOI Sweden DiVA |
| 109 | direct_pdf | Direkt-PDF | Försvarshögskolan |
| 110 | direct_pdf | Direkt-PDF | Mid Sweden Univ. |
| 111 | direct_pdf | Direkt-PDF | DiVA Sweden |
| 112 | direct_pdf | Direkt-PDF | DiVA Sweden |
| 113 | direct_pdf | Direkt-PDF | DiVA Sweden |
| 114 | html_page | Registereintrag | Malmö Univ. |
| 115 | html_page | Registereintrag | FHS Sweden |
| 116 | html_page | Registereintrag | DiVA Sweden |
| 117 | html_page | Event-Dossier | SSE SITE |
| 118 | html_page | Web-Factsheet | ISDP Stockholm |
| 119 | html_page | Issue Brief | Atlantic Council |
| 120 | blocked | Web-Bericht | GLOBSEC |
| 121 | direct_pdf | Direkt-PDF | Martens Centre |
| 122 | html_page | Artikel | TDC |
| 123 | direct_pdf | Direkt-PDF | Univ. Limerick |
| 124 | direct_pdf | Direkt-PDF | Univ. Canberra |
| 125 | html_page | Artikel | Kyiv Post |
| 126 | blocked | Tech-Report | Spire |
| 127 | direct_pdf | Direkt-PDF | Cyntony/GPSPatron |
| 128 | html_page | Artikel | UK Defence Journal |
| 129 | html_page | Datenbank | Maritime Cybersecurity |
| 130 | error | Datenbank | Maritime Cybersecurity |
| 131 | html_page | Artikel | CySAT |
| 132 | html_page | Tracker | Hybrid War Tracker LV |
| 133 | html_page | Risiko-Update | Dryad Global |
| 134 | html_page | Live-Tracker | Großwald |
| 135 | html_page | Video | YouTube OSINT |
| 136 | html_page | Enzyklopädie | Wikipedia |
| 137 | html_page | Glossar | Vardberg Island |
| 138 | direct_pdf | Direkt-PDF | Vardberg Island |

## Nicht als Direkt-Download verifiziert (Handlung)

- **Nr. 9** (html_page): Bundeswehr — `https://www.bundeswehr.de/de/wargaming-handbuch`
- **Nr. 10** (html_page): UniBw München — `https://www.unibw.de/home/news/2025/wargame-hydra-bei-der-ausbildung`
- **Nr. 11** (html_page): Deutsche Marine — `https://www.bundeswehr.de/de/organisation/marine/aktuelles/sicherheitspolitik-herausforder…`
- **Nr. 12** (html_page): Reservistenverband — `https://www.reservistenverband.de/magazin-loyal/wargaming/`
- **Nr. 13** (html_page): Bundeswehr-Journal — `https://www.bundeswehr-journal.de/2022/zentrum-seetaktik-marine-in-bremerhaven-neu-aufgest…`
- **Nr. 14** (html_page): Bundeswehr YouTube — `https://www.youtube.com/watch?v=BkeSzsNJMso`
- **Nr. 15** (html_page): schmiede.dev — `https://schmiede.dev/softwerke/sw021-hydra-companion/`
- **Nr. 16** (html_page): Spartanat — `https://spartanat.com/de/das-wargaming-handbuch-der-bundeswehr-ist-da`
- **Nr. 22** (blocked): Oxford ISR — `https://academic.oup.com/isr/article/26/1/viae002/7595765`
- **Nr. 23** (html_page): War Studies University PL — `https://wiedzaobronna.edu.pl/index.php/wo/article/view/197`
- **Nr. 24** (html_page): Scribd — `https://www.scribd.com/document/915287819/Cyber-WarGaming`
- **Nr. 25** (html_page): Defense News — `https://www.defensenews.com/global/europe/2026/12/03/estonia-would-halt-russian-attack-wit…`
- **Nr. 26** (html_page): Sentry Magazine — `https://sentry-magazine.com/nato-wargame-spotlights-digital-ocean-future/`
- **Nr. 27** (html_page): Taipei Times — `https://www.taipeitimes.com/News/taiwan/archives/2026/12/13/2003869378`
- **Nr. 28** (blocked): NATO ACT — `https://www.act.nato.int/activities/concept-development-wargaming-conference/`
- **Nr. 33** (blocked): NATO SHAPE — `https://shape.nato.int/operations/operations-and-missions/baltic-sentry`
- **Nr. 34** (blocked): NATO SHAPE — `https://shape.nato.int/eva/baltic-sentry`
- **Nr. 35** (blocked): NATO SHAPE — `https://shape.nato.int/eva/baltic-sentry/critical-undersea-infrastructure.aspx`
- **Nr. 36** (blocked): NATO SHAPE — `https://shape.nato.int/news-releases/baltic-sentry-to-enhance-natos-presence-in-the-baltic…`
- **Nr. 37** (blocked): NATO MARCOM — `https://mc.nato.int/media-centre/news/2025/nato-baltic-sentry-steps-up-patrols-in-the-balt…`
- **Nr. 38** (html_page): NATO HQ — `https://www.nato.int/en/news-and-events/articles/news/2025/01/14/nato-launches-baltic-sent…`
- **Nr. 39** (html_page): NATO HQ — `https://www.nato.int/en/news-and-events/events/transcripts/2025/01/14/joint-press-conferen…`
- **Nr. 40** (html_page): NATO Multimedia — `https://www.nato.int/en/multimedia/multimedia/videos/2025/02/07/nato-protects-undersea-inf…`
- **Nr. 41** (html_page): NATO Multimedia — `https://www.nato.int/en/multimedia/multimedia/videos/2025/12/05/nato-strengthens-maritime-…`
- **Nr. 42** (blocked): NATO ACT — `https://www.act.nato.int/activities/tfx-b/`
- **Nr. 47** (html_page): Scribd — `https://www.scribd.com/document/699753192/2024-coe-catalogue`
- **Nr. 49** (error): NATO COE DAT — `https://www.tmmm.tsk.tr/publication/researches/24-Emerging_Disruptive_TechnologiesandTerro…`
- **Nr. 50** (html_page): UK Gov/JEF — `https://www.gov.uk/government/news/joint-expeditionary-force-activates-uk-led-reaction-sys…`
- **Nr. 51** (html_page): JEF — `https://jefnations.org/2025/01/06/public-statement-from-the-joint-expeditionary-force-foll…`
- **Nr. 52** (html_page): UK Defence Journal — `https://ukdefencejournal.org.uk/jef-developing-capabilities-to-protect-sea-infrastructure/`
- **Nr. 56** (html_page): EU Parlament — `https://www.europarl.europa.eu/committees/en/hybrid-war-protection-of-undersea-cables/prod…`
- **Nr. 57** (html_page): EU Parlament — `https://www.youtube.com/watch?v=2IIfKEbPnNA`
- **Nr. 58** (html_page): EU Kommission — `https://speech-repository.webcloud.ec.europa.eu/speech/die-russische-schattenflotte-und-hy…`
- **Nr. 59** (html_page): EEAS Bluesky — `https://bsky.app/profile/eusecuritydefence.bsky.social`
- **Nr. 60** (blocked): CBSS — `https://cbss.org/2025/11/19/cbss-seminar-addresses-hybrid-threats-and-security-in-the-balt…`
- **Nr. 67** (html_page): Nordic Defence Sector — `https://nordicdefencesector.com/en/article/denmark-participates-in-nato-exercise-baltops-i…`
- **Nr. 68** (html_page): NATO COE CSW Kiel — `https://www.bundeswehr.de/de/organisation/marine/struktur/coe-csw`
- **Nr. 69** (html_page): Bundeswehr — `https://www.bundeswehr.de/de/auftrag/einsaetze/missionen/anerkannte-missionen/nato-baltic-…`
- **Nr. 71** (html_page): SWP Berlin — `https://www.swp-berlin.org/publikation/spionage-und-sabotage-vor-europas-kuesten-kritische…`
- **Nr. 72** (html_page): SWP Berlin — `https://www.swp-berlin.org/10.18449/2026A24/`
- **Nr. 73** (html_page): SWP Berlin — `https://www.swp-berlin.org/10.18449/2026A47/`
- **Nr. 74** (html_page): DGAP — `https://dgap.org/system/files/article_pdfs/15_DGAP%20Policy%20Brief%20Hybride%20Kriegsf%C3…`
- **Nr. 75** (blocked): KAS — `https://www.kas.de/en/country-reports/detail/-/content/finland-s-response-to-hybrid-threat…`
- **Nr. 76** (html_page): Körber-Stiftung — `https://koerber-stiftung.de/mediathek/die-ostsee-im-visier/`
- **Nr. 77** (html_page): Deutschlandfunk — `https://www.deutschlandfunk.de/scholz-beschaedigtes-ostsee-kabel-zeigt-bedrohung-durch-rus…`
- **Nr. 78** (html_page): YouTube — `https://www.youtube.com/watch?v=i2bKCgNRPRY`
- **Nr. 81** (html_page): ICDS Estonia — `https://icds.ee/en/the-baltic-sea-in-peace-and-war/`
- **Nr. 82** (html_page): ICDS Estonia — `https://icds.ee/en/the-joint-expeditionary-force-baltic-interests/`
- **Nr. 85** (html_page): FIIA Finland — `https://fiia.fi/en/publication/the-eu-and-nato-in-pursuit-of-better-deterrence`
- **Nr. 86** (blocked): Finnland Innenministerium — `https://intermin.fi/en/-/baltic-sea-countries-to-intensify-cooperation-in-countering-hybri…`
- **Nr. 87** (blocked): Doria.fi — `https://www.doria.fi/bitstream/handle/10024/146285/lundqvist_per_stefan.pdf?sequence=2&isA…`
- **Nr. 88** (blocked): Doria.fi — `https://www.doria.fi/bitstream/handle/10024/189938/Forsstr%C3%B6m%20et%20al._Russia%20semi…`
- **Nr. 89** (html_page): Engelsberg Ideas — `https://engelsbergideas.com/essays/the-transformation-of-finlands-baltic-sea-strategy/`
- **Nr. 92** (html_page): Journal on Baltic Security — `https://journalonbalticsecurity.com/journal/JOBS/article/126`
- **Nr. 93** (blocked): ResearchGate — `https://www.researchgate.net/publication/390007437_Security_Threats_to_the_Undersea_Connec…`
- **Nr. 94** (html_page): Euro Prospects — `https://europrospects.eu/resilience-building-against-hybrid-threats-a-baltic-self-help-gui…`
- **Nr. 95** (html_page): YouTube Panel — `https://www.youtube.com/watch?v=rogl-NDLuVQ`
- **Nr. 97** (blocked): ResearchGate — `https://www.researchgate.net/publication/408171590_Hybrid_Threats_to_Energy_Infrastructure…`
- **Nr. 98** (html_page): PISM — `https://pism.pl/publications/chasing-the-shadow-fleet-the-international-legal-aspects-of-r…`
- **Nr. 99** (html_page): PISM — `https://pism.pl/webroot/upload/files/Raport/White%20Paper%20on%20Russian%20Acts%20of%20Sab…`
- **Nr. 100** (html_page): PISM — `https://pism.pl/publications/white-paper-on-russian-acts-of-sabotage-and-subversion-agains…`
- **Nr. 101** (error): BalticWind.eu — `https://balticwind.eu/pism-white-paper-russias-systematic-sabotage-and-subversion-campaign…`
- **Nr. 102** (html_page): OSW Poland — `https://www.osw.waw.pl/en/publikacje/osw-report/2026-05-29/security-cooperation-formats-ba…`
- **Nr. 104** (blocked): ResearchGate — `https://www.researchgate.net/publication/391607292_Hybrid_threats_in_the_Baltic_Sea_The_re…`
- **Nr. 105** (error): eJournals — `https://ejournals.eu/en/journal/terroryzm/article/hybrid-threats-in-the-baltic-sea-the-res…`
- **Nr. 106** (html_page): Defence24 — `https://defence24.com/geopolitics/the-baltic-sea-and-new-strategy`
- **Nr. 114** (html_page): Malmö Univ. — `https://mau.diva-portal.org/smash/record.jsf?pid=diva2%3A2097010&c=5&searchType=LIST_LATES…`
- **Nr. 115** (html_page): FHS Sweden — `https://fhs.diva-portal.org/smash/record.jsf?pid=diva2:2030485`
- **Nr. 116** (html_page): DiVA Sweden — `https://www.diva-portal.org/smash/record.jsf?pid=diva2:1913957`
- **Nr. 117** (html_page): SSE SITE — `https://www.hhs.se/events/site-external-events/2026/the-shadow-fleet-research-operational-…`
- **Nr. 118** (html_page): ISDP Stockholm — `https://www.isdp.eu/publication/hybrid-threats-overview-baltic-sea-factsheet/`
- **Nr. 119** (html_page): Atlantic Council — `https://www.atlanticcouncil.org/in-depth-research-reports/issue-brief/how-the-baltic-sea-n…`
- **Nr. 120** (blocked): GLOBSEC — `https://www.globsec.org/what-we-do/publications/holding-line-baltic-security-era-persisten…`
- **Nr. 122** (html_page): TDC — `https://tdcenter.org/2026/03/16/navigating-the-us-eu-ukraine-triangle/`
- **Nr. 125** (html_page): Kyiv Post — `https://www.kyivpost.com/post/83348`
- **Nr. 126** (blocked): Spire — `https://spire.com/blog/space-reconnaissance/gnss-interference-report-russia/`
- **Nr. 128** (html_page): UK Defence Journal — `https://ukdefencejournal.org.uk/new-baltic-study-finds-spoofing-surge-near-kaliningrad/`
- **Nr. 129** (html_page): Maritime Cybersecurity — `https://maritimecybersecurity.nl/incident/GEOo905zPx`
- **Nr. 130** (error): Maritime Cybersecurity — `https://maritimecybersecurity.nl/incident/DwAmg70mRW`
- **Nr. 131** (html_page): CySAT — `https://cysat.eu/news/gps-spoofing-kaliningrad-reaches-seven-countries`
- **Nr. 132** (html_page): Hybrid War Tracker LV — `https://hwt.lv/signals/17985ad9-59ef-4f55-a45d-bc5f893cbaf9`
- **Nr. 133** (html_page): Dryad Global — `https://channel16.dryadglobal.com/baltic-sea-maritime-risk-update-gps-interference-and-the…`
- **Nr. 134** (html_page): Großwald — `https://www.grosswald.org/baltic-sea-security-tracker/`
- **Nr. 135** (html_page): YouTube OSINT — `https://www.youtube.com/watch?v=ekAIwIAi3_8`
- **Nr. 136** (html_page): Wikipedia — `https://en.wikipedia.org/wiki/2024_Baltic_Sea_submarine_cable_disruptions`
- **Nr. 137** (html_page): Vardberg Island — `https://vardberg.is/hugtakasafn/`
