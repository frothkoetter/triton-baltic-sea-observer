# TTYD UI — Layout & Kontext-Navigation

Stand: Dezember 2026

## Problem (Ist vor Redesign)

| Symptom | Ursache |
|---------|---------|
| Eingabezeile weit unter der Antwort | Compose-Footer **außerhalb** des Chat-Grids; rechte Spalte (KG + JC3IEDM + Golden Examples) **höher** als Thread → Seiten-Scroll |
| Leerer Raum links | `max-width: 1100px` + Zentrierung im breiten `main-pane` |
| Rechte Spalte überladen | Vier Blöcke **gestapelt** ohne Priorisierung |
| Antwort + Eingabe nicht auf einem Bildschirm | Thread `max-height: 55vh`, Sidebar unbegrenzt |

## Umgesetztes Zielbild (PR: tabbed rail + pinned compose)

```
┌─────────────────────────────────────────────────────────────┬──────────────────┐
│ Header (KG-Metadaten, Crew-Apps)                            │                  │
├────────────────────────────────────────── scroll ──────────┤  KG │Treffer│JC3… │
│ Thread: Pipeline-Schritte + Trino-Tabelle                   ├──────────────────┤
│                                                             │  ein Tab-Inhalt  │
│                                                             │  (eigener Scroll)│
├─────────────────────────────────────────────────────────────┤                  │
│ [ Prompt …                    ] 🎤  SEND  ← pinned          │                  │
└─────────────────────────────────────────────────────────────┴──────────────────┘
```

- **Volle Breite** des Hauptbereichs (`max-width` entfernt).
- **Feste Viewport-Höhe** für TTYD; nur Thread und Rail scrollen intern.
- **Kontext-Rail** mit Tabs: `KG` · `Treffer` · `JC3IEDM` · `Beispiele`.
- **SEND**-Leiste unter dem Thread, nicht am Seitenende.
- Auto-Tab **Treffer**, wenn `graph_search` Treffer liefert.

Code: `TtydContextRail.tsx`, `DataSemanticChat.tsx`, `tokens.css` (`.dsc-workspace`, `.dsc-rail-*`).

## Alternative Konzepte (nicht umgesetzt)

### A — Linker „Starter“-Bereich

Golden Examples als **linke schmale Spalte** (240px), Chat in der Mitte, KG nur als **Drawer** von rechts. Gut wenn Beispiele der Haupteinstieg sind; schlechter auf schmalen Displays.

### B — Oberes Segment-Control

Tabs **über** dem gesamten Workspace (Chat | Evidenz | Ontologie). Ein Panel sichtbar — maximale Chat-Höhe, aber kein paralleles KG während Antwort-Lesen.

### C — Floating Action / Command Palette

`Ctrl+K` für Golden Questions + JC3IEDM-Suche; rechte Spalte entfällt. Minimal, aber weniger discoverable für Demos.

### D — Unteres Dock (mobile-first)

Compose + Chips (Beispiele) als **Bottom-Sheet**; KG/JC3IEDM in Modals. Sinnvoll für Tablet; mehr Klicks am Desktop.

**Empfehlung:** Tabbed Rail (umgesetzt) als beste Balance Demo-Transparenz / Bildschirmnutzung; **B** erwägen, wenn KG-Explorer modal ohnehin über „KG anzeigen“ läuft.

## Metriken für Review

- Ohne Seiten-Scroll: Eingabe sichtbar bei 1080p mit 12 Zeilen Trino-Ergebnis.
- Rail-Wechsel ohne Layout-Sprung der Compose-Zeile.
- Filter-Rail (Lagebild) minimiert: Chat nutzt restliche `main-pane`-Breite.