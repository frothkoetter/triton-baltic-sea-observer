# Vorschlag: Modernes Knowledge-Graph-UI (Semantica · KDM · JC3IEDM · Trino)

Stand: Dezember 2026 · Repo: **triton-baltic-sea-observer**

**Ziel:** Knowledge Graphen (TTYD-Evidenz, voller Seed-Graph, JC3IEDM-Slice) mit **modernem, explorativem UI** darstellen — **Farbsemantik nach Knotentyp**, **Detail-Inspector** bei Klick auf **Knoten und Kanten**, Fokus auf Nachbarschaft und nachvollziehbare Brücken zu **Trino-Tabellen**.

**Ist-Zustand (kurz):**

| Komponente | Verhalten |
|------------|-----------|
| `TtydKgGraphView.tsx` | SVG, **Spalten-Layout** (Ontologie → Semantik → Trino), Zoom/Pan |
| Knoten | Einheitliche Kreise (`dsc-graph-node`), Highlight nur orange |
| Kanten | Grau; **kein Klick**, Labels im Full-Layout oft aus |
| Detail | Nur `<title>`-Tooltip; Klick → Folgefrage im Chat, **kein Inspector** |
| Daten | `KgVizModel` aus `semantica-kg-graph.ts`, API `GET /api/agents/kg-graph` (~85 Knoten Seed) |

Das reicht für **kleine Evidenz-Subgraphen**, skaliert aber weder optisch noch UX-mäßig für **JC3IEDM (~2.9k Klassen)** oder dichte DISO-Brücken.

---

## 1. Produktvision

**„KG Explorer“** — ein einheitliches Modul für:

1. **TTYD** — Subgraph der aktuellen Frage (`graph_viz`) + Highlight-Pfad  
2. **Modal „Vollständiger KG“** — Seed + JC3IEDM/KDM-Knoten  
3. **Agent Console** — Ontologie-Recherche ohne Chat-Pipeline  

**Leitplanken:**

- Lesen/explorieren first; Schreiben (Semantica `add_entity`) bleibt im MCP/Cursor, nicht im Graph-UI v1  
- Gleiche **Farb- und Typ-Legende** überall (NATO-Dark-Theme, `tokens.css`)  
- **NATO UNCLASSIFIED // TRAINING** im Panel-Footer  

---

## 2. Layout (Wireframe)

```text
┌─────────────────────────────────────────────────────────────────────────┐
│  KG Explorer · 84 Knoten · 112 Kanten     [ Suche… ] [Filter▾] [Layout▾]│
├──────────────────────────────────────────┬──────────────────────────────┤
│                                          │  INSPECTOR                   │
│     Force / Hierarchie / Spalten         │  ─────────────────────       │
│     · farbige Knoten (Typ)               │  Knoten: MaritimePlatform   │
│     · Kanten mit Pfeil + Relation        │  Typ: KdmDefenseClass        │
│     · Hover: Glow + 1-Hop dimmen         │  IRI / JC3IEDM / Tabelle     │
│     · Klick Kante: Relation fokussieren   │  [SQL Evidence öffnen]      │
│                                          │  [Frage an TTYD stellen]     │
│  [Minimap]              [Legende]       │  Kanten: mapsToPhysicalTable │
└──────────────────────────────────────────┴──────────────────────────────┘
```

**Responsive:** Inspector als **rechte Spalte** (≥1024px) oder **Bottom-Sheet** (Tablet/Mobile).

```mermaid
flowchart LR
  subgraph canvas [Graph Canvas]
    N1[Ontologie]
    N2[Semantik]
    N3[Trino]
    N1 -->|mapsTo| N2
    N2 -->|evidence| N3
  end
  subgraph inspector [Detail Inspector]
    D[Metadaten + Aktionen]
  end
  canvas -->|click node/edge| inspector
```

---

## 3. Farb- & Formensystem (Vorschlag)

An **bestehende Triton-Palette** anlehnen (`--accent`, APP-6-Farben dezent für Militär-Knoten).

| `KgGraphNodeKind` | Farbe (Knotenfüllung) | Rand | Icon/Badge |
|-------------------|----------------------|------|------------|
| `OntologyClass` / `ExternalOntology` | Indigo `#5c6bc0` | hell | `O` |
| `SemanticEntity` / `IncidentConcept` | Cyan `#26c6da` | hell | `S` |
| `DatabaseTable` / `TrinoTable` | Amber `#ffb020` | dunkel | `T` |
| `JC3IEDMClass` | Violet `#7e57c2` | hell | `J` |
| `KdmDefenseClass` | Blau `#42a5f5` | hell | `K` |
| `RulebookRef` | Grau `#78909c` | gestrichelt | `R` |
| **Highlight (TTYD-Pfad)** | Ring + Puls | `#ffb020` | — |
| **Selektion Inspector** | Ring | `#4da3ff` | — |

**Kanten:**

| Relation (Beispiel) | Stil | Farbe |
|---------------------|------|-------|
| `mapsTo` / `mapsToPhysicalTable` | durchgezogen, Pfeil | Amber |
| `subClassOf` / DISO-Hierarchie | dünn, ohne Pfeil | Violett 40 % |
| `evidence` / `hasLatestTrack` | gestrichelt | Cyan |
| `rule` / Business Rule | punktiert | Grau |
| **Aktiv (geklickt)** | `stroke-width: 3` | Weiß/Akzent |

Legende **immer sichtbar** (einklappbar), nicht nur Spaltenüberschriften wie heute.

---

## 4. Interaktionen

| Aktion | Verhalten |
|--------|-----------|
| **Hover Knoten** | Label groß, Nachbarn hell, Rest 25 % Opacity |
| **Klick Knoten** | Inspector öffnen; optional **ego-net** (1–2 Hops) im Canvas fixieren |
| **Klick Kante** | Inspector zeigt `relation`, `source`, `target`, Provenance (`mapping_plan`, YAML-Zeile) |
| **Doppelklick** | „In vollem Graph zentrieren“ / Zoom fit |
| **Suche** | Fuzzy auf `label`, `id`, `table_name`; Treffer pulsen, Camera pan |
| **Filter-Chips** | Typen ein/aus; „nur Highlight-Pfad“; „nur mit Trino-Mapping“ |
| **Layout-Umschalter** | `force` (explorativ) · `layered` (heutige Spalten) · `tree` (DISO/JC3IEDM) |
| **TTYD-Brücke** | Inspector-Button: vorgefertigte Prompts („Erkläre Kante X→Y“, „SQL für Tabelle Z“) |

**Nicht im v1:** freies Knoten-Editing, Kanten zeichnen, Bulk-Export RDF.

---

## 5. Detail-Inspector (Inhalt)

### 5.1 Knoten

| Feld | Quelle |
|------|--------|
| Titel, Typ-Badge | `KgVizEntity` |
| IRI / Semantica-ID | `metadata.iri` |
| JC3IEDM-Klasse | `metadata.jc3iedm_id` + Link zu JC3IEDM-Browser |
| KDM-Klasse | `metadata.kdm_class` |
| Trino | `defense.<table>`, Spalten aus `ontology_bindings` / physical-map |
| Rolle / Notiz | `metadata.role` |
| **Aktionen** | `kg-sql/:id/run` wenn Query existiert; „Im JC3IEDM suchen“; TTYD-Folgefrage |

### 5.2 Kante

| Feld | Quelle |
|------|--------|
| Relation-Label | `relationship.label` |
| Source / Target | aufgelöste Labels + Typen |
| Mapping-Herkunft | `baltic_trino_mapping.json`, `defense_r2rml_db_mapping.yaml` (Zeilen-Snippet) |
| **Aktion** | „Warum dieser Join?“ → Business-Rules-Auszug |

### 5.3 Leerzustand

„Wählen Sie einen Knoten oder eine Kante“ + Kurzhilfe Tastatur (Tab, Esc).

---

## 6. Technologie-Empfehlung

| Option | Pro | Contra | Empfehlung |
|--------|-----|--------|------------|
| **SVG erweitern** (`TtydKgGraphView`) | Kein neues Bundle, volle Style-Kontrolle | Force-Layout, Hit-Testing Kanten, >200 Knoten mühsam | Nur für **Evidence ≤30 Knoten** beibehalten als „kompakt“ |
| **`react-force-graph` (2D)** | Schnell, schöne Physik, Hover/Click | Große Graphen brauchen Clustering | **P1 Default** für Explorer |
| **Sigma.js / graphology** | Sehr performant 1k–10k | Mehr Setup | **P2** für JC3IEDM-Vollansicht |
| **Cytoscape.js** | Layout-Algorithmen (ELK, dagre) | Schwerer, älteres Look&Feel | Alternative für **hierarchische** DISO-Bäume |
| **WebGL (3D)** | Wow-Effekt | Overkill, Accessibility | Nein |

**Vorschlag Stack:**

- Neue Komponente **`KgExplorerView.tsx`** (Canvas) + **`KgInspectorPanel.tsx`** (Detail)  
- State: **`useKgSelection()`** — `{ kind: 'node'|'edge'|null, id, payload }`  
- Layout-Worker optional (Web Worker + `d3-force`) damit UI nicht blockiert  

**Bundle:** lazy-load Explorer nur bei Modal „Vollständiger KG“ (`React.lazy`).

---

## 7. API & Datenmodell (Erweiterungen)

Bestehendes `KgVizModel` beibehalten; optional anreichern:

```typescript
type KgVizEdge = {
  id: string;
  source: string;
  target: string;
  label: string;
  metadata?: {
    mapping_source?: string;  // file#key
    confidence?: number;
  };
};

// Neu (optional):
GET /api/agents/kg-graph/subgraph?center=<nodeId>&depth=2
GET /api/agents/kg-graph/node/<id>     // Inspector ohne Client-Graph
GET /api/agents/kg-graph/edge/<edgeId>
```

Server: `buildSemanticaKgGraph()` + `agent-jc3iedm.js` liefern bereits reiche Metadaten — **einheitlich in `metadata` serialisieren**, damit der Inspector nicht drei verschiedene APIs braucht.

**Große Graphen:** API liefert **geclusterte** Antwort:

- `mode=seed` (~85 Knoten, heute)  
- `mode=jc3iedm&q=maritime` (max 200 Treffer + `has_more`)  
- Client lädt **on demand** Nachbarschaft via `subgraph`.

---

## 8. Einbindung in die App

| Ort | Änderung |
|-----|----------|
| `TtydKnowledgeGraphPanel` | Toggle **Kompakt (SVG)** / **Explorer**; Inspector rechts |
| `TtydFullKgModal` | Vollflächig `KgExplorerView` + Suche + JC3IEDM-Filter |
| `DataSemanticChat` | Klick auf Kante öffnet Inspector statt nur Tooltip |
| `AgentConsole` | Tab oder Drawer „KG Explorer“ |
| `tokens.css` | Neue Tokens `--kg-node-*`, `--kg-edge-*` (ersetzt monochrome `.dsc-graph-node`) |

**Abwärtskompatibel:** `TtydKgGraphView` als `layout="layered"` Mode im Explorer.

---

## 9. UX-Details („schick & modern“)

- **Glassmorphism** nur im Inspector-Header (bereits Panel-Stil in Triton)  
- **Micro-Animationen:** 150 ms Opacity/Stroke bei Hover ( `prefers-reduced-motion` respektieren)  
- **Kantenlabels:** nur bei Zoom > 1.2 oder selektierter Kante (Lesbarkeit)  
- **Minimap** unten links (8 % Skala) bei Force-Layout  
- **Keyboard:** `f` fit, `+`/`-` zoom, `Esc` Deselect, `/` Suche fokussieren  
- **Screenreader:** `aria-live` im Inspector bei Selektion  

Referenz-Ästhetik (ohne Copy): Neo4j Browser, Kibana Graph, Obsidian Graph View — aber **militärisch nüchtern**, nicht „Sci-Fi neon“.

---

## 10. Phasenplan

| Phase | Lieferung | Aufwand |
|-------|-----------|---------|
| **P0** | Dieses Dokument + Figma-ähnliche ASCII/Mock in PR; Farb-Tokens in `tokens.css` (nur CSS) | Klein |
| **P1** | `KgInspectorPanel` + Kanten-Hit-Areas im bestehenden SVG; Knoten-Typ-Farben | Mittel |
| **P2** | `KgExplorerView` mit `react-force-graph`; Modal Full KG | Mittel |
| **P3** | Subgraph-API + JC3IEDM-Suche im Explorer | Mittel |
| **P4** | Sigma für >500 Knoten; Clustering; Export PNG/SVG | Größer |
| **P5** | Verknüpfung Inspector → `kg-sql/run` + Trino-Preview-Zeilen | Mittel |

---

## 11. Erfolgskriterien

- Klick auf **Kante** `mapsToPhysicalTable` zeigt **Quell-Tabelle, Ziel-Klasse und Mapping-Datei** in &lt;1 s.  
- TTYD-Highlight-Pfad ist in **3 Farben** (Ontologie / Semantik / Trino) sofort erkennbar.  
- Voller Seed-Graph nutzbar ohne Browser-Freezes (lazy layout, &lt;100 ms erste Paint für 85 Knoten).  
- JC3IEDM-Suche „Maritime“ liefert filterbaren Teilgraph, nicht 2930 Knoten auf einmal.  

---

## 12. Umsetzung (PR #320)

| Phase | Status | Implementierung |
|-------|--------|-----------------|
| P0 | ✅ | Doku + CSS-Tokens `--kg-node-*` |
| P1 | ✅ | `KgInspectorPanel`, klickbare Kanten, Typ-Farben |
| P2 | ✅ | `KgExplorerView` Layout **Force** via `refineForcePositions()` (kein Extra-Bundle) |
| P3 | ✅ | `GET /api/agents/kg-graph?q&center&depth`, Modal-Suche |
| P4 | ✅ | Subgraph-Limit 220, Truncation-Hinweis (statt Sigma) |
| P5 | ✅ | Inspector → `POST /api/agents/kg-sql/:id/run` |

Kernpfade: `triton-ui/src/components/kg/`, `triton-ui/server/agent-kg.js`, Tests `agent-kg-subgraph.test.mjs`.

Verwandt: [`AGENT_SEMANTICA_KG.md`](./AGENT_SEMANTICA_KG.md), `triton-ui/src/components/TtydKgGraphView.tsx`, `triton-ui/src/lib/semantica-kg-graph.ts`, PR #312 (JC3IEDM im KG).