import { normalizeTtydGraphViz, type KgVizEntity } from "../lib/semantica-kg-graph";
import { TtydKgGraphView } from "./TtydKgGraphView";

type GraphVizPayload = Parameters<typeof normalizeTtydGraphViz>[0];

type Props = {
  graph?: GraphVizPayload | null;
  onSelectNode?: (entity: KgVizEntity) => void;
  onAskTtyd?: (text: string) => void;
  onOpenFullGraph?: () => void;
};

export function TtydKnowledgeGraphPanel({ graph, onSelectNode, onAskTtyd, onOpenFullGraph }: Props) {
  const normalized = normalizeTtydGraphViz(graph);

  if (!normalized) {
    return (
      <section className="dsc-graph panel">
        <div className="dsc-graph-head">
          <div>
            <h2 className="panel-title" style={{ marginBottom: 4 }}>
              KG-Evidenz
            </h2>
            <p className="text-muted" style={{ margin: 0, fontSize: 11 }}>
              Noch kein Subgraph für diese Antwort — stellen Sie eine Frage oder öffnen Sie den vollen KG.
            </p>
          </div>
        </div>
        {onOpenFullGraph ? (
          <button type="button" className="chip chip-sm" onClick={onOpenFullGraph}>
            Vollständigen KG anzeigen
          </button>
        ) : null}
      </section>
    );
  }

  return (
    <section className="dsc-graph panel">
      <div className="dsc-graph-head">
        <div>
          <h2 className="panel-title" style={{ marginBottom: 4 }}>
            KG-Evidenz
          </h2>
          <p className="text-muted" style={{ margin: 0, fontSize: 11 }}>
            Semantica-Subgraph für Mapper-Klassen und Evidence-Tabellen
          </p>
        </div>
        <div className="text-muted" style={{ fontSize: 11 }}>
          {normalized.entities.length} Knoten · {normalized.relationships.length} Kanten
        </div>
      </div>
      {onOpenFullGraph ? (
        <button type="button" className="linkish dsc-kg-open-full" onClick={onOpenFullGraph}>
          Vollständigen KG ({">"} Seed)
        </button>
      ) : null}
      <TtydKgGraphView
        graph={normalized}
        layout="evidence"
        onSelectNode={onSelectNode}
        onAskTtyd={onAskTtyd}
      />
    </section>
  );
}