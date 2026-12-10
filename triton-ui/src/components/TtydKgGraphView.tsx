import type { KgVizEntity, KgVizModel } from "../lib/semantica-kg-graph";
import { KgExplorerView } from "./kg/KgExplorerView";

type Props = {
  graph: KgVizModel;
  layout?: "evidence" | "full";
  onSelectNode?: (entity: KgVizEntity) => void;
  onAskTtyd?: (text: string) => void;
};

/** Back-compat wrapper around {@link KgExplorerView}. */
export function TtydKgGraphView({ graph, layout = "evidence", onSelectNode, onAskTtyd }: Props) {
  return (
    <KgExplorerView
      graph={graph}
      layoutPreset={layout}
      onSelectNodeLegacy={onSelectNode}
      onAskTtyd={onAskTtyd}
      showInspector={Boolean(onAskTtyd)}
      stackInspector={Boolean(onAskTtyd) && layout === "evidence"}
      compact={!onAskTtyd}
    />
  );
}