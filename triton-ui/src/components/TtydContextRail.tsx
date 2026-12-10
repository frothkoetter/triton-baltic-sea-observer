import type { ReactNode } from "react";

export type TtydRailTab = "kg" | "hits" | "jc3" | "examples";

const TAB_LABELS: Record<TtydRailTab, string> = {
  kg: "KG",
  hits: "Treffer",
  jc3: "JC3IEDM",
  examples: "Beispiele",
};

type Props = {
  tab: TtydRailTab;
  onTabChange: (tab: TtydRailTab) => void;
  hitsCount?: number;
  exampleCount?: number;
  kgActive?: boolean;
  children: ReactNode;
};

export function TtydContextRail({
  tab,
  onTabChange,
  hitsCount = 0,
  exampleCount = 0,
  kgActive = false,
  children,
}: Props) {
  return (
    <aside className="dsc-rail panel" aria-label="TTYD Kontext">
      <div className="dsc-rail-tabs" role="tablist">
        {(Object.keys(TAB_LABELS) as TtydRailTab[]).map((id) => {
          const badge =
            id === "hits" && hitsCount > 0
              ? hitsCount
              : id === "examples" && exampleCount > 0
                ? exampleCount
                : id === "kg" && kgActive
                  ? "•"
                  : null;
          return (
            <button
              key={id}
              type="button"
              role="tab"
              aria-selected={tab === id}
              className={`dsc-rail-tab ${tab === id ? "dsc-rail-tab--active" : ""}`}
              onClick={() => onTabChange(id)}
            >
              {TAB_LABELS[id]}
              {badge != null ? <span className="dsc-rail-tab-badge">{badge}</span> : null}
            </button>
          );
        })}
      </div>
      <div className="dsc-rail-body" role="tabpanel">
        {children}
      </div>
    </aside>
  );
}