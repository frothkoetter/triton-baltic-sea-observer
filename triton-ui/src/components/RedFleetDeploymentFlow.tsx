import { useMemo } from "react";
import type { DeploymentFlowNode, DeploymentFlowView, SankeyLink } from "../lib/red-fleet-showcase";

type Props = {
  flow: DeploymentFlowView;
};

export function RedFleetDeploymentFlow({ flow }: Props) {
  const totals = useMemo(
    () => ({
      bases: new Map(flow.homeBases.map((n) => [n.id, n.count])),
      categories: new Map(flow.categories.map((n) => [n.id, n.count])),
      missions: new Map(flow.missions.map((n) => [n.id, n.count])),
    }),
    [flow]
  );

  const colorMaps = useMemo(
    () => ({
      bases: new Map(flow.homeBases.map((n) => [n.id, n.color])),
      categories: new Map(flow.categories.map((n) => [n.id, n.color])),
      missions: new Map(flow.missions.map((n) => [n.id, n.color])),
    }),
    [flow]
  );

  return (
    <div className="red-fleet-deploy" aria-label="Red Fleet deployment flow Sankey">
      <header className="red-fleet-deploy-head">
        <h3 className="red-fleet-deploy-title">
          Red Fleet deployment flow — base registry to operational mission state
        </h3>
        <p className="red-fleet-deploy-sub mono">
          {flow.summary.totalUnits} units · Baltic Fleet · registry-driven mission assignment
        </p>
      </header>

      <div className="red-fleet-deploy-body">
        <div className="red-fleet-deploy-stages">
          <RedFleetSankeySvg
            links01={flow.links01}
            links12={flow.links12}
            baseTotals={totals.bases}
            categoryTotals={totals.categories}
            missionTotals={totals.missions}
            baseColors={colorMaps.bases}
            categoryColors={colorMaps.categories}
            missionColors={colorMaps.missions}
          />
          <StageColumn
            stageTitle="Home base registry"
            nodes={flow.homeBases}
            total={flow.summary.totalUnits}
          />
          <StageColumn
            stageTitle="Vessel category & projects"
            nodes={flow.categories}
            total={flow.summary.totalUnits}
          />
          <StageColumn
            stageTitle="Default mission state"
            nodes={flow.missions}
            total={flow.summary.totalUnits}
          />
        </div>
        <DeploymentSummaryAside summary={flow.summary} />
      </div>
    </div>
  );
}

function StageColumn({
  stageTitle,
  nodes,
  total,
}: {
  stageTitle: string;
  nodes: DeploymentFlowNode[];
  total: number;
}) {
  return (
    <div className="red-fleet-deploy-stage">
      <h4 className="red-fleet-deploy-stage-title">{stageTitle}</h4>
      <p className="red-fleet-deploy-stage-meta mono">
        total n={total} ({total ? "100%" : "—"})
      </p>
      <ul className="red-fleet-deploy-node-list">
        {nodes.map((n) => (
          <li key={n.id} className="red-fleet-deploy-node" style={{ borderColor: n.color }}>
            <div className="red-fleet-deploy-node-head" style={{ color: n.color }}>
              <span className="red-fleet-deploy-node-label">{n.label}</span>
              <span className="mono">
                n={n.count} ({n.pct}%)
              </span>
            </div>
            <p className="red-fleet-deploy-node-ships" title={n.unitNames.join(", ")}>
              {formatShipList(n.unitNames)}
            </p>
          </li>
        ))}
      </ul>
    </div>
  );
}

function formatShipList(names: string[]): string {
  if (!names.length) return "—";
  const max = 14;
  if (names.length <= max) return names.join(", ");
  return `${names.slice(0, max).join(", ")}, …`;
}

type StackNode = { id: string; y0: number; y1: number; color: string };

function stackNodes(totals: Map<string, number>, height: number, colors: Map<string, string>): StackNode[] {
  const entries = [...totals.entries()].sort((a, b) => b[1] - a[1]);
  const sum = entries.reduce((s, [, v]) => s + v, 0) || 1;
  let y = 6;
  return entries.map(([id, value]) => {
    const h = (value / sum) * (height - 12);
    const node = { id, y0: y, y1: y + h, color: colors.get(id) ?? "#4FC3F7" };
    y += h;
    return node;
  });
}

function messagesTotal(totals: Map<string, number>): number {
  let s = 0;
  for (const v of totals.values()) s += v;
  return s || 1;
}

function RedFleetSankeySvg({
  links01,
  links12,
  baseTotals,
  categoryTotals,
  missionTotals,
  baseColors,
  categoryColors,
  missionColors,
}: {
  links01: SankeyLink[];
  links12: SankeyLink[];
  baseTotals: Map<string, number>;
  categoryTotals: Map<string, number>;
  missionTotals: Map<string, number>;
  baseColors: Map<string, string>;
  categoryColors: Map<string, string>;
  missionColors: Map<string, string>;
}) {
  const height = 340;
  const width = 200;
  const colW = 14;
  const x0 = 12;
  const x1 = 88;
  const x2 = 164;

  const baseNodes = stackNodes(baseTotals, height, baseColors);
  const categoryNodes = stackNodes(categoryTotals, height, categoryColors);
  const missionNodes = stackNodes(missionTotals, height, missionColors);

  const nodeY = (nodes: StackNode[], id: string, frac: number) => {
    const n = nodes.find((x) => x.id === id);
    if (!n) return height / 2;
    return n.y0 + (n.y1 - n.y0) * frac;
  };

  const linkPath = (xA: number, yA: number, xB: number, yB: number, thick: number) => {
    const mx = (xA + xB) / 2;
    return `M ${xA} ${yA} C ${mx} ${yA}, ${mx} ${yB}, ${xB} ${yB}
      L ${xB} ${yB + thick} C ${mx} ${yB + thick}, ${mx} ${yA + thick}, ${xA} ${yA + thick} Z`;
  };

  const linkOffsets = new Map<string, number>();
  const offsetKey = (layer: string, side: string, id: string) => `${layer}:${side}:${id}`;
  const nextOffset = (key: string, value: number, total: number) => {
    const used = linkOffsets.get(key) ?? 0;
    const frac = used / total;
    linkOffsets.set(key, used + value);
    return frac;
  };

  const link01Keys = new Set(links01.map((l) => `${l.source}\0${l.target}`));
  const annotations = [...links01, ...links12].sort((a, b) => b.value - a.value).slice(0, 5);

  const annotationPos = (l: SankeyLink): { x: number; y: number; color: string } | null => {
    if (link01Keys.has(`${l.source}\0${l.target}`)) {
      const yA = nodeY(baseNodes, l.source, 0.5);
      const yB = nodeY(categoryNodes, l.target, 0.5);
      return {
        x: (x0 + colW + x1) / 2,
        y: (yA + yB) / 2,
        color: baseColors.get(l.source) ?? "#4FC3F7",
      };
    }
    const yA = nodeY(categoryNodes, l.source, 0.5);
    const yB = nodeY(missionNodes, l.target, 0.5);
    return {
      x: (x1 + colW + x2) / 2,
      y: (yA + yB) / 2,
      color: categoryColors.get(l.source) ?? "#FF9800",
    };
  };

  return (
    <div className="red-fleet-deploy-sankey-wrap">
      <svg
        className="red-fleet-deploy-sankey"
        viewBox={`0 0 ${width} ${height}`}
        preserveAspectRatio="xMidYMid meet"
        role="img"
        aria-label="Deployment Sankey links"
      >
        <defs>
          <filter id="red-fleet-sankey-glow" x="-20%" y="-20%" width="140%" height="140%">
            <feGaussianBlur stdDeviation="2" result="blur" />
            <feMerge>
              <feMergeNode in="blur" />
              <feMergeNode in="SourceGraphic" />
            </feMerge>
          </filter>
        </defs>
        {links01.map((l) => {
          const totalS = baseTotals.get(l.source) ?? 1;
          const totalT = categoryTotals.get(l.target) ?? 1;
          const fracS = nextOffset(offsetKey("01", "s", l.source), l.value, totalS);
          const fracT = nextOffset(offsetKey("01", "t", l.target), l.value, totalT);
          const yA = nodeY(baseNodes, l.source, fracS + l.value / totalS / 2);
          const yB = nodeY(categoryNodes, l.target, fracT + l.value / totalT / 2);
          const thick = (l.value / messagesTotal(baseTotals)) * (height - 12);
          const color = baseColors.get(l.source) ?? "#4FC3F7";
          return (
            <path
              key={`01-${l.source}-${l.target}-${fracS}`}
              d={linkPath(x0 + colW, yA, x1, yB, Math.max(thick * 0.9, 1.5))}
              fill={color}
              fillOpacity={0.55}
              filter="url(#red-fleet-sankey-glow)"
            />
          );
        })}
        {links12.map((l) => {
          const totalS = categoryTotals.get(l.source) ?? 1;
          const totalT = missionTotals.get(l.target) ?? 1;
          const fracS = nextOffset(offsetKey("12", "s", l.source), l.value, totalS);
          const fracT = nextOffset(offsetKey("12", "t", l.target), l.value, totalT);
          const yA = nodeY(categoryNodes, l.source, fracS + l.value / totalS / 2);
          const yB = nodeY(missionNodes, l.target, fracT + l.value / totalT / 2);
          const thick = (l.value / messagesTotal(categoryTotals)) * (height - 12);
          const color = categoryColors.get(l.source) ?? "#FF9800";
          return (
            <path
              key={`12-${l.source}-${l.target}-${fracS}`}
              d={linkPath(x1 + colW, yA, x2, yB, Math.max(thick * 0.9, 1.5))}
              fill={color}
              fillOpacity={0.5}
              filter="url(#red-fleet-sankey-glow)"
            />
          );
        })}
        {[
          { nodes: baseNodes, x: x0 },
          { nodes: categoryNodes, x: x1 },
          { nodes: missionNodes, x: x2 },
        ].map((col, ci) => (
          <g key={ci}>
            {col.nodes.map((n) => (
              <rect
                key={n.id}
                x={col.x}
                y={n.y0}
                width={colW}
                height={Math.max(n.y1 - n.y0, 2)}
                fill={n.color}
                rx={2}
                opacity={0.95}
              />
            ))}
          </g>
        ))}
        {annotations.map((l) => {
          const pos = annotationPos(l);
          if (!pos) return null;
          return (
            <g key={`ann-${l.source}-${l.target}`}>
              <rect
                x={pos.x - 18}
                y={pos.y - 8}
                width={36}
                height={14}
                rx={3}
                fill="#0b0f14"
                fillOpacity={0.85}
              />
              <text
                x={pos.x}
                y={pos.y + 3}
                textAnchor="middle"
                fill={pos.color}
                fontSize={7}
                fontFamily="IBM Plex Mono, monospace"
              >
                {l.value}
              </text>
            </g>
          );
        })}
      </svg>
    </div>
  );
}

function DeploymentSummaryAside({
  summary,
}: {
  summary: DeploymentFlowView["summary"];
}) {
  const boxes = [
    { label: "Total units", value: String(summary.totalUnits), tone: "neutral" as const },
    {
      label: "Underway in transit",
      value: `${summary.underwayCount} (${summary.underwayPct}%)`,
      tone: "cyan" as const,
    },
    {
      label: "Mission eligible",
      value: `${summary.missionEligible} (${summary.missionEligiblePct}%)`,
      tone: "cyan" as const,
    },
    {
      label: "Home standby",
      value: `${summary.missionStandby} (${summary.missionStandbyPct}%)`,
      tone: "amber" as const,
    },
    {
      label: `Long-distance transit (>${summary.longDistance.thresholdKm} km)`,
      value:
        summary.longDistance.count > 0
          ? `${summary.longDistance.count} — ${summary.longDistance.names.join(", ")}`
          : "0",
      tone: "alert" as const,
    },
  ];

  return (
    <aside className="red-fleet-deploy-summary">
      {boxes.map((b) => (
        <div key={b.label} className={`red-fleet-deploy-summary-box red-fleet-deploy-summary-box--${b.tone}`}>
          <span className="red-fleet-deploy-summary-label">{b.label}</span>
          <span className="red-fleet-deploy-summary-value mono">{b.value}</span>
        </div>
      ))}
    </aside>
  );
}