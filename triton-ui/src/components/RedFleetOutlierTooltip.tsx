import { createContext, type ReactNode, useCallback, useContext, useRef, useState } from "react";

export type OutlierTipState = {
  x: number;
  y: number;
  lines: string[];
};

type TipCtx = {
  showTip: (e: React.MouseEvent, lines: string[]) => void;
  hideTip: () => void;
};

const OutlierTipContext = createContext<TipCtx | null>(null);

export function useOutlierTip(): TipCtx {
  const ctx = useContext(OutlierTipContext);
  if (!ctx) throw new Error("useOutlierTip outside RedFleetOutlierPlot");
  return ctx;
}

export function RedFleetOutlierPlot({
  children,
  className = "",
}: {
  children: ReactNode;
  className?: string;
}) {
  const ref = useRef<HTMLDivElement>(null);
  const [tip, setTip] = useState<OutlierTipState | null>(null);

  const showTip = useCallback((e: React.MouseEvent, lines: string[]) => {
    const el = ref.current;
    if (!el || !lines.length) return;
    const box = el.getBoundingClientRect();
    const pad = 12;
    let x = e.clientX - box.left + pad;
    let y = e.clientY - box.top + pad;
    const maxW = 240;
    const estH = lines.length * 15 + 12;
    if (x + maxW > box.width) x = e.clientX - box.left - maxW - pad;
    if (y + estH > box.height) y = e.clientY - box.top - estH - pad;
    setTip({ x: Math.max(4, x), y: Math.max(4, y), lines });
  }, []);

  const hideTip = useCallback(() => setTip(null), []);
  const api = { showTip, hideTip };

  return (
    <OutlierTipContext.Provider value={api}>
      <div
        ref={ref}
        className={`red-fleet-outlier-plot red-fleet-outlier-plot--hover ${className}`.trim()}
        onMouseLeave={hideTip}
      >
        {children}
        {tip ? (
          <div className="red-fleet-outlier-tooltip" style={{ left: tip.x, top: tip.y }} role="tooltip">
            {tip.lines.map((line, i) => (
              <div key={`${line}-${i}`} className="red-fleet-outlier-tooltip-line">
                {line}
              </div>
            ))}
          </div>
        ) : null}
      </div>
    </OutlierTipContext.Provider>
  );
}