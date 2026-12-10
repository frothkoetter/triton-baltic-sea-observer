import type { KgVizEntity } from "./semantica-kg-graph";

export function bucketIndex(type: string, order: string[]) {
  const idx = order.indexOf(type);
  return idx >= 0 ? idx : order.length;
}

export function computeLayeredLayout(
  entities: KgVizEntity[],
  typeOrder: string[],
  options: { width: number; height: number; full?: boolean }
) {
  const columns = typeOrder.map((type) => entities.filter((entity) => entity.type === type));
  const overflow = entities.filter((entity) => !typeOrder.includes(entity.type));
  if (overflow.length) columns.push(overflow);

  const maxColumnLen = Math.max(...columns.map((c) => c.length), 1);
  const width = options.width;
  const height = Math.max(300, Math.min(options.full ? 720 : 640, 48 + maxColumnLen * 34));
  const xStep = columns.length > 1 ? (width - 80) / (columns.length - 1) : width;
  const positions = new Map<string, { x: number; y: number }>();

  columns.forEach((column, columnIndex) => {
    const x = 40 + columnIndex * xStep;
    const innerH = height - 56;
    const yStep = column.length > 1 ? innerH / (column.length - 1) : 0;
    column.forEach((entity, rowIndex) => {
      const y = column.length > 1 ? 40 + rowIndex * yStep : height / 2;
      positions.set(entity.id, { x, y });
    });
  });

  return { positions, columns, width, height, xStep };
}

/** Lightweight force iterations (no dependency) for medium graphs. */
export function refineForcePositions(
  entityIds: string[],
  links: { source: string; target: string }[],
  seed: Map<string, { x: number; y: number }>,
  iterations = 48
) {
  const pos = new Map<string, { x: number; y: number; vx: number; vy: number }>();
  for (const id of entityIds) {
    const s = seed.get(id) ?? { x: Math.random() * 400, y: Math.random() * 300 };
    pos.set(id, { x: s.x, y: s.y, vx: 0, vy: 0 });
  }
  const idList = [...entityIds];
  for (let t = 0; t < iterations; t += 1) {
    for (let i = 0; i < idList.length; i += 1) {
      for (let j = i + 1; j < idList.length; j += 1) {
        const a = pos.get(idList[i]);
        const b = pos.get(idList[j]);
        if (!a || !b) continue;
        let dx = a.x - b.x;
        let dy = a.y - b.y;
        let dist = Math.hypot(dx, dy) || 1;
        const rep = 1200 / (dist * dist);
        dx = (dx / dist) * rep;
        dy = (dy / dist) * rep;
        a.vx += dx;
        a.vy += dy;
        b.vx -= dx;
        b.vy -= dy;
      }
    }
    for (const link of links) {
      const a = pos.get(link.source);
      const b = pos.get(link.target);
      if (!a || !b) continue;
      const dx = b.x - a.x;
      const dy = b.y - a.y;
      const dist = Math.hypot(dx, dy) || 1;
      const pull = (dist - 90) * 0.04;
      a.vx += (dx / dist) * pull;
      a.vy += (dy / dist) * pull;
      b.vx -= (dx / dist) * pull;
      b.vy -= (dy / dist) * pull;
    }
    for (const p of pos.values()) {
      p.vx *= 0.85;
      p.vy *= 0.85;
      p.x += p.vx;
      p.y += p.vy;
    }
  }
  const out = new Map<string, { x: number; y: number }>();
  for (const [id, p] of pos) out.set(id, { x: p.x, y: p.y });
  return out;
}