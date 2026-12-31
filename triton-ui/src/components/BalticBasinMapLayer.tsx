export type BalticMapPad = { l: number; t: number; r: number; b: number };

type Props = {
  width: number;
  height: number;
  pad: BalticMapPad;
  /** Prefix for SVG gradient ids (unique per map instance on page). */
  idPrefix: string;
  project: (lat: number, lon: number) => { x: number; y: number };
  latLines?: number[];
  lonLines?: number[];
};

/** Schematic Baltic basin backdrop (sea, land silhouettes, graticule). */
export function BalticBasinMapLayer({
  width,
  height,
  pad,
  idPrefix,
  project,
  latLines = [54, 56, 58, 60],
  lonLines = [12, 16, 20, 24],
}: Props) {
  const innerW = width - pad.l - pad.r;
  const innerH = height - pad.t - pad.b;
  const x0 = pad.l;
  const y0 = pad.t;
  const x1 = x0 + innerW;
  const y1 = y0 + innerH;
  const seaId = `${idPrefix}-sea-fill`;

  return (
    <g className="baltic-basin-map-layer" aria-hidden>
      <defs>
        <linearGradient id={seaId} x1="0%" y1="0%" x2="100%" y2="100%">
          <stop offset="0%" stopColor="#0d2840" />
          <stop offset="55%" stopColor="#123a55" />
          <stop offset="100%" stopColor="#0a1f33" />
        </linearGradient>
      </defs>
      <rect x={x0} y={y0} width={innerW} height={innerH} className="sanctions-map-sea" fill={`url(#${seaId})`} />
      <path
        className="sanctions-map-land"
        d={`M ${x0} ${y1} L ${x0 + innerW * 0.42} ${y1} ${x0 + innerW * 0.38} ${y0 + innerH * 0.72} ${x0 + innerW * 0.22} ${y0 + innerH * 0.55} ${x0} ${y0 + innerH * 0.48} Z`}
      />
      <path
        className="sanctions-map-land"
        d={`M ${x0 + innerW * 0.55} ${y0} L ${x1} ${y0} ${x1} ${y0 + innerH * 0.45} ${x0 + innerW * 0.78} ${y0 + innerH * 0.38} ${x0 + innerW * 0.62} ${y0 + innerH * 0.12} Z`}
      />
      <path
        className="sanctions-map-land sanctions-map-land--dim"
        d={`M ${x0 + innerW * 0.48} ${y0 + innerH * 0.88} L ${x1} ${y1} ${x1} ${y0 + innerH * 0.62} ${x0 + innerW * 0.72} ${y0 + innerH * 0.55} Z`}
      />
      {latLines.map((lat) => {
        const y = project(lat, 18).y;
        return (
          <line key={`lat-${lat}`} x1={x0} x2={x1} y1={y} y2={y} className="sanctions-map-grid" />
        );
      })}
      {lonLines.map((lon) => {
        const x = project(56, lon).x;
        return (
          <line key={`lon-${lon}`} x1={x} x2={x} y1={y0} y2={y1} className="sanctions-map-grid" />
        );
      })}
      <text x={x0 + 4} y={y0 + 10} className="sanctions-map-graticule">
        60°N
      </text>
      <text x={x1 - 22} y={y1 - 4} className="sanctions-map-graticule">
        30°E
      </text>
    </g>
  );
}