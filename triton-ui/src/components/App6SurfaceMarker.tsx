import { useMemo, type ReactNode } from "react";
import L from "leaflet";
import { Marker, Tooltip } from "react-leaflet";
import {
  type App6Affiliation,
  affiliationLabelDe,
  buildSurfaceSymbolSvg,
  courseRotationDeg,
} from "../lib/app6-surface-symbols";

type Props = {
  position: [number, number];
  affiliation: App6Affiliation;
  course?: number | null;
  size?: number;
  tooltip?: ReactNode;
  eventHandlers?: L.LeafletEventHandlerFnMap;
};

export function App6SurfaceMarker({
  position,
  affiliation,
  course,
  size = 26,
  tooltip,
  eventHandlers,
}: Props) {
  const icon = useMemo(() => {
    const rot = courseRotationDeg(course);
    const svg = buildSurfaceSymbolSvg(affiliation, size);
    const html = `<div class="app6-marker-shell" style="width:${size}px;height:${size}px;transform:rotate(${rot}deg)" title="${affiliationLabelDe(affiliation)}">${svg}</div>`;
    return L.divIcon({
      html,
      className: "app6-leaflet-divicon",
      iconSize: [size, size],
      iconAnchor: [size / 2, size / 2],
    });
  }, [affiliation, course, size]);

  return (
    <Marker
      position={position}
      icon={icon}
      eventHandlers={eventHandlers}
      zIndexOffset={affiliation === "hostile" ? 200 : affiliation === "friend" ? 150 : 100}
    >
      {tooltip ? <Tooltip>{tooltip}</Tooltip> : null}
    </Marker>
  );
}