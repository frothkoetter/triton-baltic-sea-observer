import { useMemo, type ReactNode } from "react";
import L from "leaflet";
import { Marker, Tooltip } from "react-leaflet";
import { renderMilsymbolHtml } from "../lib/app6-milsymbol";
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
  /** MIL-STD-2525C letter SIDC (milsymbol); overrides simplified frame when valid. */
  sidc?: string | null;
  symbolType?: string | null;
  uniqueDesignation?: string | null;
  tooltip?: ReactNode;
  eventHandlers?: L.LeafletEventHandlerFnMap;
};

export function App6SurfaceMarker({
  position,
  affiliation,
  course,
  size = 26,
  sidc,
  symbolType,
  uniqueDesignation,
  tooltip,
  eventHandlers,
}: Props) {
  const icon = useMemo(() => {
    const title = affiliationLabelDe(affiliation);
  const milsymbolSize = Math.max(size, 34);
    if (sidc) {
      const svg = renderMilsymbolHtml({
        sidc,
        size: milsymbolSize,
        directionDeg: course,
        uniqueDesignation: uniqueDesignation?.slice(0, 12) ?? undefined,
        symbolType: symbolType ?? undefined,
      });
      if (svg) {
        const html = `<div class="app6-marker-shell app6-marker-shell--milsymbol" style="width:${milsymbolSize}px;height:${milsymbolSize}px" title="${title} · ${sidc}">${svg}</div>`;
        return L.divIcon({
          html,
          className: "app6-leaflet-divicon",
          iconSize: [milsymbolSize, milsymbolSize],
          iconAnchor: [milsymbolSize / 2, milsymbolSize / 2],
        });
      }
    }

    const rot = courseRotationDeg(course);
    const simple = buildSurfaceSymbolSvg(affiliation, size);
    const html = `<div class="app6-marker-shell" style="width:${size}px;height:${size}px;transform:rotate(${rot}deg)" title="${title}">${simple}</div>`;
    return L.divIcon({
      html,
      className: "app6-leaflet-divicon",
      iconSize: [size, size],
      iconAnchor: [size / 2, size / 2],
    });
  }, [affiliation, course, sidc, symbolType, size, uniqueDesignation]);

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