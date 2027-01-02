import { useMemo } from "react";
import { loiteringEventsToMapOutliers, type AisOutlierShowcaseView } from "../lib/ais-outlier-showcase";
import { TacticalMap, type OutlierRow } from "./TacticalMap";

type Props = {
  view: AisOutlierShowcaseView;
};

/** Same Leaflet basemap stack as Lagebild — outliers only (loitering dwell hotspots). */
export function AisOutlierLoiterMap({ view }: Props) {
  const outliers = useMemo((): OutlierRow[] => {
    const fromEvents = loiteringEventsToMapOutliers(view.events);
    if (fromEvents.length > 0) return fromEvents;
    return view.loitering.pins.map((p) => ({
      mmsi: Number(p.mmsi) || 0,
      latitude: p.lat,
      longitude: p.lon,
      outlier_type: "Loitering",
      reason: `${p.shipName}: ${p.dwellMin} min dwell · ${p.speed.toFixed(1)} kn SOG`,
      severity_level: Math.min(88, 48 + Math.floor(p.dwellMin / 20)),
      speed: p.speed,
    }));
  }, [view.events, view.loitering.pins]);

  return (
    <div className="map-wrap ais-outlier-loiter-map-wrap">
      <TacticalMap
        ships={[]}
        areas={[]}
        infrastruktur={[]}
        pipelines={[]}
        outliers={outliers}
        germanFleet={[]}
        russianFleet={[]}
        showSanctions={false}
        showAreas={false}
        showInfrastructure={false}
        showNba={false}
        showGpsJammer={false}
        showLidar={false}
        useApp6VesselSymbols={false}
      />
    </div>
  );
}