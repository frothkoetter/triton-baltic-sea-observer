import { describe, expect, it } from "vitest";
import {
  buildSanctionedShowcase,
  lookupBalticPort,
  parseRouteLegName,
  sanctionsMapPlot,
  sanctionsMapSvgPoint,
} from "./sanctioned-showcase";

describe("sanctioned-showcase", () => {
  it("splits active vs dark and builds routes", () => {
    const now = new Date().toISOString();
    const registry = [
      {
        name: "ARISTO",
        mmsi: 1,
        flag: "Liberia",
        vessel_type: "Chemical Tanker",
        destination: "Ventspils",
        latest_ais_time: now,
        latest_latitude: 57.3,
        latest_longitude: 21.5,
      },
      {
        name: "Andromeda Star",
        mmsi: 2,
        flag: "Russia",
        vessel_type: "Crude Oil Tanker",
        destination: "—",
        latest_ais_time: null,
      },
    ];
    const view = buildSanctionedShowcase({
      kpi: { total_listed: 2, with_ais: 1 },
      registry,
      destinationHistory: [{ name: "Ventspils", value: 2200 }],
      topRoutes: [{ name: "Turku → Mariehamn", value: 9 }],
    });
    expect(view!.activeVessels).toHaveLength(1);
    expect(view!.darkVessels).toHaveLength(1);
    expect(view!.routes[0]?.to).toBe("Mariehamn");
  });

  it("resolves Baltic ports for geo plot", () => {
    const v = lookupBalticPort("Ventspils");
    expect(v?.lon).toBeCloseTo(21.56, 1);
    expect(lookupBalticPort("gdansk")?.country).toBe("PL");
    expect(lookupBalticPort("Unknown Port")).toBeNull();
    expect(lookupBalticPort("Tallinn")?.country).toBe("EE");
  });

  it("parses route leg arrows", () => {
    expect(parseRouteLegName("Turku → Mariehamn")).toEqual({ from: "Turku", to: "Mariehamn" });
    expect(parseRouteLegName("Rostock -> Bolderāja").to).toBe("Bolderāja");
  });

  it("maps lat/lon into SVG bounds inside padded frame", () => {
    const rostock = sanctionsMapSvgPoint(54.09, 12.13);
    expect(rostock.x).toBeGreaterThan(28);
    expect(rostock.x).toBeLessThan(200);
    expect(rostock.y).toBeGreaterThan(180);
    const helsinki = sanctionsMapPlot(60.17, 24.96);
    expect(helsinki.plotY).toBeLessThan(20);
  });
});