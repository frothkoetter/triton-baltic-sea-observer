import { describe, expect, it } from "vitest";
import { buildSanctionedShowcase } from "./sanctioned-showcase";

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
});