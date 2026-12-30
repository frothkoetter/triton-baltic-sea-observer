import { describe, expect, it } from "vitest";
import { buildAisFleetShowcase } from "./ais-fleet-showcase";

describe("ais-fleet-showcase", () => {
  it("uses Baltic demo enrichments for sparse sample data", () => {
    const view = buildAisFleetShowcase({
      source: "sample",
      panels: {
        kpi: {
          rows: [{ total_ships: 12, avg_sog: 11.2, underway_count: 10, ohne_ships_eintrag: 1 }],
        },
      },
    });
    expect(view.fleetSize).toBe(12);
    expect(view.dataMode).toBe("demo");
    expect(view.sankey.types.length).toBeGreaterThan(3);
    expect(view.ports.portStacks.length).toBe(12);
  });
});