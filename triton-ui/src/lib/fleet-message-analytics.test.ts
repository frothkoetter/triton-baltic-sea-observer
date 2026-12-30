import { describe, expect, it } from "vitest";
import {
  buildCommMatrix,
  messageSubjectCode,
  normalizeFleetMessages,
  parseFleetMessageTime,
  streamLaneForMessage,
} from "./fleet-message-analytics";

describe("fleet-message-analytics", () => {
  it("classifies LOGREQ and INTSNO subjects", () => {
    expect(messageSubjectCode("RENDEZVOUS (LOGREQ RV)")).toBe("LOGREQ");
    expect(messageSubjectCode("PICTURE EXCHANGE (INTSNO)")).toBe("INTSNO");
  });

  it("parses DEC26 DTG timestamps", () => {
    const ts = parseFleetMessageTime({ message_dtg: "301242ZDEC26" });
    expect(ts?.getUTCHours()).toBe(12);
    expect(ts?.getUTCMinutes()).toBe(42);
  });

  it("builds matrix totals from normalized rows", () => {
    const rows = normalizeFleetMessages([
      {
        unit_class: "Fregatten",
        message_from: "FGS Berlin",
        message_to: "NETWORK OPERATIONS CENTRE",
        message_subject: "SITUATION REPORT (SITREP)",
        message_timestamp: "2026-12-30T12:50:00Z",
      },
      {
        unit_class: "Fregatten",
        message_from: "FGS Berlin",
        message_to: "FGS Sachsen",
        message_subject: "RENDEZVOUS (LOGREQ RV)",
        message_timestamp: "2026-12-30T12:55:00Z",
      },
    ]);
    const matrix = buildCommMatrix(rows);
    expect(matrix.total).toBe(2);
    expect(matrix.peer).toBe(1);
    expect(matrix.command).toBe(1);
  });
});