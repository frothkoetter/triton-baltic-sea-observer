export type FleetMessageRow = {
  unit_name?: string;
  unit_class?: string;
  message_id?: string;
  message_from?: string;
  message_to?: string;
  message_dtg?: string;
  message_subject?: string;
  message_timestamp?: string;
};

export type MessageSubjectCode =
  | "LOGREQ"
  | "INTSNO"
  | "SPOT"
  | "POSREP"
  | "SITREP"
  | "MEDREP"
  | "SOCINT"
  | "OTHER";

export const SUBJECT_META: Record<
  MessageSubjectCode,
  { label: string; short: string; color: string }
> = {
  LOGREQ: { label: "Rendezvous (LOGREQ RV)", short: "LOGREQ", color: "#4DA3FF" },
  INTSNO: { label: "Picture Exchange (INTSNO)", short: "INTSNO", color: "#29B6F6" },
  SPOT: { label: "Contact Report (SPOT)", short: "SPOT", color: "#FF9800" },
  POSREP: { label: "Position Report (POSREP)", short: "POSREP", color: "#3DDC84" },
  SITREP: { label: "Situation Report (SITREP)", short: "SITREP", color: "#FFB020" },
  MEDREP: { label: "Medical Report (MEDREP)", short: "MEDREP", color: "#E53935" },
  SOCINT: { label: "SOCINT Report (INTREP)", short: "SOCINT", color: "#B388FF" },
  OTHER: { label: "Other", short: "OTHER", color: "#8B9CAB" },
};

export const UNIT_CLASS_ORDER = [
  "Fregatten",
  "U-Boote",
  "Korvetten",
  "Minenabwehreinheiten",
  "Versorgungsschiffe/Tender",
  "Sonstige",
] as const;

export const UNIT_CLASS_COLORS: Record<string, string> = {
  Fregatten: "#4DA3FF",
  "U-Boote": "#3DDC84",
  Korvetten: "#26C6DA",
  Minenabwehreinheiten: "#FFB020",
  "Versorgungsschiffe/Tender": "#E91E8C",
  Sonstige: "#9B59B6",
};

const COMMAND_PATTERNS =
  /operations\s+cent(re|er)|network\s+operations|medical\s+coordination|logistics\s+coordination|task\s+force|snmg|striking\s+force|command|hq\b|moc\b|noc\b/i;

export function messageSubjectCode(subject: string | undefined): MessageSubjectCode {
  const s = (subject ?? "").toLowerCase();
  if (s.includes("logreq") || s.includes("rendezvous") || s.includes("rv")) return "LOGREQ";
  if (s.includes("intsno") || s.includes("picture exchange")) return "INTSNO";
  if (s.includes("spot") || s.includes("contact report")) return "SPOT";
  if (s.includes("posrep") || s.includes("position report")) return "POSREP";
  if (s.includes("sitrep") || s.includes("situation report")) return "SITREP";
  if (s.includes("medrep") || s.includes("medical report")) return "MEDREP";
  if (s.includes("socint") || s.includes("intrep")) return "SOCINT";
  return "OTHER";
}

export function normalizeUnitClass(raw: string | undefined): string {
  const c = (raw ?? "").trim() || "Sonstige";
  return UNIT_CLASS_ORDER.includes(c as (typeof UNIT_CLASS_ORDER)[number]) ? c : "Sonstige";
}

export function isFleetPeerDestination(to: string, fleetNames: Set<string>): boolean {
  const t = to.trim();
  if (!t) return false;
  if (fleetNames.has(t)) return true;
  if (/^(FGS|U-|A\d{3})/i.test(t)) return true;
  if (t.toLowerCase().includes("peer")) return true;
  return !COMMAND_PATTERNS.test(t);
}

export type NormalizedFleetMessage = {
  unitName: string;
  unitClass: string;
  from: string;
  to: string;
  subject: MessageSubjectCode;
  subjectLabel: string;
  ts: Date | null;
  dtgLabel: string;
  destBucket: "peer" | "command";
  destLabel: string;
};

export function parseFleetMessageTime(row: FleetMessageRow): Date | null {
  if (row.message_timestamp) {
    const d = new Date(row.message_timestamp);
    if (!Number.isNaN(d.getTime())) return d;
  }
  const dtg = (row.message_dtg ?? "").trim();
  const m = dtg.match(/^(\d{2})(\d{2})(\d{2})Z([A-Z]{3})(\d{2})$/i);
  if (m) {
    const months: Record<string, number> = {
      JAN: 0,
      FEB: 1,
      MAR: 2,
      APR: 3,
      MAY: 4,
      JUN: 5,
      JUL: 6,
      AUG: 7,
      SEP: 8,
      OCT: 9,
      NOV: 10,
      DEC: 11,
    };
    const mon = months[m[4].toUpperCase()];
    if (mon != null) {
      return new Date(Date.UTC(2000 + Number(m[5]), mon, Number(m[1]), Number(m[2]), Number(m[3])));
    }
  }
  return null;
}

function destinationLabel(to: string, peer: boolean): string {
  if (peer) return "Fleet peer-to-peer";
  const t = to.trim();
  if (/medical/i.test(t)) return "Medical Coordination Cell";
  if (/network/i.test(t)) return "Network Operations Centre";
  if (/snmg|striking/i.test(t)) return "Striking Force HQ SNMG1";
  if (/maritime.*operations/i.test(t)) return "Maritime Operations Centre";
  if (/task force.*baltic/i.test(t)) return "Task Force HQ Baltic";
  if (/logistics/i.test(t)) return "Logistics Coordination Cell";
  return t || "Command centre";
}

export function normalizeFleetMessages(
  rows: FleetMessageRow[] | undefined
): NormalizedFleetMessage[] {
  if (!rows?.length) return [];
  const fleetNames = new Set(
    rows.map((r) => String(r.unit_name ?? r.message_from ?? "").trim()).filter(Boolean)
  );
  return rows.map((r) => {
    const subject = messageSubjectCode(String(r.message_subject ?? ""));
    const meta = SUBJECT_META[subject];
    const unitClass = normalizeUnitClass(String(r.unit_class ?? ""));
    const from = String(r.message_from ?? r.unit_name ?? "—").trim();
    const to = String(r.message_to ?? "—").trim();
    const peer = isFleetPeerDestination(to, fleetNames);
    const ts = parseFleetMessageTime(r);
    return {
      unitName: String(r.unit_name ?? from),
      unitClass,
      from,
      to,
      subject,
      subjectLabel: meta.label,
      ts,
      dtgLabel: String(r.message_dtg ?? (ts ? formatZulu(ts) : "—")),
      destBucket: peer ? "peer" : "command",
      destLabel: destinationLabel(to, peer),
    };
  });
}

export function formatZulu(d: Date): string {
  const hh = String(d.getUTCHours()).padStart(2, "0");
  const mm = String(d.getUTCMinutes()).padStart(2, "0");
  return `${hh}${mm}Z`;
}

export type MatrixCell = { unitClass: string; subject: MessageSubjectCode; count: number };

export function buildCommMatrix(messages: NormalizedFleetMessage[]) {
  const subjects: MessageSubjectCode[] = ["LOGREQ", "INTSNO", "SPOT", "POSREP", "SITREP", "MEDREP", "SOCINT"];
  const classSet = new Set(messages.map((m) => m.unitClass));
  const unitClasses = UNIT_CLASS_ORDER.filter((c) => classSet.has(c));
  for (const m of messages) {
    if (!unitClasses.includes(m.unitClass)) unitClasses.push(m.unitClass);
  }
  const counts = new Map<string, number>();
  for (const m of messages) {
    const key = `${m.unitClass}\0${m.subject}`;
    counts.set(key, (counts.get(key) ?? 0) + 1);
  }
  const cells: MatrixCell[] = [];
  let maxCell = 0;
  for (const unitClass of unitClasses) {
    for (const subject of subjects) {
      const count = counts.get(`${unitClass}\0${subject}`) ?? 0;
      if (count > maxCell) maxCell = count;
      if (count > 0) cells.push({ unitClass, subject, count });
    }
  }
  const rowTotals = new Map<string, number>();
  const colTotals = new Map<MessageSubjectCode, number>();
  for (const m of messages) {
    rowTotals.set(m.unitClass, (rowTotals.get(m.unitClass) ?? 0) + 1);
    colTotals.set(m.subject, (colTotals.get(m.subject) ?? 0) + 1);
  }
  const peer = messages.filter((m) => m.destBucket === "peer").length;
  const command = messages.length - peer;
  return {
    unitClasses,
    subjects,
    cells,
    maxCell,
    rowTotals,
    colTotals,
    total: messages.length,
    peer,
    command,
  };
}

export type SankeyLink = {
  source: string;
  target: string;
  value: number;
  layer: 0 | 1;
};

export function buildSankeyFlows(messages: NormalizedFleetMessage[]) {
  const layer01 = new Map<string, number>();
  const layer12 = new Map<string, number>();
  for (const m of messages) {
    const a = `${m.unitClass}\t${m.subject}`;
    layer01.set(a, (layer01.get(a) ?? 0) + 1);
    const b = `${m.subject}\t${m.destLabel}`;
    layer12.set(b, (layer12.get(b) ?? 0) + 1);
  }
  const links01: SankeyLink[] = [...layer01.entries()].map(([k, value]) => {
    const [source, target] = k.split("\t");
    return { source, target, value, layer: 0 };
  });
  const links12: SankeyLink[] = [...layer12.entries()].map(([k, value]) => {
    const [source, target] = k.split("\t");
    return { source, target, value, layer: 1 };
  });
  const classTotals = new Map<string, number>();
  const subjectTotals = new Map<string, number>();
  const destTotals = new Map<string, number>();
  for (const m of messages) {
    classTotals.set(m.unitClass, (classTotals.get(m.unitClass) ?? 0) + 1);
    subjectTotals.set(m.subject, (subjectTotals.get(m.subject) ?? 0) + 1);
    destTotals.set(m.destLabel, (destTotals.get(m.destLabel) ?? 0) + 1);
  }
  return { links01, links12, classTotals, subjectTotals, destTotals };
}

export type StreamLaneId =
  | "command"
  | "logreq"
  | "intsno"
  | "situation"
  | "tactical";

export function streamLaneForMessage(m: NormalizedFleetMessage): StreamLaneId {
  if (m.destBucket === "command" && m.subject !== "LOGREQ" && m.subject !== "INTSNO") {
    if (m.subject === "MEDREP" || m.subject === "SOCINT") return "command";
  }
  if (m.subject === "LOGREQ") return "logreq";
  if (m.subject === "INTSNO") return "intsno";
  if (m.subject === "SITREP" || m.subject === "POSREP") return "situation";
  return "tactical";
}

export const STREAM_LANES: { id: StreamLaneId; label: string }[] = [
  { id: "command", label: "Command inbound (centres)" },
  { id: "logreq", label: "Fleet LOGREQ (rendezvous)" },
  { id: "intsno", label: "INTSNO (picture exchange)" },
  { id: "situation", label: "Situation & position (SITREP/POSREP)" },
  { id: "tactical", label: "Tactical intelligence & contact (SPOT/SOCINT)" },
];

export type StreamItem = NormalizedFleetMessage & { lane: StreamLaneId; xFrac: number };

export function buildMessageStream(messages: NormalizedFleetMessage[]): {
  items: StreamItem[];
  spanMinutes: number;
  ratePerMin: number;
  tMin: Date | null;
  tMax: Date | null;
} {
  const withTs = messages.filter((m) => m.ts);
  if (!withTs.length) {
    return {
      items: messages.map((m, i) => ({
        ...m,
        lane: streamLaneForMessage(m),
        xFrac: messages.length <= 1 ? 0.5 : i / (messages.length - 1),
      })),
      spanMinutes: 0,
      ratePerMin: 0,
      tMin: null,
      tMax: null,
    };
  }
  const times = withTs.map((m) => m.ts!.getTime());
  const tMin = new Date(Math.min(...times));
  const tMax = new Date(Math.max(...times));
  const spanMs = Math.max(tMax.getTime() - tMin.getTime(), 60_000);
  const laneCounts = new Map<StreamLaneId, number>();
  const items: StreamItem[] = [...messages]
    .sort((a, b) => (a.ts?.getTime() ?? 0) - (b.ts?.getTime() ?? 0))
    .map((m) => {
      const lane = streamLaneForMessage(m);
      const laneIdx = laneCounts.get(lane) ?? 0;
      laneCounts.set(lane, laneIdx + 1);
      const xFrac =
        m.ts == null ? 0 : (m.ts.getTime() - tMin.getTime()) / spanMs;
      return { ...m, lane, xFrac, laneIdx } as StreamItem & { laneIdx?: number };
    });
  const spanMinutes = spanMs / 60_000;
  return {
    items,
    spanMinutes,
    ratePerMin: messages.length / spanMinutes,
    tMin,
    tMax,
  };
}

export type C2Node = {
  id: string;
  label: string;
  kind: "unit" | "command" | "peer";
  unitClass?: string;
  x: number;
  y: number;
  count: number;
};

export type C2Edge = {
  from: string;
  to: string;
  subject: MessageSubjectCode;
  label: string;
};

export function buildC2Network(messages: NormalizedFleetMessage[]): {
  nodes: C2Node[];
  edges: C2Edge[];
} {
  const unitCounts = new Map<string, number>();
  const cmdCounts = new Map<string, number>();
  for (const m of messages) {
    unitCounts.set(m.from, (unitCounts.get(m.from) ?? 0) + 1);
    const dest = m.destBucket === "peer" ? m.to : m.destLabel;
    if (m.destBucket === "peer") unitCounts.set(dest, (unitCounts.get(dest) ?? 0) + 0);
    else cmdCounts.set(dest, (cmdCounts.get(dest) ?? 0) + 1);
  }
  const edges: C2Edge[] = messages.map((m) => ({
    from: m.from,
    to: m.destBucket === "peer" ? m.to : m.destLabel,
    subject: m.subject,
    label: SUBJECT_META[m.subject].short,
  }));
  const commandIds = [...cmdCounts.keys()];
  const unitIds = [...unitCounts.keys()].filter((id) => !commandIds.includes(id));
  const nodes: C2Node[] = [];
  const w = 100;
  const h = 100;
  commandIds.forEach((id, i) => {
    const angle = (i / Math.max(commandIds.length, 1)) * Math.PI - Math.PI / 2;
    nodes.push({
      id,
      label: id,
      kind: "command",
      x: 50 + Math.cos(angle) * 22,
      y: 38 + Math.sin(angle) * 18,
      count: cmdCounts.get(id) ?? 0,
    });
  });
  unitIds.forEach((id, i) => {
    const angle = (i / Math.max(unitIds.length, 1)) * Math.PI * 2;
    const cls = messages.find((m) => m.from === id)?.unitClass;
    nodes.push({
      id,
      label: id,
      kind: "unit",
      unitClass: cls,
      x: 50 + Math.cos(angle) * 42,
      y: 58 + Math.sin(angle) * 36,
      count: unitCounts.get(id) ?? 0,
    });
  });
  void w;
  void h;
  return { nodes, edges };
}

export function timeSpanLabel(tMin: Date | null, tMax: Date | null): string {
  if (!tMin || !tMax) return "—";
  const fmt = (d: Date) =>
    d.toLocaleString("en-GB", {
      day: "2-digit",
      month: "short",
      year: "numeric",
      hour: "2-digit",
      minute: "2-digit",
      timeZone: "UTC",
      hour12: false,
    }) + "Z";
  return `${fmt(tMin)} — ${fmt(tMax)}`;
}