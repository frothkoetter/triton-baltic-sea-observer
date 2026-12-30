export type SocmintSearchMode = "fulltext" | "semantic";

export type SocmintSearchExample = {
  id: string;
  /** Short label on the chip */
  label: string;
  /** Query sent to OpenSearch */
  query: string;
  mode: SocmintSearchMode;
};

/** Curated queries aligned with demo corpus and `socmint_catalog` scenarios. */
export const SOCMINT_SEARCH_EXAMPLES: SocmintSearchExample[] = [
  {
    id: "sem-disinfo-harbour",
    label: "Desinformation Hafen",
    query: "Russische Desinformation über Hafen und Marinebasis Ostsee",
    mode: "semantic",
  },
  {
    id: "sem-shadow-estlink",
    label: "Shadow Fleet · EstLink",
    query: "Shadow Fleet Tanker Geschwindigkeitsabfall EstLink Unterseekabel",
    mode: "semantic",
  },
  {
    id: "sem-gps-jam",
    label: "GPS Jamming",
    query: "GPS Jamming AIS Spoofing Tallinn Kaliningrad Luftfahrt",
    mode: "semantic",
  },
  {
    id: "sem-undersea-sabotage",
    label: "Unterseekabel Sabotage",
    query: "NATO Sabotage Bornholm Pipeline Seekabel Gerüchte",
    mode: "semantic",
  },
  {
    id: "sem-fake-strike",
    label: "Gefälschte Angriffsbilder",
    query: "Drohnentreffer Baltiysk gefälschtes Beweisfoto Geolokation",
    mode: "semantic",
  },
  {
    id: "sem-wind-iw",
    label: "Offshore-Wind IW",
    query: "Offshore Wind NATO Trojaner Propaganda Polen",
    mode: "semantic",
  },
  {
    id: "ft-bornholm",
    label: "Bornholm",
    query: "Bornholm",
    mode: "fulltext",
  },
  {
    id: "ft-baltiysk",
    label: "Baltiysk",
    query: "Baltiysk",
    mode: "fulltext",
  },
  {
    id: "ft-estlink",
    label: "EstLink-2",
    query: "EstLink-2",
    mode: "fulltext",
  },
  {
    id: "ft-shadow",
    label: "#ShadowFleet",
    query: "ShadowFleet",
    mode: "fulltext",
  },
  {
    id: "ft-gpsjam",
    label: "#GPSJamming",
    query: "GPSJamming",
    mode: "fulltext",
  },
  {
    id: "ft-eagle",
    label: "Eagle S",
    query: "Eagle S",
    mode: "fulltext",
  },
];

export function socmintSearchExamplesForMode(
  mode: SocmintSearchMode,
  semanticReady: boolean
): SocmintSearchExample[] {
  const effective: SocmintSearchMode =
    mode === "semantic" && semanticReady ? "semantic" : "fulltext";
  return SOCMINT_SEARCH_EXAMPLES.filter((ex) => ex.mode === effective);
}