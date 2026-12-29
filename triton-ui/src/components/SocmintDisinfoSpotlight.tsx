import type { SocmintAnalyticsPayload } from "./SocmintAnalyticsPanel";

function dedupeDisinfoRows(rows: Record<string, unknown>[] | undefined) {
  if (!rows?.length) return [];
  const seen = new Set<string>();
  const out: Record<string, unknown>[] = [];
  for (const r of rows) {
    const key = `${String(r.user_username ?? "")}\0${String(r.ts ?? "")}\0${String(r.tweet ?? "")}`;
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(r);
  }
  return out;
}

type Props = { data: SocmintAnalyticsPayload | null };

/** Confirmed IW samples — below live map on #socmint. */
export function SocmintDisinfoSpotlight({ data }: Props) {
  const rows = dedupeDisinfoRows(data?.panels?.disinformation?.rows);

  return (
    <section className="panel socmint-disinfo-spotlight" style={{ marginTop: 12 }}>
      <h2 className="panel-title">Desinformation — Spotlight</h2>
      <p className="panel-subtitle">Bestätigte IW-Hinweise mit Verifikationsnotiz</p>
      <div className="socmint-disinfo-cards">
        {rows.map((r) => (
          <article
            key={`${String(r.user_username ?? "?")}-${String(r.ts ?? "")}-${String(r.tweet ?? "").slice(0, 40)}`}
            className="socmint-disinfo-card"
          >
            <header className="mono">
              <span className="socmint-disinfo-user">@{String(r.user_username ?? "?")}</span>
              <span>{String(r.platform ?? "x")}</span>
              <span>{String(r.ts ?? "").replace("T", " ").slice(0, 19)}</span>
            </header>
            <p className="socmint-disinfo-tweet">{String(r.tweet ?? "")}</p>
            {r.verification_notes ? (
              <p className="socmint-disinfo-note mono">{String(r.verification_notes)}</p>
            ) : null}
          </article>
        ))}
        {!rows.length ? <p className="panel-subtitle">Keine IW-Posts im Fenster.</p> : null}
      </div>
    </section>
  );
}