# Ranger-Benutzerrollen in CDP (UI & CLI) — LiDAR DCS Pilot

**Agent / MCP (empfohlen für Lab-Automation):** [`DCS_MCP_RANGER_ATLAS.md`](./DCS_MCP_RANGER_ATLAS.md) — [ranger-mcp-server](https://github.com/frothkoetter/ranger-mcp-server) + [data-marketplace-mcp-server](https://github.com/frothkoetter/data-marketplace-mcp-server) (Atlas REST).

Dieses Dokument beschreibt den **MLS/DCS-Pfad** für den LiDAR-Pilot: **User-Rollen werden in der CDP Management Console (IAM)** vergeben, **Apache Ranger** übernimmt die Identität auf dem Data Hub und **wertet Policies** (Row-Level Filter auf `cm_trino`) bei Trino-Abfragen aus. Die **triton-ui** zeigt `TRINO_USER` plus optional IAM- und Ranger-API-Lookups (`#dcs`).

Referenz-Rollen: [`cdw-analyse/ranger/lidar_demo_roles.json`](../cdw-analyse/ranger/lidar_demo_roles.json)  
Trino-User → Persona: [`cdw-analyse/ranger/triton_ui_user_bindings.json`](../cdw-analyse/ranger/triton_ui_user_bindings.json)

---

## 1. Zielbild

```text
CDP IAM (Rollen/Gruppen zuweisen) → Sync → Ranger (Session-Attribute) → Policy-Check → Trino (gefilterte Zeilen)
```

| Komponente | Was passiert |
| :---- | :---- |
| **CDP IAM** | Rollen und Gruppen dem User in der **Management Console** zuweisen (`listUserAssignedRoles`, `listGroupsForUser` per API) |
| **IdP / Workload** | Trino-Login z. B. `frothkoetter` — derselbe Name wie `TRINO_USER` auf der CML Application |
| **Ranger (Data Hub)** | Liest synchronisierte Rollen; setzt z. B. `natoNationality`, `natoClearanceLevel` für `${{USER.*}}` in Policies |
| **Ranger Policy** | Row-Filter aus [`dcs_lidar_rls_policy.sql`](../cdw-analyse/sql/dcs_lidar_rls_policy.sql) auf `cm_trino` — **Ranger prüft** Nation/Clearance gegen die Zeile |
| **triton-ui** | `TRINO_USER`; Screen `#dcs`: IAM-Zuweisungen + Ranger-Sicht (API) |

**Wichtig:** Pflege der Rollen **in CDP IAM**; **Erzwingung** in **Ranger-Policies** bei Trino. Die UI ersetzt keinen Policy-Check.

Im Lab können zusätzlich Ranger-Rollen manuell in der Ranger-UI und Demo-Bindings im Repo genutzt werden (siehe §2–3).

---

## 2. Ranger Admin UI (CDP Data Hub)

### 2.1 Ranger-URL öffnen

1. **CDP Management Console** → **Data Hub** → Cluster (z. B. `triton-trino`).
2. Tab **Summary** / **Services** → Link **Ranger Admin UI** (typisch Port **6080** oder über CM Proxy).
3. Anmelden als Ranger-Admin (oft `admin` / CDP-Secrets).

Alternativ über **Cloudera Manager**: Cluster → **Ranger** → **Ranger Admin UI**.

Mit **CDP CLI** nur die Umgebung/URL ermitteln (kein Ranger-Substitut für Rollen-Detail):

```bash
cdp datahub describe-cluster --cluster-name "<IHR_CLUSTER_NAME>"
```

In der Ausgabe: Ranger-URL / Endpunkte des Data Hub (je nach CDP-Version im `cluster`/`services`-Block).

### 2.2 Rollen anlegen (Settings → Roles)

Ranger **≥ 2.8** mit **Role Retriever** (`RangerMultiSourceUserStoreRetriever`):

1. **Settings** → **Roles** → **Add New Role**.
2. Für jede Demo-Rolle eine **eigene** Ranger-Rolle (Name = Rollen-ID):

| Ranger-Rollenname | Custom User Attribute (Key → Value) |
| :---- | :---- |
| `natoNationality.NATO` | `natoNationality` → `NATO` (Koalition / breites REL) |
| `natoNationality.DEU` | `natoNationality` → `DEU` |
| `natoNationality.SWE` | `natoNationality` → `SWE` |
| `natoNationality.POL` | `natoNationality` → `POL` |
| `natoClearanceLevel.0` … `natoClearanceLevel.4` | `natoClearanceLevel` → `0` … `4` (Lab üblich: `.2` NC, `.3` GEHEIM; für `${{IS_IN_ROLE('natoClearanceLevel.*')}}` in RLF) |

3. **Settings** → **User Sync** / **Role Assignment**: sicherstellen, dass der **Trino**-Service den Role Retriever nutzt (CDP-Dokumentation zum Data Hub Ranger-Plugin; bei Standard-CDP-Images oft vorkonfiguriert).

Ohne Multi-Source-Retriever: Attribute stattdessen über **UserSync LDAP** (`ranger.usersync.ldap.user.groupnamecaseconversion`, `user sync custom attributes`) setzen — dann Gruppen/Attribute aus LDAP auf dieselben Keys mappen.

### 2.3 Benutzer → Rollen zuweisen (Users)

1. **Settings** → **Users** → Benutzer suchen (z. B. `deu_analyst`) oder **Add New User** (Lab).
2. Tab **Roles** → Rollen hinzufügen:

| Persona | LDAP / Trino-User (Beispiel) | Zugewiesene Ranger-Rollen |
| :---- | :---- | :---- |
| **A** DEU GEHEIM | `deu_analyst` | `natoNationality.DEU`, `natoClearanceLevel.3` |
| **B** SWE GEHEIM | `swe_observer` | `natoNationality.SWE`, `natoClearanceLevel.3` |
| **C** POL GEHEIM | `pol_analyst` | `natoNationality.POL`, `natoClearanceLevel.3` |
| **D** DEU NC | `deu_nc` | `natoNationality.DEU`, `natoClearanceLevel.2` |

3. **Save**; ggf. **UserSync**-Zyklus abwarten oder manuell triggern (CM → Ranger → **Sync Users**).

### 2.4 Row-Level Filter Policy (cm_trino)

1. **Service Manager** → **cm_trino** → **iceberg** → **defense** → Tabelle **`lidar_simulation_metadata`**.
2. **Create Policy** → Typ **Row Level Filter** (nicht nur Tabelle-Allow).
3. **MLS-Klassen + Freigabe (empfohlen):** Vollausdruck in [`cdw-analyse/sql/dcs_lidar_rls_policy.sql`](../cdw-analyse/sql/dcs_lidar_rls_policy.sql) — zivile LAS-Klassen (1–5, 10, 11) immer sichtbar; geschützte Klassen `0,6–9` nur bei Clearance und `row_releasable_to` (Platzhalter `${{USER.natoNationality}}`, `${{USER.natoClearanceLevel}}`).
4. **Variante Clearance + NATO/DEU-Release (`IS_IN_ROLE`):** Für Policies, die Clearance aus **Ranger-Rollen** statt `${{USER.*}}` ableiten und NATO- vs. DEU-REL trennen — Ausdruck in [`cdw-analyse/sql/dcs_lidar_rlf_deu_release.sql`](../cdw-analyse/sql/dcs_lidar_rlf_deu_release.sql). In der Ranger-UI einfügen (ggf. als innerer Teil nach `classification IN (0, 6, 7, 8, 9) AND …` aus Schritt 3):

```sql
row_classification_level IS NOT NULL
AND row_classification_level <= (
  CASE
    WHEN ${{IS_IN_ROLE('natoClearanceLevel.4')}} THEN 4
    WHEN ${{IS_IN_ROLE('natoClearanceLevel.3')}} THEN 3
    WHEN ${{IS_IN_ROLE('natoClearanceLevel.2')}} THEN 2
    WHEN ${{IS_IN_ROLE('natoClearanceLevel.1')}} THEN 1
    WHEN ${{IS_IN_ROLE('natoClearanceLevel.0')}} THEN 0
    ELSE -1
  END
)
AND (
  ${{IS_IN_ROLE('natoNationality.NATO')}}
  OR (
    ${{IS_IN_ROLE('natoNationality.DEU')}}
    AND row_releasable_to IS NOT NULL
    AND contains(transform(split(row_releasable_to, ','), x -> upper(trim(x))), 'DEU')
  )
)
```

5. Policy den Analysten-Gruppen / Nutzern zuweisen, die Trino nutzen.

### 2.5 Abnahme in Trino (nach UI-Zuweisung)

Als Persona A einloggen (Trino CLI oder JDBC):

```sql
SELECT current_user;
SELECT filename, classification, row_releasable_to
FROM iceberg.defense.lidar_simulation_metadata
ORDER BY ingested_at DESC
LIMIT 20;
```

Erwartung: geschützte Zeilen nur bei Clearance ≥ Zeilen-Level und passendem `row_releasable_to` (siehe LiDAR E2E-Plan §7).

---

## 3. Ranger REST API (Automatisierung / „CLI“)

CDP liefert **kein** dediziertes `cdp ranger assign-role`-Kommando für feingranulare Ranger-Rollen. Üblich: **Ranger REST** mit Admin-Credentials (aus CM / Ranger UI → User Profile → Token, oder Basic Auth).

Basis-URL: `https://<ranger-host>:6080`

**Rollen einem Benutzer zuweisen** (V2 API — Schema je Ranger-Minor-Version prüfen):

```bash
RANGER_URL="https://ranger.example:6080"
RANGER_USER="admin"
RANGER_PASS="<secret>"
TRINO_LDAP_USER="deu_analyst"

curl -s -u "${RANGER_USER}:${RANGER_PASS}" \
  -H "Content-Type: application/json" \
  -X PUT "${RANGER_URL}/service/public/v2/api/roles/users/${TRINO_LDAP_USER}" \
  -d '{
    "roles": [
      {"name": "natoNationality.DEU"},
      {"name": "natoClearanceLevel.3"}
    ]
  }'
```

Policy-Import (Row Filter): Export einer funktionierenden Policy aus der UI als JSON, Anpassung, dann:

```bash
curl -s -u "${RANGER_USER}:${RANGER_PASS}" \
  -H "Content-Type: application/json" \
  -X POST "${RANGER_URL}/service/public/v2/api/policy" \
  -d @cdw-analyse/ranger/export/lidar_trino_rowfilter.json
```

(Ordner `export/` im Repo optional — Lab-Export aus Ranger UI ablegen.)

---

## 4. triton-ui — dieselbe Identität anzeigen

### 4.1 CML Application Environment

| Variable | Zweck |
| :---- | :---- |
| `TRINO_USER` / `TRINO_PASSWORD` | Endnutzer = Trino-Session = Ranger-User (kein separater System-Account in der Env) |
| `DCS_NATO_NATIONALITY` | *(optional)* UI-Override, z. B. `DEU` |
| `DCS_NATO_CLEARANCE_LEVEL` | *(optional)* UI-Override, z. B. `3` |
| `DCS_PERSONA_LABEL` | *(optional)* Anzeige-Text |

Ohne `DCS_*`: UI liest **`triton_ui_user_bindings.json`** anhand von `TRINO_USER`.

### 4.2 CDP IAM (Plattform) vs. Ranger (Policy-Prüfung)

Rollen werden in der **CDP Management Console (IAM)** vergeben und per UserSync auf den Data Hub nach **Ranger** übernommen. **triton-ui ruft die IAM-REST-API nicht auf** — für Anzeige und Header zählt nur:

| Quelle | API | Rolle im MLS-Flow |
| :---- | :---- | :---- |
| **Ranger (Data Hub)** | `GET …/public/v2/api/roles/user/{TRINO_USER}` | Was Ranger **nach Sync** für **Policy-Auswertung** sieht (`natoNationality.*`, `natoClearanceLevel.*`) |

IAM-Rollen wie `EnvironmentAdmin` / `PowerUser` sind **keine** MLS-Attribute. Für Trino-Row-Filter zählen Ranger-Rollen `natoNationality.*` und `natoClearanceLevel.*`.

### 4.3 triton-ui API & Umgebungsvariablen

| Variable | Zweck |
| :---- | :---- |
| `RANGER_GATEWAY_URL` | Knox-Ranger-Basis, z. B. `https://<host>/<topology>/cdp-proxy-api/ranger/service` |
| `RANGER_USER` / `RANGER_PASS` | Ranger-Admin oder lesender Service-User für Rollen-Lookup |
| `DCS_RANGER_USER` | *(optional)* Ranger-Lookup-User (Default: `TRINO_USER`) |

HTTP:

- `GET /api/health` → Objekt `dcs` (wirksamer Kontext: Env → Ranger-API → Bindings)
- `GET /api/dcs/context` → wie `dcs` in health (`?refresh=1` Cache umgehen)
- `GET /api/dcs/identity` → **voller Screen**: Ranger-API, Schichten, wirksame Nation/Clearance (`?refresh=1` umgeht 60s-Cache)

### 4.4 Anzeige in der UI

- **Header:** Badge `DCS DEU · Clr 3 · GEHEIM` (Klick → `#dcs` Info-Screen)
- **Seite `#dcs`:** Meine DCS-Rollen (wirksame Nation/Clearance)
- **Seite `#dcs/diagnostik`:** Schichten-Vergleich Ranger / Bindings / Env, API-Status
- **Footer:** Trino-User + Ranger-Rollen (kurz)
- **LiDAR-Seite:** Hinweis, welche MLS-Zeilen für diese Identität erwartet werden

---

## 5. Ranger-Probe vom CML Application-Terminal

```bash
bash scripts/cml/probe_ranger_gateway.sh frothkoetter
```

| curl-Ergebnis | Bedeutung | Maßnahme |
| :---- | :---- | :---- |
| `Connection timed out` nach `Trying 100.x…:443` | **TCP/Egress** — Pod erreicht das Datalake-Gateway nicht (kein TLS/HTTP-Problem) | Netzwerk/Firewall: Route von **CML** zu **Datalake-Knox** (`triton-aw-dl-gateway…`); Timeout in der UI erhöhen hilft **nicht** |
| TCP OK, HTTP 401/403 | Knox/Ranger Auth | `RANGER_USER` / `RANGER_PASS` |
| HTTP 200 + JSON | API OK | Nation/Clearance aus Rollennamen; leeres `[]` → UserSync/Zuweisung in Ranger |
| HTTP 200, langsam | Latenz | `RANGER_HTTP_TIMEOUT_MS=120000` |

**UI ohne Ranger-API (nur Anzeige/Lab):** `DCS_RANGER_ROLES`, `DCS_NATO_*`, oder Eintrag in `triton_ui_user_bindings.json`. **Trino-Enforcement** bleibt auf dem Data Hub (Ranger), unabhängig von der UI.

Mit Projekt-Env (lokal, nicht committen):

```bash
bash scripts/cml/probe_ranger_from_env.sh scripts/cml/triton-project.env.local frothkoetter
```

Typisches Muster in CDP: **Trino** (`triton-trino.dw-triton-cdp-env…` → öffentliche 32.x-Adressen, von CML erreichbar) und **Datalake-Knox/Ranger** (`triton-aw-dl-gateway.triton-c…` → oft **100.x**, nur im Environment-Netz). Dann funktionieren Trino-Jobs vom CML-Projekt, während `RANGER_GATEWAY_URL` vom gleichen Pod **TCP-timeout** liefert — kein URL-Tippfehler. Abhilfe: Netzwerk zu `100.x` freischalten, Ranger-Lookup vom Data-Hub-Node aus, oder UI-Fallbacks (Bindings/`DCS_RANGER_ROLES`).

`RANGER_GATEWAY_URL` in `triton-project.env.local` darf mit `/ranger/` enden; triton-ui hängt `/service` an.

---

## 6. Checkliste Lab

- [ ] Ranger-Rollen `natoNationality.*` / `natoClearanceLevel.*` angelegt  
- [ ] Benutzer A–D Rollen zugewiesen  
- [ ] Row Filter auf `lidar_simulation_metadata` aktiv  
- [ ] CML: `TRINO_USER` pro Demo gesetzt  
- [ ] `triton_ui_user_bindings.json` passt zu LDAP-Namen  
- [ ] triton-ui zeigt Nation/Clearance; LiDAR-Liste unterscheidet sich zwischen D und A  

Siehe auch: [`IMPLEMENTIERUNGSPLAN_DCS_LIDAR_E2E.md`](./IMPLEMENTIERUNGSPLAN_DCS_LIDAR_E2E.md) §6.