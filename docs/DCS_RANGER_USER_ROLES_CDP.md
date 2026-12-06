# Ranger-Benutzerrollen in CDP (UI & CLI) — LiDAR DCS Pilot

**Agent / MCP (empfohlen für Lab-Automation):** [`DCS_MCP_RANGER_ATLAS.md`](./DCS_MCP_RANGER_ATLAS.md) — [ranger-mcp-server](https://github.com/frothkoetter/ranger-mcp-server) + [data-marketplace-mcp-server](https://github.com/frothkoetter/data-marketplace-mcp-server) (Atlas REST).

Dieses Dokument beschreibt, wie **Demo-Personas A–D** (`natoNationality.*`, `natoClearanceLevel.*`) in **Apache Ranger** angelegt und Benutzern zugewiesen werden, sodass **Trino Row-Level Filter** auf `iceberg.defense.lidar_simulation_metadata` greifen. Die **triton-ui** zeigt dieselbe Identität im Header/Footer (siehe `TRINO_USER` + Bindings).

Referenz-Rollen: [`cdw-analyse/ranger/lidar_demo_roles.json`](../cdw-analyse/ranger/lidar_demo_roles.json)  
Trino-User → Persona: [`cdw-analyse/ranger/triton_ui_user_bindings.json`](../cdw-analyse/ranger/triton_ui_user_bindings.json)

---

## 1. Zielbild

| Komponente | Was passiert |
| :---- | :---- |
| **IdP / LDAP** | Benutzer `deu_analyst`, `swe_observer`, … mit Passwort für Trino |
| **Ranger** | Rollen `natoNationality.DEU` + `natoClearanceLevel.3` → Attribute `natoNationality`, `natoClearanceLevel` in der Trino-Session |
| **Ranger Policy** | Row-Filter aus [`dcs_lidar_rls_policy.sql`](../cdw-analyse/sql/dcs_lidar_rls_policy.sql) auf `cm_trino` |
| **CML Application (triton-ui)** | Trino **Impersonation**: JDBC-Auth (`TRINO_USER`) ≠ Session-User (`REMOTE-USER` vom CML-Proxy); DCS/Ranger-Lookup auf Session-User |
| **triton-ui** | Anzeige **Nation · Clearance** (aus Bindings oder `DCS_NATO_*`) |

**Wichtig:** Ranger wertet nur die Identität aus, mit der **Trino** verbunden ist. Die UI-Anzeige ist eine **Lab-Hilfe** — sie ersetzt keinen Ranger-Check.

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
| `natoNationality.DEU` | `natoNationality` → `DEU` |
| `natoNationality.SWE` | `natoNationality` → `SWE` |
| `natoNationality.POL` | `natoNationality` → `POL` |
| `natoClearanceLevel.2` | `natoClearanceLevel` → `2` |
| `natoClearanceLevel.3` | `natoClearanceLevel` → `3` |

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
3. Expression aus [`cdw-analyse/sql/dcs_lidar_rls_policy.sql`](../cdw-analyse/sql/dcs_lidar_rls_policy.sql) einfügen (Platzhalter `${{USER.natoNationality}}`, `${{USER.natoClearanceLevel}}`).
4. Policy den Analysten-Gruppen / Nutzern zuweisen, die Trino nutzen.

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
| `TRINO_USER` / `TRINO_PASSWORD` | JDBC-Principal mit Impersonationsrecht (nicht die MLS-Identität) |
| `TRINO_IMPERSONATION` | `true` — Session-User aus `REMOTE-USER` (CML Transparent Auth), nicht aus `TRINO_USER` |
| `TRINO_SESSION_USER` | *(Lab ohne CML-Header)* fester impersonierter User, z. B. `deu_analyst` |
| `DCS_NATO_NATIONALITY` | *(optional)* UI-Override, z. B. `DEU` |
| `DCS_NATO_CLEARANCE_LEVEL` | *(optional)* UI-Override, z. B. `3` |
| `DCS_PERSONA_LABEL` | *(optional)* Anzeige-Text |

**CML** setzt pro Browser-Request `REMOTE-USER=<workload-user>` — das ist der Ranger-/Trino-`current_user` für DCS.

Ohne `DCS_*`: UI liest **`triton_ui_user_bindings.json`** anhand des **Session-Users** (nicht des JDBC-Auth-Users).

### 4.2 CDP Control Plane API (IAM) vs. Ranger (MLS-Attribute)

| Quelle | API | Liefert für DCS |
| :---- | :---- | :---- |
| **CDP IAM** | `POST https://iamapi.<region>.altus.cloudera.com/iam/getUser` mit signiertem Request (`CDP_ACCESS_KEY_ID` + `CDP_PRIVATE_KEY`) | E-Mail, `workloadUsername`, Status — **keine** `natoNationality` / `natoClearanceLevel` |
| **CDP IAM** | `POST /iam/listGroupsForUser` | CDP-Gruppen (CRNs); optional `POST /iam/listGroups` für Namen |
| **Ranger (Data Hub)** | `GET …/ranger/service/public/v2/api/roles/user/{workloadUser}` (Knox: `RANGER_GATEWAY_URL`, Basic Auth `RANGER_USER` / `RANGER_PASS`) | Rollen `natoNationality.DEU`, `natoClearanceLevel.3` → wirksame MLS-Attribute in Trino |

Ohne Body bei `getUser` gilt der User der **Access Keys**. Für einen anderen Control-Plane-User: `{"userId":"<id oder CRN>"}` (Admin-Key) oder auf der Application `DCS_CDP_USER_ID` setzen.

Signing-Spezifikation: [CDP Request Signing V1](https://cloudera.github.io/cdp-dev-docs/api-docs/swagger/request_signing.html). Bequem zum Testen: `cdpcurl --profile … -X POST -d '{}' https://iamapi.us-west-1.altus.cloudera.com/iam/getUser`.

### 4.3 triton-ui API & Umgebungsvariablen

| Variable | Zweck |
| :---- | :---- |
| `RANGER_GATEWAY_URL` | Knox-Ranger-Basis, z. B. `https://<host>/<topology>/cdp-proxy-api/ranger/service` |
| `RANGER_USER` / `RANGER_PASS` | Ranger-Admin oder lesender Service-User für Rollen-Lookup |
| `DCS_RANGER_USER` | *(optional)* Ranger-Lookup-User (Default: impersonierter Session-User / `REMOTE-USER`) |
| `CDP_ACCESS_KEY_ID` / `CDP_PRIVATE_KEY` | IAM-API (Control Plane) |
| `CDP_REGION` | *(optional)* Default `us-west-1` → `iamapi.<region>.altus.cloudera.com` |
| `DCS_CDP_USER_ID` | *(optional)* `getUser` / `listGroupsForUser` für festen User statt Key-Inhaber |

HTTP:

- `GET /api/health` → Objekt `dcs` (schneller Kontext: Env → Bindings)
- `GET /api/dcs/context` → wie `dcs` in health
- `GET /api/dcs/identity` → **voller Screen**: Ranger-API, IAM, Schichten, wirksame Nation/Clearance (`?refresh=1` umgeht 60s-Cache)

### 4.4 Anzeige in der UI

- **Header:** Badge `DCS DEU · Clr 3 · GEHEIM` (Klick → `#dcs` Info-Screen)
- **Seite `#dcs`:** Meine DCS-Rollen & Security Context (API-Status, CDP IAM, Ranger-Schichten)
- **Footer:** Trino-User + Ranger-Rollen (kurz)
- **LiDAR-Seite:** Hinweis, welche MLS-Zeilen für diese Identität erwartet werden

---

## 5. Checkliste Lab

- [ ] Ranger-Rollen `natoNationality.*` / `natoClearanceLevel.*` angelegt  
- [ ] Benutzer A–D Rollen zugewiesen  
- [ ] Row Filter auf `lidar_simulation_metadata` aktiv  
- [ ] CML: `TRINO_USER` pro Demo gesetzt  
- [ ] `triton_ui_user_bindings.json` passt zu LDAP-Namen  
- [ ] triton-ui zeigt Nation/Clearance; LiDAR-Liste unterscheidet sich zwischen D und A  

Siehe auch: [`IMPLEMENTIERUNGSPLAN_DCS_LIDAR_E2E.md`](./IMPLEMENTIERUNGSPLAN_DCS_LIDAR_E2E.md) §6.