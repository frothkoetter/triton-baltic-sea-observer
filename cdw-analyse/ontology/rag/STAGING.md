# NATO PDF staging (S3 / CDP Object Store)

Einige öffentliche URLs sind von Cloud-Agent-VMs **nicht direkt ladbar** (`shipping.nato.int` → 403; `archives.nato.int` → HTML statt PDF). NiFi soll diese Dateien aus dem **gestageten Prefix** lesen.

## Prefix

Parameter `{#nato.rag.raw.s3.prefix}` — z. B. `s3a://YOUR-BUCKET/triton/rag/raw/`

## Dateien (nach manuellem Upload)

| `source_id` | Objekt-Key (unter Bucket-Root) | Original |
|-------------|--------------------------------|----------|
| `NATO:ATP-02.1` | `triton/rag/raw/NATO-ATP-02.1/ATP-02.1_EDB_V1_E.pdf` | [NCAGS ATP-02.1](https://shipping.nato.int/) |
| `NATO:MC362-1-EXTRACT` | `triton/rag/raw/NATO-MC362-1-EXTRACT/MC_0362_1_FINAL_EXTRACT_ENG.pdf` | NATO Archives (PDF lokal beschaffen) |
| `EU:Council-EUMSS-2023-st14280` | `triton/rag/raw/EU-Council-EUMSS-2023/st14280-en23.pdf` | [Council st14280-en23](https://www.consilium.europa.eu/) (oft 403) |
| `RUSI:maritime-MDA-brief` | `triton/rag/raw/RUSI-maritime-MDA/maritime-domain-awareness-policy-brief-web.pdf` | RUSI static (oft 403) |
| `NATO:MARCOM-at-a-glance-2025` | `triton/rag/raw/NATO-MARCOM/MARCOM_at-a-glance_20250724.pdf` | mc.nato.int (oft 403) |
| `NATO-PA:CMI-undersea-2023` | `triton/rag/raw/NATO-PA/CMI_FRIDBERTSSON_2023.pdf` | nato-pa.int download (oft 403) |
| `IFRI:baltic-challenges-2023` | `triton/rag/raw/IFRI/ifri_baev_russia_challenges_baltic_2023.pdf` | ifri.org (oft 403) |
| `IFRI:return-to-east-baltic-2024` | `triton/rag/raw/IFRI/ifri_return_to_the_east_2024.pdf` | ifri.org (oft 403) |
| `RAND:RR2779-baltic-resilience` | `triton/rag/raw/RAND/RAND_RR2779.pdf` | rand.org Bot-UA 403 |
| `CEPA:coming-storm-2015` | `triton/rag/raw/CEPA/2015-CEPA-The_Coming_Storm.pdf` | cepa.org Rate limit |
| `SIPRI:CESM-not-nato-lake-2025` | `triton/rag/raw/SIPRI-CESM/20250526_RM_03_MerBaltique.pdf` | defense.gouv.fr (HTML ohne Session) |

Optional auch direkt per Internet ladbar — gleicher Key-Pattern möglich:

| `NATO:AJP-3.10.2` | `triton/rag/raw/NATO-AJP-3.10.2/AJP_3_10_2_Ops_and_Deception_EdA-O.pdf` | UK Gov PDF |
| `UNCLOS` | `triton/rag/raw/UNCLOS/unclos_e.pdf` | UN PDF |

## Upload (Beispiel)

```bash
aws s3 cp ./ATP-02.1_EDB_V1_E.pdf \
  s3://YOUR-BUCKET/triton/rag/raw/NATO-ATP-02.1/ATP-02.1_EDB_V1_E.pdf
sha256sum ./ATP-02.1_EDB_V1_E.pdf
# → sha256 in sources.manifest.json eintragen
```

## NiFi

`RouteOnAttribute`: `fetch.s3_object_key` gesetzt → **GetCDPObjectStore** (kein InvokeHTTP).  
Nach erfolgreichem HTTP-Fetch von AJP/UNCLOS weiterhin **PutCDPObjectStore** unter gleichem Key-Schema (Provenance).

## Prüfen

```bash
python3 cdw-analyse/ontology/rag/validate_manifest.py
python3 cdw-analyse/ontology/rag/validate_source_urls.py
```