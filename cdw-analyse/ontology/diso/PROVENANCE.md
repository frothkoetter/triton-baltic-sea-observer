# DISO / JC3IEDM in Triton

## Source

| Item | Value |
|------|--------|
| Distribution | [DISO — Defence, Intelligence and Security Ontologies](https://doi.org/10.5281/zenodo.20059506) (Zenodo) |
| Archive | `diso-main-data-v1.1.0.zip` → nested `diso-compact/diso-compact.zip` |
| File used | `information-exchange/JC3IEDM.owl` (JC3IEDM 3.0, VIStology OWL export) |
| Cluster | DISO `information_exchange` |
| STANAG | NATO STANAG 5525 (JC3IEDM C2 information exchange) |

## License

JC3IEDM.owl is **CC BY-NC 3.0** (VIStology / DISO bundle). Triton indexes and maps classes for **non-commercial** demo, training, and interoperability research in line with the showcase licence. Do not use the raw ontology in commercial products without a separate licence review.

## Regenerate index

```bash
python3 cdw-analyse/ontology/build_jc3iedm_index.py
python3 cdw-analyse/ontology/build_triton_defense_graph.py
```

## Vendor downloads

Large Zenodo archives are **not** committed. To re-fetch:

```bash
curl -fsSL -o /tmp/diso-main-data.zip \\
  'https://zenodo.org/api/records/20760510/files/diso-main-data-v1.1.0.zip/content'
```