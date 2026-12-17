# Regression tests (not for NiFi upload)

From repository root:

```bash
cd nifi-processors
PYTHONPATH=upload:tests python3 -m unittest discover -s tests -p 'test_*.py' -v
PYTHONPATH=upload:tests python3 tests/test_baltic_ship_routing.py
```

`baltic_coast_pins.py` lives here; it is only used by tests, not by runtime processors.

## Live EmbedPut regression (CSS :9200 + Kerberos)

Not run in CI. From `nifi-processors` on VPN / NiFi node / CDSW:

```bash
export EMBEDPUT_LIVE_REGRESSION=1
export KRB5_PRINCIPAL='workload@REALM'
export KRB5_PASSWORD='…'
export OPENSEARCH_HOST='https://triton-css-master0…:9200'
export OPENSEARCH_INDEX='triton-rag-3072'
PYTHONPATH=upload:tests python3 -m unittest tests.test_embedput_live_regression -v
```

Or: `PYTHONPATH=upload python3 scripts/embedput_live_regression.py`

## Kerberos live matrix (classloader + login path)

Unit tests (CI): `tests.test_kerberos_live_matrix`

On **NiFi**: deploy `EmbedPutKerberosLiveTest` (see `EMBED_PUT_OPENSEARCH_VECTOR.md`). On CDSW:

```bash
export KRB5_PRINCIPAL='…' KRB5_PASSWORD='…'
export OPENSEARCH_HOST='https://triton-css-master0…:9200'
export OPENSEARCH_INDEX='triton-rag-3072'
PYTHONPATH=upload python3 scripts/embedput_kerberos_live_matrix.py
```
