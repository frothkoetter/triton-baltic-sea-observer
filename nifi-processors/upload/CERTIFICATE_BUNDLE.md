# TLS CA in `upload/`

| File | Use |
|------|-----|
| **`cm-auto-global_cacerts.pem`** | Default **Certificate Path** on **PutOpenSearchVectorAzure** and **EmbedPutOpenSearchVector**. Shipped as [Let's Encrypt staging root](https://letsencrypt.org/certs/staging/letsencrypt-stg-root-x1.pem) for **TRITON Knox** HTTPS. |

## Replace for CSS master `:9200`

Copy the real CM bundle from the NiFi/CSS node over this file before sync:

```bash
# example — path varies by cluster layout
scp dfx-nifi-0:/opt/cloudera/AutoTLS/cm-auto-global_cacerts.pem \
  nifi-processors/upload/cm-auto-global_cacerts.pem
```

Redeploy the full `upload/` directory to NiFi Python extensions. Relative path `cm-auto-global_cacerts.pem` resolves next to `*.py` on the node (`/opt/nifi/nifi-current/python/extensions/`).

**PutOpenSearchVectorAzure 1.1.4+** also searches `/opt/cloudera/AutoTLS/` (and other CDP paths) when the default Certificate Path is used, so Knox HTTPS works even if only the `.py` was synced from the flow registry.