"""Kerberos env helpers (no kinit)."""
import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from kerberos_ticket import (
    _canonical_workload_principal,
    _principal_and_password,
    _ticket_matches_principal,
    opensearch_uses_kerberos_host,
)


class KerberosTicketEnvTest(unittest.TestCase):
    def test_opensearch_uses_kerberos_host(self):
        prev = {k: os.environ.get(k) for k in os.environ if k.startswith("OPENSEARCH")}
        try:
            for k in list(prev):
                if k.startswith("OPENSEARCH"):
                    os.environ.pop(k, None)
            os.environ["OPENSEARCH_HOST"] = "css-master0.example"
            self.assertTrue(opensearch_uses_kerberos_host())
            os.environ["OPENSEARCH_AUTH"] = "basic"
            self.assertFalse(opensearch_uses_kerberos_host())
        finally:
            for k in list(os.environ):
                if k.startswith("OPENSEARCH"):
                    os.environ.pop(k, None)
            for k, v in prev.items():
                if v is not None:
                    os.environ[k] = v

    def test_principal_from_kerberos_env(self):
        prev = {
            k: os.environ.get(k)
            for k in (
                "KERBEROS_PRINCIPAL",
                "KERBEROS_PASSWORD",
                "TRINO_USER",
                "TRINO_PASSWORD",
            )
        }
        try:
            os.environ["KERBEROS_PRINCIPAL"] = "user@REALM"
            os.environ["KERBEROS_PASSWORD"] = "secret"
            os.environ["TRINO_USER"] = "other@REALM"
            self.assertEqual(_principal_and_password(), ("user@REALM", "secret"))
        finally:
            for k in prev:
                os.environ.pop(k, None)
            for k, v in prev.items():
                if v is not None:
                    os.environ[k] = v

    def test_ticket_matches_workload_principal(self):
        self.assertTrue(
            _ticket_matches_principal(
                "frothkoetter@SE-SANDB.A465-9Q4K.CLOUDERA.SITE",
                "frothkoetter@SE-SANDB.A465-9Q4K.CLOUDERA.SITE",
            )
        )
        self.assertFalse(
            _ticket_matches_principal(
                "frothkoetter/7cf5e0e9.mlx.cloudera.site@SE-SANDB.A465-9Q4K.CLOUDERA.SITE",
                "frothkoetter@SE-SANDB.A465-9Q4K.CLOUDERA.SITE",
            )
        )

    def test_enterprise_principal_from_kinit_e(self):
        realm = "SE-SANDB.A465-9Q4K.CLOUDERA.SITE"
        desired = f"frothkoetter@{realm}"
        ticket = f"frothkoetter\\@{realm}@{realm}"
        self.assertEqual(_canonical_workload_principal(ticket), desired)
        self.assertTrue(_ticket_matches_principal(ticket, desired))


if __name__ == "__main__":
    unittest.main()