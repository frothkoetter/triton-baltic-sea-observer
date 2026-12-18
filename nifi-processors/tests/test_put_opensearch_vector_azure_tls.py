"""TLS / CA resolution for self-contained PutOpenSearchVectorAzure."""
from __future__ import annotations

import os
import shutil
import sys
import tempfile
import unittest
import unittest.mock
from pathlib import Path

UPLOAD = Path(__file__).resolve().parents[1] / "upload"
_PROCESSOR = UPLOAD / "PutOpenSearchVectorAzure.py"


def _load_processor_module():
    import importlib.util
    from unittest.mock import MagicMock

    for name in (
        "nifiapi",
        "nifiapi.flowfiletransform",
        "nifiapi.properties",
        "langchain",
        "langchain.vectorstores",
    ):
        sys.modules.setdefault(name, MagicMock())
    spec = importlib.util.spec_from_file_location("PutOpenSearchVectorAzure", _PROCESSOR)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


az = _load_processor_module()


class TestPutOpenSearchVectorAzureTls(unittest.TestCase):
    def test_https_requires_ca(self) -> None:
        with unittest.mock.patch.object(az, "_resolve_certificate_path", return_value=""):
            with self.assertRaises(RuntimeError) as ctx:
                az._opensearch_tls_params("https://knox.example/cdp-proxy-api", None, jvm=None)
            self.assertIn("CA_CERTIFICATE_PATH", str(ctx.exception))

    def test_https_uses_jvm_truststore_when_pem_missing(self) -> None:
        with tempfile.NamedTemporaryFile(mode="w", suffix=".pem", delete=False) as f:
            f.write("-----BEGIN CERTIFICATE-----\nJVM\n-----END CERTIFICATE-----\n")
            pem = f.name
        try:
            with unittest.mock.patch.object(az, "_resolve_certificate_path", return_value=pem):
                params = az._opensearch_tls_params("https://knox.example/", None, jvm=object())
            self.assertEqual(params["ca_certs"], pem)
        finally:
            os.unlink(pem)

    def test_https_with_ca_sets_verify(self) -> None:
        with tempfile.NamedTemporaryFile(mode="w", suffix=".pem", delete=False) as f:
            f.write("-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n")
            pem = f.name
        try:
            with unittest.mock.patch.object(az, "_resolve_certificate_path", return_value=pem):
                params = az._opensearch_tls_params("https://knox.example/", "cm-auto-global_cacerts.pem")
            self.assertEqual(params["ca_certs"], pem)
            self.assertTrue(params["verify_certs"])
        finally:
            os.unlink(pem)

    def test_keytool_export_writes_pem(self) -> None:
        fake_out = "Keystore type: JKS\n-----BEGIN CERTIFICATE-----\nQUJD\n-----END CERTIFICATE-----\n"
        with tempfile.NamedTemporaryFile(delete=False) as jks:
            jks_path = jks.name
        try:
            with unittest.mock.patch.object(az.shutil, "which", return_value="/usr/bin/keytool"), unittest.mock.patch.object(
                az.subprocess,
                "run",
                return_value=unittest.mock.Mock(returncode=0, stdout=fake_out, stderr=""),
            ):
                got = az._export_truststore_keytool(jks_path, "secret")
            self.assertTrue(got and az._usable_pem(got))
            if got:
                os.unlink(got)
        finally:
            os.unlink(jks_path)

    def test_merge_includes_jvm_and_bundled_cas(self) -> None:
        ext = tempfile.mkdtemp()
        bundled = os.path.join(ext, az._CA_PEM_BASENAME)
        with open(bundled, "w", encoding="utf-8") as f:
            f.write("-----BEGIN CERTIFICATE-----\nBUNDLED\n-----END CERTIFICATE-----\n")
        jvm_pem = tempfile.mkstemp(suffix=".pem")[1]
        with open(jvm_pem, "w", encoding="utf-8") as f:
            f.write("-----BEGIN CERTIFICATE-----\nJVMTRUST\n-----END CERTIFICATE-----\n")
        try:
            az._MERGED_CA_PEM_CACHE = ("", "")
            with unittest.mock.patch.object(az, "_EXT_DIR", Path(ext)), unittest.mock.patch.object(
                az, "_discover_ca_certificate_path", return_value=""
            ), unittest.mock.patch.object(az, "_jvm_truststore_ca_path", return_value=jvm_pem):
                got = az._resolve_certificate_path(az._CA_PEM_BASENAME, jvm=object())
            self.assertNotEqual(got, bundled)
            merged = Path(got).read_text(encoding="utf-8")
            self.assertIn("JVMTRUST", merged)
            self.assertIn("BUNDLED", merged)
            if got != jvm_pem and os.path.isfile(got):
                os.unlink(got)
        finally:
            os.unlink(jvm_pem)
            os.unlink(bundled)
            os.rmdir(ext)

    def test_discover_prefers_cloudera_autotls_when_default(self) -> None:
        root = tempfile.mkdtemp()
        try:
            sub = os.path.join(root, "AutoTLS")
            os.makedirs(sub)
            cluster_pem = os.path.join(sub, az._CA_PEM_BASENAME)
            with open(cluster_pem, "w", encoding="utf-8") as f:
                f.write("-----BEGIN CERTIFICATE-----\nCLUSTER\n-----END CERTIFICATE-----\n")
            ext = tempfile.mkdtemp()
            bundled = os.path.join(ext, az._CA_PEM_BASENAME)
            with open(bundled, "w", encoding="utf-8") as f:
                f.write("-----BEGIN CERTIFICATE-----\nBUNDLED\n-----END CERTIFICATE-----\n")
            old_candidates = az._NODE_CA_CANDIDATES
            old_roots = az._CA_SEARCH_ROOTS
            try:
                az._NODE_CA_CANDIDATES = (cluster_pem,)
                az._CA_SEARCH_ROOTS = ()
                with unittest.mock.patch.object(az, "_EXT_DIR", Path(ext)), unittest.mock.patch.object(
                    az, "_jvm_truststore_ca_path", return_value=""
                ):
                    az._MERGED_CA_PEM_CACHE = ("", "")
                    got = az._resolve_certificate_path(az._CA_PEM_BASENAME, jvm=None)
                if got == cluster_pem:
                    self.assertEqual(got, cluster_pem)
                else:
                    self.assertIn("CLUSTER", Path(got).read_text(encoding="utf-8"))
                    os.unlink(got)
            finally:
                az._NODE_CA_CANDIDATES = old_candidates
                az._CA_SEARCH_ROOTS = old_roots
            shutil.rmtree(ext)
        finally:
            shutil.rmtree(root)


if __name__ == "__main__":
    unittest.main()