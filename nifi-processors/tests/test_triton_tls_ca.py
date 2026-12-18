import os
import tempfile
import unittest

from triton_tls_ca import (
    CA_PEM_BASENAME,
    discover_ca_certificate_path,
    resolve_ca_certificate_path,
    resolve_upload_relative_ca,
    upload_extensions_dir,
)


class TestResolveCa(unittest.TestCase):
    def test_explicit_path(self) -> None:
        with tempfile.NamedTemporaryFile(mode="w", suffix=".pem", delete=False) as f:
            f.write("-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n")
            path = f.name
        try:
            self.assertEqual(resolve_ca_certificate_path(path), path)
        finally:
            os.unlink(path)

    def test_env_fallback(self) -> None:
        with tempfile.NamedTemporaryFile(mode="w", suffix=".pem", delete=False) as f:
            f.write("-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n")
            path = f.name
        old = os.environ.get("CA_CERTIFICATE_PATH")
        try:
            os.environ["CA_CERTIFICATE_PATH"] = path
            self.assertEqual(resolve_ca_certificate_path(""), path)
        finally:
            if old is None:
                os.environ.pop("CA_CERTIFICATE_PATH", None)
            else:
                os.environ["CA_CERTIFICATE_PATH"] = old
            os.unlink(path)


    def test_discover_under_cloudera_tree(self) -> None:
        import shutil
        import tempfile

        root = tempfile.mkdtemp()
        try:
            sub = os.path.join(root, "AutoTLS")
            os.makedirs(sub)
            pem = os.path.join(sub, "cm-auto-global_cacerts.pem")
            with open(pem, "w", encoding="utf-8") as f:
                f.write("-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n")
            # Patch search to temp tree only for this test
            import triton_tls_ca as mod

            old_roots = mod.CA_SEARCH_ROOTS
            old_candidates = mod.NIFI_NODE_CA_CANDIDATES
            try:
                mod.CA_SEARCH_ROOTS = (root,)
                mod.NIFI_NODE_CA_CANDIDATES = ()
                self.assertEqual(discover_ca_certificate_path(), pem)
            finally:
                mod.CA_SEARCH_ROOTS = old_roots
                mod.NIFI_NODE_CA_CANDIDATES = old_candidates
        finally:
            shutil.rmtree(root)


    def test_resolve_upload_relative_ca_beside_extensions(self) -> None:
        import unittest.mock
        from pathlib import Path

        with tempfile.TemporaryDirectory() as root:
            pem = os.path.join(root, CA_PEM_BASENAME)
            with open(pem, "w", encoding="utf-8") as f:
                f.write("-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n")
            with unittest.mock.patch(
                "triton_tls_ca.upload_extensions_dir",
                return_value=Path(root),
            ):
                got = resolve_upload_relative_ca(CA_PEM_BASENAME)
            self.assertEqual(got, pem)


if __name__ == "__main__":
    unittest.main()