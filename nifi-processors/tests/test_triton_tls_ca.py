import os
import tempfile
import unittest

from triton_tls_ca import resolve_ca_certificate_path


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


if __name__ == "__main__":
    unittest.main()