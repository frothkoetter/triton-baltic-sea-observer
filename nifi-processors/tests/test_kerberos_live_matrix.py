import json
import unittest
from unittest.mock import MagicMock, patch

from triton_kerberos_live_matrix import (
    probe_host_kinit,
    run_embedput_kerberos_live_matrix,
)


class TestKerberosLiveMatrix(unittest.TestCase):
    def test_host_only_matrix_requires_jvm_for_full_ok(self) -> None:
        with patch(
            "triton_kerberos_live_matrix.probe_host_kinit",
            return_value={"ok": True, "klist": "ok"},
        ):
            report = run_embedput_kerberos_live_matrix(
                jvm=None,
                principal="u@R",
                password="p",
                http_host="https://m:9200",
                index="idx",
            )
        self.assertFalse(report["ok"])
        self.assertTrue(report.get("host_kinit_ok"))
        self.assertIn("JvmHolder", report.get("error", ""))

    def test_full_matrix_login_failure(self) -> None:
        jvm = MagicMock()
        with patch(
            "triton_kerberos_live_matrix.probe_jvm_classloader",
            return_value={"x": "visible"},
        ):
            with patch(
                "triton_kerberos_live_matrix.probe_kerberos_login",
                return_value={"ok": False, "error": "login boom"},
            ):
                report = run_embedput_kerberos_live_matrix(
                    jvm=jvm,
                    principal="u@R",
                    password="p",
                    http_host="https://m:9200",
                    index="idx",
                    run_host_kinit=False,
                )
        self.assertFalse(report["ok"])
        self.assertEqual(report["error"], "login boom")

    def test_probe_host_kinit_success(self) -> None:
        with patch("triton_kerberos_live_matrix.shutil.which", return_value="/usr/bin/kinit"):
            with patch("triton_kerberos_live_matrix.subprocess.run") as run:
                run.side_effect = [
                    MagicMock(returncode=0, stdout=b"", stderr=b""),
                    MagicMock(returncode=0, stdout=b"krbtgt", stderr=b""),
                ]
                got = probe_host_kinit("u@R", "pwd", None)
        self.assertTrue(got["ok"])


if __name__ == "__main__":
    unittest.main()