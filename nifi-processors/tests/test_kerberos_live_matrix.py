import json
import unittest
from unittest.mock import MagicMock, patch

from triton_kerberos_live_matrix import (
    embedput_login_blockers,
    probe_host_kinit,
    run_embedput_kerberos_live_matrix,
    summarize_classloader,
)

USER_STYLE_ERROR = (
    "JAAS Kerberos login failed — CDP Workload User/Password, kinit on NiFi pod, krb5. "
    "kinit-cache: kinit failed: kinit: Pre-authentication failed: Cryptosystem internal error "
    "while getting initial credentials | ConfigurationUtil: JVM class not visible to Python processor: "
    "org.apache.nifi.security.krb.ConfigurationUtil | jaas-callback: Py4JException: Python Proxy"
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

    def test_full_matrix_login_failure_with_blockers(self) -> None:
        jvm = MagicMock()
        cl = {
            "org.apache.nifi.security.krb.ConfigurationUtil": "MISSING: ConfigurationUtil",
            "org.apache.nifi.security.krb.KerberosPasswordUser": "MISSING: KPU",
            "com.sun.security.auth.module.Krb5LoginModule": "visible",
        }
        paths = {
            "credential": {
                "principal_set": True,
                "principal_has_realm": True,
                "password_len": 8,
                "password_empty": False,
            },
            "kinit": "kinit failed: Cryptosystem internal error",
            "configuration_util": "JVM class not visible ConfigurationUtil",
            "jaas_callback": "Py4JException: Python Proxy",
        }
        with patch(
            "triton_kerberos_live_matrix.probe_jvm_classloader",
            return_value=cl,
        ):
            with patch(
                "triton_kerberos_live_matrix.probe_krb5_environment",
                return_value={"KRB5_CONFIG": "/etc/krb5.conf"},
            ):
                with patch(
                    "triton_kerberos_live_matrix.diagnose_kerberos_login_paths",
                    return_value=paths,
                ):
                    with patch(
                        "triton_kerberos_live_matrix.probe_kerberos_login",
                        return_value={"ok": False, "error": USER_STYLE_ERROR, "paths": paths},
                    ):
                        report = run_embedput_kerberos_live_matrix(
                            jvm=jvm,
                            principal="user/instance@REALM",
                            password="secret",
                            http_host="https://m:9200",
                            index="idx",
                            run_host_kinit=False,
                        )
        self.assertFalse(report["ok"])
        self.assertIn("blockers", report)
        joined = " ".join(report["blockers"])
        self.assertIn("ConfigurationUtil", joined)
        self.assertIn("kinit_preauth_failed", joined)
        self.assertIn("jaas_py4j_callback_broken", joined)

    def test_blockers_match_user_rag_error_pattern(self) -> None:
        blockers = embedput_login_blockers(
            classloader={
                "org.apache.nifi.security.krb.ConfigurationUtil": (
                    "MISSING: JVM class not visible"
                ),
                "com.sun.security.auth.module.Krb5LoginModule": "visible",
            },
            host_kinit={"ok": False, "error": "Pre-authentication failed: Cryptosystem"},
            login_paths={
                "credential": {
                    "principal_set": True,
                    "principal_has_realm": True,
                    "password_len": 10,
                    "password_empty": False,
                },
                "kinit": "kinit failed: Cryptosystem internal error",
                "jaas_callback": "Py4JException: Python Proxy",
            },
            login_error=USER_STYLE_ERROR,
        )
        self.assertTrue(any("kinit_preauth" in b for b in blockers))
        self.assertTrue(any("ConfigurationUtil" in b for b in blockers))
        self.assertTrue(any("py4j" in b.lower() for b in blockers))

    def test_classloader_summary_optional_nifi_classes(self) -> None:
        probe = {
            "com.sun.security.auth.module.Krb5LoginModule": "visible",
            "org.apache.nifi.security.krb.ConfigurationUtil": "MISSING: x",
        }
        summary = summarize_classloader(probe)
        self.assertTrue(summary["ok"])
        self.assertIn("ConfigurationUtil", summary["missing"][0])

    def test_probe_host_kinit_success(self) -> None:
        with patch("triton_kerberos_live_matrix.shutil.which", return_value="/usr/bin/kinit"):
            with patch("triton_kerberos_live_matrix.subprocess.run") as run:
                run.side_effect = [
                    MagicMock(returncode=0, stdout=b"", stderr=b""),
                    MagicMock(returncode=0, stdout=b"krbtgt", stderr=b""),
                ]
                got = probe_host_kinit("u@R", "pwd", None)
        self.assertTrue(got["ok"])

    def test_matrix_json_serializable(self) -> None:
        with patch(
            "triton_kerberos_live_matrix.probe_host_kinit",
            return_value={"ok": False, "error": "fail"},
        ):
            report = run_embedput_kerberos_live_matrix(
                jvm=None,
                principal="u@R",
                password="p",
                http_host="https://m:9200",
                index="idx",
            )
        json.dumps(report)


if __name__ == "__main__":
    unittest.main()