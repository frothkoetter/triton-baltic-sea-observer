import unittest
import unittest.mock
from types import SimpleNamespace
from unittest.mock import MagicMock

from triton_nifi_kerberos import (
    login_kerberos_user,
    parse_kerberos_service_hint,
    resolve_kerberos_controller_service,
    service_from_id,
    sole_enabled_kerberos_service,
)


class TestTritonNiFiKerberos(unittest.TestCase):
    def test_login_kerberos_principal_password(self) -> None:
        jvm = MagicMock()
        krb_user = MagicMock()
        kpu_class = MagicMock()
        string_cls = MagicMock()
        ctor = MagicMock()
        ctor.newInstance.return_value = krb_user
        kpu_class.getConstructor.return_value = ctor

        with unittest.mock.patch(
            "triton_nifi_kerberos.jvm_load_class",
            side_effect=[kpu_class, string_cls],
        ):
            from triton_nifi_kerberos import login_kerberos_principal_password

            out = login_kerberos_principal_password(
                jvm, "frothkoetter@REALM", "secret"
            )
        self.assertIs(out, krb_user)
        krb_user.login.assert_called_once()

    def test_normalize_kerberos_password_strips_trailing_newline(self) -> None:
        from triton_nifi_kerberos import normalize_kerberos_password

        self.assertEqual(normalize_kerberos_password("abc\n"), "abc")
        self.assertEqual(normalize_kerberos_password("a b "), "a b ")

    def test_principal_password_empty_password_raises(self) -> None:
        from triton_nifi_kerberos import login_kerberos_principal_password

        with self.assertRaises(RuntimeError) as ctx:
            login_kerberos_principal_password(MagicMock(), "u@R", "\n")
        self.assertIn("empty", str(ctx.exception).lower())

    def test_jaas_login_composite_error_lists_all_paths(self) -> None:
        jvm = MagicMock()
        with unittest.mock.patch(
            "triton_nifi_kerberos._login_kerberos_kinit_ticket_cache",
            side_effect=RuntimeError("kinit-cache: kinit failed: Cryptosystem"),
        ):
            with unittest.mock.patch(
                "triton_nifi_kerberos._nifi_jaas_configuration",
                side_effect=RuntimeError("ConfigurationUtil: JVM class not visible"),
            ):
                with unittest.mock.patch(
                    "triton_nifi_kerberos._login_kerberos_jaas_with_temp_conf",
                    side_effect=RuntimeError("jaas-callback: Py4J Python Proxy"),
                ):
                    from triton_nifi_kerberos import login_kerberos_jaas_password

                    with self.assertRaises(RuntimeError) as ctx:
                        login_kerberos_jaas_password(jvm, "u@R", "pwd")
        msg = str(ctx.exception)
        self.assertIn("kinit-cache:", msg)
        self.assertIn("ConfigurationUtil:", msg)
        self.assertIn("jaas-callback:", msg)

    def test_jaas_login_prefers_kinit_ticket_cache(self) -> None:
        jvm = MagicMock()
        jaas_session = MagicMock()
        with unittest.mock.patch(
            "triton_nifi_kerberos._login_kerberos_kinit_ticket_cache",
            return_value=jaas_session,
        ) as kinit_login:
            from triton_nifi_kerberos import login_kerberos_jaas_password

            out = login_kerberos_jaas_password(jvm, "user@REALM", "secret")
        self.assertIs(out, jaas_session)
        kinit_login.assert_called_once_with(jvm, "user@REALM", "secret")

    def test_principal_password_jaas_fallback(self) -> None:
        jaas_user = MagicMock()
        with unittest.mock.patch(
            "triton_nifi_kerberos.jvm_load_class",
            side_effect=RuntimeError(
                "JVM class not visible: org.apache.nifi.security.krb.KerberosPasswordUser"
            ),
        ):
            with unittest.mock.patch(
                "triton_nifi_kerberos.login_kerberos_jaas_password",
                return_value=jaas_user,
            ) as jaas_login:
                from triton_nifi_kerberos import login_kerberos_principal_password

                out = login_kerberos_principal_password(
                    MagicMock(), "user@REALM", "secret"
                )
        self.assertIs(out, jaas_user)
        jaas_login.assert_called_once_with(unittest.mock.ANY, "user@REALM", "secret")

    def test_parse_kerberos_hint_uuid_vs_name(self):
        uid = "5255aa74-0000-4000-8000-000000000001"
        got_id, got_name = parse_kerberos_service_hint(uid)
        self.assertEqual(got_id, uid)
        self.assertIsNone(got_name)
        got_id, got_name = parse_kerberos_service_hint("CDP Workload User Kerberos")
        self.assertIsNone(got_id)
        self.assertEqual(got_name, "CDP Workload User Kerberos")

    def test_resolve_from_hint_name(self):
        krb_prop = MagicMock(isSet=lambda: False)
        hint_prop = MagicMock(getValue=lambda: "my-kerberos-cs")
        context = MagicMock()
        context.getProperty.side_effect = lambda d: (
            krb_prop
            if d.name == "Kerberos User Service"
            else hint_prop
            if d.name == "Kerberos User Service Hint"
            else MagicMock(getValue=lambda: "")
        )
        empty_it = MagicMock()
        empty_it.hasNext.return_value = False
        empty_set = MagicMock()
        empty_set.iterator.return_value = empty_it
        lookup = MagicMock()
        lookup.getControllerServiceIdentifiers.return_value = empty_set
        context.getControllerServiceLookup.return_value = lookup
        jvm = MagicMock()

        class _D:
            name = "Kerberos User Service"

        class _H:
            name = "Kerberos User Service Hint"

        with self.assertRaises(RuntimeError) as ctx:
            resolve_kerberos_controller_service(
                context,
                krb_descriptor=_D(),
                krb_hint_descriptor=_H(),
                jvm=jvm,
                allow_singleton=False,
            )
        self.assertIn("my-kerberos-cs", str(ctx.exception))

    def test_resolve_from_cs_property(self):
        svc = object()
        krb_prop = MagicMock(isSet=lambda: True)
        krb_prop.asControllerService.return_value = svc
        hint_prop = MagicMock(getValue=lambda: "")
        context = MagicMock()

        def get_prop(d):
            if d.name == "Kerberos User Service":
                return krb_prop
            return hint_prop

        context.getProperty.side_effect = get_prop

        class _D:
            name = "Kerberos User Service"

        class _H:
            name = "Kerberos User Service Hint"

        got = resolve_kerberos_controller_service(
            context,
            krb_descriptor=_D(),
            krb_hint_descriptor=_H(),
            jvm=None,
        )
        self.assertIs(got, svc)

    def test_resolve_from_id(self):
        krb_prop = MagicMock(isSet=lambda: False)
        hint_prop = MagicMock(getValue=lambda: "5255aa74-0000-4000-8000-000000000001")
        context = MagicMock()
        context.getProperty.side_effect = lambda d: (
            krb_prop
            if d.name == "Kerberos User Service"
            else hint_prop
            if d.name == "Kerberos User Service Hint"
            else MagicMock(getValue=lambda: "")
        )
        context.getControllerServiceLookup.return_value = MagicMock()

        node = MagicMock()
        inner = object()
        node.getService.return_value = inner
        lookup = context.getControllerServiceLookup.return_value
        lookup.getControllerService.return_value = node

        class _D:
            name = "Kerberos User Service"

        class _H:
            name = "Kerberos User Service Hint"

        got = resolve_kerberos_controller_service(
            context,
            krb_descriptor=_D(),
            krb_hint_descriptor=_H(),
            jvm=None,
            allow_singleton=False,
        )
        self.assertIs(got, inner)

    def test_resolve_hint_uuid_without_lookup_returns_none(self):
        krb_prop = MagicMock(isSet=lambda: False)
        hint_prop = MagicMock(
            getValue=lambda: "5255aa74-60f5-3bde-b31d-710564d2a77e"
        )
        context = MagicMock()
        context.getProperty.side_effect = lambda d: (
            krb_prop
            if d.name == "Kerberos User Service"
            else hint_prop
            if d.name == "Kerberos User Service Hint"
            else MagicMock(getValue=lambda: "")
        )
        context.getControllerServiceLookup.return_value = None

        class _D:
            name = "Kerberos User Service"

        class _H:
            name = "Kerberos User Service Hint"

        got = resolve_kerberos_controller_service(
            context,
            krb_descriptor=_D(),
            krb_hint_descriptor=_H(),
            jvm=MagicMock(),
            allow_singleton=False,
        )
        self.assertIsNone(got)

    def test_login_kerberos_user(self):
        krb_user = MagicMock()
        svc = MagicMock()
        svc.createKerberosUser.return_value = krb_user
        self.assertIs(login_kerberos_user(svc), krb_user)
        krb_user.login.assert_called_once()

    def test_sole_enabled_kerberos_iterates_java_set(self):
        sid = "5255aa74-0000-4000-8000-000000000099"
        it = MagicMock()
        it.hasNext.side_effect = [True, False]
        it.next.return_value = sid
        java_set = MagicMock()
        java_set.iterator.return_value = it
        lookup = MagicMock()
        lookup.getControllerServiceIdentifiers.return_value = java_set
        lookup.getControllerService.return_value = MagicMock(
            getState=lambda: SimpleNamespace(name="ENABLED"),
            getService=lambda: object(),
        )
        jvm = MagicMock()
        got = sole_enabled_kerberos_service(lookup, jvm)
        self.assertIsNotNone(got)

    def test_service_from_id_missing(self):
        lookup = MagicMock()
        lookup.getControllerService.return_value = None
        with self.assertRaises(RuntimeError):
            service_from_id(lookup, "deadbeef-dead-beef-dead-beefdeadbeef", None)


if __name__ == "__main__":
    unittest.main()