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

    def test_kerberos_credential_diagnostics_no_secrets(self) -> None:
        from triton_nifi_kerberos import kerberos_credential_diagnostics

        d = kerberos_credential_diagnostics("u/instance@R", "secret\n")
        self.assertEqual(d["rag.kerberos.password.len"], "6")
        self.assertEqual(d["rag.kerberos.principal.has_at"], "true")
        self.assertNotIn("secret", str(d.values()))

    def test_normalize_kerberos_password_strips_trailing_whitespace(self) -> None:
        from triton_nifi_kerberos import normalize_kerberos_password

        self.assertEqual(normalize_kerberos_password("abc\n"), "abc")
        self.assertEqual(normalize_kerberos_password("a b "), "a b")
        self.assertEqual(normalize_kerberos_password("  x\t"), "x")

    def test_principal_password_empty_password_raises(self) -> None:
        from triton_nifi_kerberos import login_kerberos_principal_password

        with self.assertRaises(RuntimeError) as ctx:
            login_kerberos_principal_password(MagicMock(), "u@R", "\n")
        self.assertIn("empty", str(ctx.exception).lower())

    def test_jaas_login_kinit_only_no_py4j_callback_fallback(self) -> None:
        jvm = MagicMock()
        with unittest.mock.patch(
            "triton_nifi_kerberos._login_kerberos_kinit_ticket_cache",
            side_effect=RuntimeError("kinit failed: Cryptosystem"),
        ):
            from triton_nifi_kerberos import login_kerberos_jaas_password

            with self.assertRaises(RuntimeError) as ctx:
                login_kerberos_jaas_password(jvm, "u@R", "pwd")
        msg = str(ctx.exception)
        self.assertIn("kinit-cache:", msg)
        self.assertNotIn("jaas-callback:", msg)

    def test_password_char_array_delegates_to_java_char_array(self) -> None:
        from triton_nifi_kerberos import _password_char_array

        jvm = MagicMock()
        char_arr = object()
        with unittest.mock.patch(
            "triton_opensearch_kerberos._java_char_array",
            return_value=char_arr,
        ) as mock_java:
            got = _password_char_array(jvm, "ab")
        self.assertIs(got, char_arr)
        mock_java.assert_called_once_with(jvm, "ab")

    def test_java_char_array_uses_reflect_set_not_ord(self) -> None:
        from triton_opensearch_kerberos import _java_char_array

        jvm = MagicMock()
        jvm.java.lang.String.return_value.toCharArray.side_effect = TypeError("stub")
        arr_obj = object()
        jvm.java.lang.reflect.Array.newInstance.return_value = arr_obj
        chars: list[str] = []
        jvm.java.lang.reflect.Array.set.side_effect = lambda a, i, ch: chars.append(ch)
        got = _java_char_array(jvm, "xy")
        self.assertIs(got, arr_obj)
        self.assertEqual(chars, ["x", "y"])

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
        context.getJavaProcessContext.return_value = None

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

    def test_controller_service_lookup_unwraps_java_process_context(self) -> None:
        from triton_nifi_kerberos import controller_service_lookup

        inner_ctx = MagicMock()
        lookup = MagicMock()
        inner_ctx.getControllerServiceLookup.return_value = lookup
        wrapper = MagicMock()
        wrapper.getJavaProcessContext.return_value = inner_ctx
        got = controller_service_lookup(wrapper, MagicMock())
        self.assertIs(got, lookup)

    def test_controller_service_lookup_via_get_java_process_context(self) -> None:
        from triton_nifi_kerberos import controller_service_lookup

        lookup = MagicMock()
        inner_ctx = MagicMock()
        inner_ctx.getControllerServiceLookup.return_value = lookup
        context = MagicMock()
        context.getJavaProcessContext.return_value = inner_ctx
        got = controller_service_lookup(context, MagicMock())
        self.assertIs(got, lookup)

    def test_resolved_property_value_prefers_evaluate_attribute_expressions(self) -> None:
        from triton_nifi_kerberos import resolved_property_value

        prop = MagicMock()
        prop.evaluateAttributeExpressions.return_value.getValue.return_value = "evaluated"
        prop.getValue.return_value = "raw"
        self.assertEqual(resolved_property_value(prop), "evaluated")

    def test_resolved_property_value_for_flowfile_passes_flowfile(self) -> None:
        from triton_nifi_kerberos import resolved_property_value_for_flowfile

        prop = MagicMock()
        ff = object()
        prop.evaluateAttributeExpressions.return_value.getValue.return_value = "from-ff"
        prop.getValue.return_value = "raw"
        self.assertEqual(resolved_property_value_for_flowfile(prop, ff), "from-ff")
        prop.evaluateAttributeExpressions.assert_called_with(ff)

    def test_as_controller_service_falls_back_to_java_property_value(self) -> None:
        from triton_nifi_kerberos import as_controller_service

        svc = object()
        prop = MagicMock()
        prop.asControllerService.return_value = None
        inner = MagicMock()
        inner.asControllerService.return_value = svc
        prop.getJavaPropertyValue.return_value = inner
        self.assertIs(as_controller_service(prop), svc)


if __name__ == "__main__":
    unittest.main()