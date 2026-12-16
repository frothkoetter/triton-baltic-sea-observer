import unittest
from unittest.mock import MagicMock

from triton_nifi_kerberos import (
    login_kerberos_user,
    resolve_kerberos_controller_service,
    service_from_id,
)


class TestTritonNiFiKerberos(unittest.TestCase):
    def test_resolve_from_cs_property(self):
        svc = object()
        krb_prop = MagicMock(isSet=lambda: True)
        krb_prop.asControllerService.return_value = svc
        id_prop = MagicMock(getValue=lambda: "")
        name_prop = MagicMock(getValue=lambda: "")
        context = MagicMock()

        def get_prop(d):
            if d.name == "Kerberos User Service":
                return krb_prop
            if d.name == "Kerberos User Service ID":
                return id_prop
            return name_prop

        context.getProperty.side_effect = get_prop

        class _D:
            name = "Kerberos User Service"

        class _Id:
            name = "Kerberos User Service ID"

        class _Name:
            name = "Kerberos User Service Name"

        got = resolve_kerberos_controller_service(
            context,
            krb_descriptor=_D(),
            krb_id_descriptor=_Id(),
            krb_name_descriptor=_Name(),
            jvm=None,
        )
        self.assertIs(got, svc)

    def test_resolve_from_id(self):
        krb_prop = MagicMock(isSet=lambda: False)
        id_prop = MagicMock(getValue=lambda: "5255aa74-0000-4000-8000-000000000001")
        name_prop = MagicMock(getValue=lambda: "")
        context = MagicMock()
        context.getProperty.side_effect = lambda d: (
            krb_prop
            if d.name == "Kerberos User Service"
            else id_prop
            if d.name == "Kerberos User Service ID"
            else name_prop
        )
        context.getControllerServiceLookup.return_value = MagicMock()

        node = MagicMock()
        inner = object()
        node.getService.return_value = inner
        lookup = context.getControllerServiceLookup.return_value
        lookup.getControllerService.return_value = node

        class _D:
            name = "Kerberos User Service"

        class _Id:
            name = "Kerberos User Service ID"

        class _Name:
            name = "Kerberos User Service Name"

        got = resolve_kerberos_controller_service(
            context,
            krb_descriptor=_D(),
            krb_id_descriptor=_Id(),
            krb_name_descriptor=_Name(),
            jvm=None,
            allow_singleton=False,
        )
        self.assertIs(got, inner)

    def test_login_kerberos_user(self):
        krb_user = MagicMock()
        svc = MagicMock()
        svc.createKerberosUser.return_value = krb_user
        self.assertIs(login_kerberos_user(svc), krb_user)
        krb_user.login.assert_called_once()

    def test_service_from_id_missing(self):
        lookup = MagicMock()
        lookup.getControllerService.return_value = None
        with self.assertRaises(RuntimeError):
            service_from_id(lookup, "deadbeef-dead-beef-dead-beefdeadbeef", None)


if __name__ == "__main__":
    unittest.main()