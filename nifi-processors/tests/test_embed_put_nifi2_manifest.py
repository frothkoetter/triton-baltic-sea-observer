"""NiFi 2.x stub tests: why CDF Flow Designer shows identifiesControllerService null."""
from __future__ import annotations

import ast
import importlib.util
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock

from nifi2_stubs.manifest import (
    find_processor_class,
    get_constant_values,
    get_module_string_constants,
    inspect_processor_module,
    manifest_property_from_descriptor_info,
    property_descriptors_in_class_list,
)

UPLOAD = Path(__file__).resolve().parents[1] / "upload"
EMBED_PUT = UPLOAD / "EmbedPutOpenSearchVector.py"


class TestNiFi2ManifestInspection(unittest.TestCase):
    def test_kerberos_cs_fqn_in_ast_with_literal_string(self) -> None:
        props = inspect_processor_module(EMBED_PUT)
        krb = props["KERBEROS_USER_SERVICE"]
        self.assertEqual(krb.name, "Kerberos User Service")
        self.assertIsNotNone(krb.controller_service_definition)
        self.assertEqual(
            krb.controller_service_definition.className,
            "org.apache.nifi.controller.ControllerService",
        )

    def test_manifest_parser_resolves_module_constants_not_imports(self) -> None:
        """Documents NiFi ProcessorInspection limitation (CDF UI manifest)."""
        sample = '''
KERBEROS_USER_SERVICE_FQN = "org.apache.nifi.kerberos.KerberosUserService"
from triton_nifi_kerberos import KERBEROS_USER_SERVICE_FQN as imported_fqn

FROM_MODULE = PropertyDescriptor(
    name="From module constant",
    description="x",
    controller_service_definition=KERBEROS_USER_SERVICE_FQN,
)
FROM_IMPORT = PropertyDescriptor(
    name="From import",
    description="x",
    controller_service_definition=imported_fqn,
)
LITERAL = PropertyDescriptor(
    name="Literal",
    description="x",
    controller_service_definition="org.apache.nifi.kerberos.KerberosUserService",
)
'''

        def describe_assignments(source: str) -> dict[str, object | None]:
            root = ast.parse(source)
            constants = get_module_string_constants(root)
            out: dict[str, object | None] = {}
            for node in ast.walk(root):
                if not isinstance(node, ast.Assign):
                    continue
                if not isinstance(node.value, ast.Call):
                    continue
                func = node.value.func
                if not isinstance(func, ast.Name) or func.id != "PropertyDescriptor":
                    continue
                for target in node.targets:
                    if not isinstance(target, ast.Name):
                        continue
                    info = {}
                    for kw in node.value.keywords:
                        info[kw.arg] = get_constant_values(kw.value, constants)
                    out[target.id] = manifest_property_from_descriptor_info(info).controller_service_definition
            return out

        assigns = describe_assignments(sample)
        self.assertIsNotNone(assigns["FROM_MODULE"])
        self.assertIsNone(
            assigns["FROM_IMPORT"],
            "imported FQN (EmbedPut ≤1.3.4) yields null identifiesControllerService in CDF UI",
        )
        self.assertIsNotNone(assigns["LITERAL"])

    def test_embed_put_ui_property_list_kerberos_fields(self) -> None:
        root = ast.parse(EMBED_PUT.read_text(encoding="utf-8"))
        cls = find_processor_class(root, "EmbedPutOpenSearchVector")
        self.assertIsNotNone(cls)
        names = property_descriptors_in_class_list(cls, root)
        self.assertIn("KERBEROS_USER_SERVICE_HINT", names)
        self.assertNotIn("KERBEROS_USER_SERVICE", names)
        self.assertNotIn("KERBEROS_USER_SERVICE_ID", names)
        self.assertNotIn("KERBEROS_USER_SERVICE_NAME", names)

    def test_runtime_descriptor_calls_identifies_controller_service(self) -> None:
        """Mirrors PropertyDescriptor.to_java_descriptor identifiesControllerService branch."""
        spec = importlib.util.spec_from_file_location(
            "nifiapi.properties_stub",
            Path(__file__).parent / "nifi2_stubs" / "properties_stub.py",
        )
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        sys.modules["nifiapi.properties_stub"] = mod
        spec.loader.exec_module(mod)

        pd = mod.PropertyDescriptor(
            name="Kerberos User Service",
            description="d",
            controller_service_definition="org.apache.nifi.kerberos.KerberosUserService",
        )
        gateway = MagicMock()
        builder = MagicMock()
        gateway.jvm.org.apache.nifi.components.PropertyDescriptor.Builder.return_value = builder
        builder.name.return_value = builder
        builder.displayName.return_value = builder
        builder.description.return_value = builder
        builder.required.return_value = builder
        builder.sensitive.return_value = builder
        builder.defaultValue.return_value = builder
        builder.expressionLanguageSupported.return_value = builder
        builder.dynamic.return_value = builder

        cs_type = object()
        lookup = MagicMock()
        lookup.lookup.return_value = cs_type

        pd.to_java_descriptor(gateway, lookup)
        builder.identifiesControllerService.assert_called_once_with(cs_type)
        lookup.lookup.assert_called_once_with(
            "org.apache.nifi.kerberos.KerberosUserService"
        )


if __name__ == "__main__":
    unittest.main()