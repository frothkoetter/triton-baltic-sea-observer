"""Cross-check EmbedPut descriptors against vendored Apache NiFi ProcessorInspection."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

STUBS = Path(__file__).resolve().parent / "nifi2_stubs"
# ProcessorInspection expects BundleCoordinate + nifiapi on sys.path (stubs dir first).
if str(STUBS) not in sys.path:
    sys.path.insert(0, str(STUBS))

from apache_ProcessorInspection import (  # noqa: E402
    get_module_string_constants_from_ast,
    get_property_descriptions,
    parse_module_file,
)

EMBED_PUT = Path(__file__).resolve().parents[1] / "upload" / "EmbedPutOpenSearchVector.py"


class TestEmbedPutApacheInspection(unittest.TestCase):
    def test_kerberos_property_has_cs_definition_in_property_descriptions(self) -> None:
        root = parse_module_file(str(EMBED_PUT))
        constants = get_module_string_constants_from_ast(root)
        class_node = next(
            n for n in root.body if getattr(n, "name", None) == "EmbedPutOpenSearchVector"
        )
        descriptions = list(
            get_property_descriptions(class_node, constants, str(EMBED_PUT), root)
        )
        by_name = {d.getName(): d for d in descriptions}
        krb = by_name.get("Kerberos User Service")
        self.assertIsNotNone(krb, sorted(by_name))
        self.assertEqual(
            krb.getControllerServiceDefinition(),
            "org.apache.nifi.kerberos.KerberosUserService",
        )
        self.assertIn("Kerberos User Service Hint", by_name)
        self.assertNotIn("Kerberos User Service ID", by_name)
        self.assertNotIn("Kerberos User Service Name", by_name)


if __name__ == "__main__":
    unittest.main()