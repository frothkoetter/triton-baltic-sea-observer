import unittest
from unittest.mock import MagicMock

from triton_opensearch_kerberos import _java_byte_array_to_bytes


class TestJavaByteArray(unittest.TestCase):
    def test_signed_bytes_to_python(self) -> None:
        arr = MagicMock()
        arr.length = 3
        arr.__getitem__.side_effect = lambda i: [-1, 0, 127][i]
        self.assertEqual(_java_byte_array_to_bytes(arr), bytes([255, 0, 127]))


if __name__ == "__main__":
    unittest.main()