import unittest
from unittest.mock import MagicMock

from triton_opensearch_kerberos import (
    _java_byte_array_to_bytes,
    _java_signed_byte,
    _write_python_bytes_to_output_stream,
)


class TestJavaByteArray(unittest.TestCase):
    def test_signed_byte(self) -> None:
        self.assertEqual(_java_signed_byte(255), -1)
        self.assertEqual(_java_signed_byte(127), 127)

    def test_signed_bytes_to_python(self) -> None:
        arr = MagicMock()
        arr.length = 3
        arr.__getitem__.side_effect = lambda i: [-1, 0, 127][i]
        self.assertEqual(_java_byte_array_to_bytes(arr), bytes([255, 0, 127]))

    def test_write_to_output_stream_per_byte(self) -> None:
        out = MagicMock()
        jvm = MagicMock()
        _write_python_bytes_to_output_stream(out, jvm, b"\xff\x00a")
        signed = [call.args[0] for call in out.write.call_args_list]
        self.assertEqual(signed, [-1, 0, 97])


if __name__ == "__main__":
    unittest.main()