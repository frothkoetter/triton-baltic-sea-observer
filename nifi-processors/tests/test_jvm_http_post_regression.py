"""Regression: JVM HTTPS POST body copy on CDF NiFi / Py4J (EmbedPut Kerberos + Azure)."""

import json
import unittest
from unittest.mock import MagicMock, patch

from triton_opensearch_kerberos import (
    _apply_tls,
    _java_http_post,
    _java_signed_byte,
)


class TestJvmHttpPostRegression(unittest.TestCase):
    def _cdf_py4j_jvm(self) -> MagicMock:
        """java.lang.String -> Python str (no getBytes); matches NiFi 2.11 Py4J."""
        jvm = MagicMock()

        def _string_ctor(s: str) -> str:
            return s

        jvm.java.lang.String.side_effect = _string_ctor
        return jvm

    def test_post_body_via_output_stream_write_int(self) -> None:
        jvm = self._cdf_py4j_jvm()
        conn = MagicMock()
        out = MagicMock()
        conn.getOutputStream.return_value = out

        stream = MagicMock()
        stream.readAllBytes.return_value = b'{"ok":true}'
        stream.__getitem__ = None
        conn.getResponseCode.return_value = 200
        conn.getInputStream.return_value = stream

        url_obj = MagicMock()
        url_obj.openConnection.return_value = conn
        jvm.java.net.URL.return_value = url_obj

        payload = b'{"input":["chunk"]}\n\xfe'
        with patch(
            "triton_opensearch_kerberos._apply_tls",
            return_value=None,
        ):
            code, text = _java_http_post(
                jvm,
                "https://css-master:9200/_bulk",
                payload,
                ca_certificate_path="",
                insecure_tls=False,
            )

        self.assertEqual(code, 200)
        self.assertEqual(json.loads(text), {"ok": True})
        jvm.java.lang.String.assert_not_called()
        written = [c.args[0] for c in out.write.call_args_list]
        self.assertEqual(written, [_java_signed_byte(b) for b in payload])
        self.assertEqual(written[-1], -2)  # 0xfe as signed Java byte

    def test_bulk_ndjson_round_trip_mock_kerberos_path(self) -> None:
        from triton_embed_opensearch import bulk_ndjson, document_from_record

        doc = document_from_record(
            {"text": "NATO strategic concept", "metadata": {"chunk_id": "c-2"}},
            [0.0] * 4,
            text_field="text",
            vector_field="vector_embedding",
            ranger_role=None,
        )
        bulk = bulk_ndjson("triton_ttyd_nato_rag", [doc])

        jvm = self._cdf_py4j_jvm()
        conn = MagicMock()
        out = MagicMock()
        conn.getOutputStream.return_value = out
        resp_body = json.dumps({"errors": False, "items": [{"index": {"status": 201}}]})
        stream = MagicMock()
        stream.readAllBytes.return_value = resp_body.encode()
        conn.getResponseCode.return_value = 200
        conn.getInputStream.return_value = stream
        jvm.java.net.URL.return_value.openConnection.return_value = conn

        with patch(
            "triton_opensearch_kerberos._apply_tls",
            return_value=None,
        ):
            code, text = _java_http_post(
                jvm,
                "https://css-master:9200/_bulk?refresh=wait_for",
                bulk,
                ca_certificate_path="",
                insecure_tls=False,
            )

        self.assertEqual(code, 200)
        self.assertFalse(json.loads(text).get("errors"))
        total_written = len(out.write.call_args_list)
        self.assertEqual(total_written, len(bulk))

    def test_apply_tls_insecure_falls_back_when_apache_sslcontexts_not_callable(
        self,
    ) -> None:
        jvm = MagicMock()
        https_cls = MagicMock()
        https_cls.isInstance.return_value = True
        jvm.java.lang.Class.forName.return_value = https_cls

        ssl_contexts = MagicMock()
        ssl_contexts.custom.side_effect = TypeError(
            "'JavaPackage' object is not callable"
        )
        jvm.org.apache.http.ssl.SSLContexts = ssl_contexts

        ctx = MagicMock()
        factory = MagicMock()
        ctx.getSocketFactory.return_value = factory
        jvm.javax.net.ssl.SSLContext.getInstance.return_value = ctx

        conn = MagicMock()
        _apply_tls(jvm, conn, ca_certificate_path="", insecure_tls=True)

        conn.setSSLSocketFactory.assert_called_once_with(factory)
        conn.setHostnameVerifier.assert_called_once()


if __name__ == "__main__":
    unittest.main()