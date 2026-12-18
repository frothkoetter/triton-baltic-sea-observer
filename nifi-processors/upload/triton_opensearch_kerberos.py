"""OpenSearch _bulk over HTTPS with optional JVM Kerberos (NiFi KerberosUserService)."""
from __future__ import annotations

import json
import ssl
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any

from triton_tls_ca import _usable_pem, resolve_ca_certificate_path

# Bump when changing JVM HTTPS helpers (redeploy with EmbedPut .py bundle).
MODULE_VERSION = "1.3.20"


def ssl_context_for_opensearch(
    *,
    ca_certificate_path: str,
    insecure_tls: bool,
    jvm: Any = None,
) -> ssl.SSLContext:
    ca_certificate_path = resolve_ca_certificate_path(ca_certificate_path, jvm=jvm)
    if insecure_tls:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return ctx
    try:
        import truststore

        truststore.inject_into_ssl()
    except ImportError:
        pass
    ctx = ssl.create_default_context()
    ca = (ca_certificate_path or "").strip()
    if ca:
        ctx.load_verify_locations(cafile=ca)
    return ctx


def normalize_opensearch_host(host: str) -> str:
    """Strip copy-paste ``/_bulk`` suffix and trailing slashes."""
    h = (host or "").strip().rstrip("/")
    lower = h.lower()
    for suffix in ("/_bulk", "/_bulk/"):
        if lower.endswith(suffix):
            h = h[: -len(suffix)].rstrip("/")
            lower = h.lower()
    return h


def is_knox_opensearch_host(host: str) -> bool:
    lower = normalize_opensearch_host(host).lower()
    return "/cdp-proxy-api/" in lower or "/cdp-proxy-token/" in lower


def opensearch_bulk_url(host: str) -> str:
    """Knox cdp-proxy-*: use refresh=true (wait_for often Knox 500)."""
    base = normalize_opensearch_host(host)
    if is_knox_opensearch_host(base):
        return f"{base}/_bulk?refresh=true"
    return f"{base}/_bulk?refresh=wait_for"


def _opensearch_request_headers(
    host: str,
    *,
    username: str,
    password: str,
    content_type: str,
) -> dict[str, str]:
    headers = {
        "Content-Type": content_type,
        "User-Agent": f"triton-embedput/{MODULE_VERSION}",
    }
    if is_knox_opensearch_host(host):
        headers["Connection"] = "close"
    if username:
        import base64

        token = base64.b64encode(f"{username}:{password}".encode()).decode("ascii")
        headers["Authorization"] = f"Basic {token}"
    return headers


def opensearch_http_json(
    method: str,
    url: str,
    host: str,
    body: dict[str, Any] | None,
    *,
    username: str,
    password: str,
    ca_certificate_path: str,
    insecure_tls: bool,
) -> tuple[int, dict[str, Any]]:
    host = normalize_opensearch_host(host)
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = _opensearch_request_headers(
        host,
        username=username,
        password=password,
        content_type="application/json",
    )
    ctx = ssl_context_for_opensearch(
        ca_certificate_path=ca_certificate_path,
        insecure_tls=insecure_tls,
    )
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=300) as resp:
            raw = resp.read().decode("utf-8")
            if not raw.strip():
                return resp.status, {"result": "ok"}
            return resp.status, json.loads(raw)
    except urllib.error.HTTPError as e:
        body_raw = e.read().decode("utf-8", errors="replace")
        try:
            payload = json.loads(body_raw)
        except json.JSONDecodeError:
            payload = {"error": body_raw[:2000]}
        return e.code, payload


def opensearch_index_documents_basic(
    host: str,
    index: str,
    docs: list[dict[str, Any]],
    *,
    username: str,
    password: str,
    ca_certificate_path: str,
    insecure_tls: bool,
) -> tuple[int, dict[str, Any]]:
    """Index docs via PUT _doc (Knox _bulk often 500 on ~20KB k-NN JSON)."""
    base = normalize_opensearch_host(host)
    items: list[dict[str, Any]] = []
    worst = 200
    for raw in docs:
        doc = dict(raw)
        doc_id = doc.pop("_id", None) or doc.get("chunk_id")
        if not doc_id:
            doc_id = str(uuid.uuid4())
        doc_id_s = urllib.parse.quote(str(doc_id), safe="")
        url = f"{base}/{index}/_doc/{doc_id_s}?refresh=true"
        status, payload = opensearch_http_json(
            "PUT",
            url,
            base,
            doc,
            username=username,
            password=password,
            ca_certificate_path=ca_certificate_path,
            insecure_tls=insecure_tls,
        )
        worst = max(worst, status)
        items.append(
            {
                "index": {
                    "_id": str(doc_id),
                    "status": status,
                    **(
                        {"error": payload}
                        if status >= 400
                        else {"result": payload.get("result", "created")}
                    ),
                }
            }
        )
        if status >= 400:
            return status, {"errors": True, "items": items, "detail": payload}
    return worst, {"errors": False, "items": items}


def opensearch_bulk_basic(
    host: str,
    bulk_body: bytes,
    *,
    username: str,
    password: str,
    ca_certificate_path: str,
    insecure_tls: bool,
) -> tuple[int, dict[str, Any]]:
    host = normalize_opensearch_host(host)
    url = opensearch_bulk_url(host)
    headers = _opensearch_request_headers(
        host,
        username=username,
        password=password,
        content_type="application/x-ndjson",
    )
    ctx = ssl_context_for_opensearch(
        ca_certificate_path=ca_certificate_path,
        insecure_tls=insecure_tls,
    )
    req = urllib.request.Request(url, data=bulk_body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=300) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            return resp.status, payload
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", errors="replace")
        try:
            payload = json.loads(body)
        except json.JSONDecodeError:
            payload = {"error": body[:2000]}
        return e.code, payload


def _java_byte_array_to_bytes(java_bytes) -> bytes:
    """Py4J: bytes(jbyte[]) is wrong — copy per element (signed byte → 0..255)."""
    if java_bytes is None:
        return b""
    try:
        length = int(java_bytes.length)
    except (AttributeError, TypeError):
        length = len(java_bytes)
    return bytes((int(java_bytes[i]) & 0xFF for i in range(length)))


def _java_signed_byte(b: int) -> int:
    return b - 256 if b >= 128 else b


def _java_new(jvm, class_name: str, arg: str):
    """Construct Java object (CDF Py4J: jvm.java.io.File(path) may be JavaPackage)."""
    try:
        cls = jvm
        for part in class_name.split("."):
            cls = getattr(cls, part)
        return cls(arg)
    except TypeError as exc:
        if "not callable" not in str(exc) and "JavaPackage" not in str(exc):
            raise
    jclass = jvm.java.lang.Class.forName(class_name)
    string_cls = jvm.java.lang.Class.forName("java.lang.String")
    ctor = jclass.getConstructor(string_cls)
    return ctor.newInstance([arg])


def _java_url(jvm, url_str: str):
    return _java_new(jvm, "java.net.URL", url_str)


def _java_file(jvm, path: str):
    return _java_new(jvm, "java.io.File", path)


def _java_byte_array_output_stream(jvm, capacity: int | None = None):
    try:
        if capacity is None:
            return jvm.java.io.ByteArrayOutputStream()
        return jvm.java.io.ByteArrayOutputStream(int(capacity))
    except TypeError as exc:
        if "not callable" not in str(exc) and "JavaPackage" not in str(exc):
            raise
    jclass = jvm.java.lang.Class.forName("java.io.ByteArrayOutputStream")
    if capacity is None:
        return jclass.getConstructor().newInstance([])
    int_type = jvm.java.lang.Integer.TYPE
    ctor = jclass.getConstructor(int_type)
    boxed = jvm.java.lang.Integer(int(capacity))
    return ctor.newInstance([boxed])


class _JvmTrustAllX509:
    class Java:
        implements = ["javax.net.ssl.X509TrustManager"]

    def getAcceptedIssuers(self):
        return None

    def checkClientTrusted(self, certs, authType):
        return None

    def checkServerTrusted(self, certs, authType):
        return None


class _JvmAcceptAllHostname:
    class Java:
        implements = ["javax.net.ssl.HostnameVerifier"]

    def verify(self, hostname, session):
        return True


def _jvm_set_trust_managers(jvm, ctx, trust_manager) -> None:
    tm_class = jvm.java.lang.Class.forName("javax.net.ssl.TrustManager")
    managers = jvm.java.lang.reflect.Array.newInstance(tm_class, 1)
    try:
        managers[0] = trust_manager
    except TypeError:
        jvm.java.lang.reflect.Array.set(managers, 0, trust_manager)
    ctx.init(None, managers, None)


def _apply_tls_insecure_javax(jvm, conn) -> None:
    ctx = jvm.javax.net.ssl.SSLContext.getInstance("TLS")
    _jvm_set_trust_managers(jvm, ctx, _JvmTrustAllX509())
    conn.setSSLSocketFactory(ctx.getSocketFactory())
    conn.setHostnameVerifier(_JvmAcceptAllHostname())


def _apply_tls_secure_javax_pem(jvm, conn, ca_path: str) -> bool:
    if not ca_path or not _usable_pem(ca_path):
        return False
    try:
        cf = jvm.java.security.cert.CertificateFactory.getInstance("X.509")
        fis = _java_new(jvm, "java.io.FileInputStream", ca_path)
        cert = cf.generateCertificate(fis)
        fis.close()
        ks = jvm.java.security.KeyStore.getInstance(
            jvm.java.security.KeyStore.getDefaultType()
        )
        ks.load(None, None)
        ks.setCertificateEntry("triton-ca", cert)
        tmf = jvm.javax.net.ssl.TrustManagerFactory.getInstance(
            jvm.javax.net.ssl.TrustManagerFactory.getDefaultAlgorithm()
        )
        tmf.init(ks)
        ctx = jvm.javax.net.ssl.SSLContext.getInstance("TLS")
        ctx.init(None, tmf.getTrustManagers(), None)
        conn.setSSLSocketFactory(ctx.getSocketFactory())
        return True
    except Exception:
        return False


def _apply_tls_secure_javax_truststore(jvm, conn) -> bool:
    try:
        System = jvm.java.lang.System
        ts_path = System.getProperty("javax.net.ssl.trustStore")
        if not ts_path:
            return False
        ts_s = str(ts_path).strip()
        f = _java_file(jvm, ts_s)
        if not f.isFile():
            return False
        ts_pass = System.getProperty("javax.net.ssl.trustStorePassword") or ""
        ks = jvm.java.security.KeyStore.getInstance(
            jvm.java.security.KeyStore.getDefaultType()
        )
        fis = _java_new(jvm, "java.io.FileInputStream", ts_s)
        pwd = _java_char_array(jvm, str(ts_pass).strip())
        if pwd is None:
            ks.load(fis, None)
        else:
            ks.load(fis, pwd)
        fis.close()
        tmf = jvm.javax.net.ssl.TrustManagerFactory.getInstance(
            jvm.javax.net.ssl.TrustManagerFactory.getDefaultAlgorithm()
        )
        tmf.init(ks)
        ctx = jvm.javax.net.ssl.SSLContext.getInstance("TLS")
        ctx.init(None, tmf.getTrustManagers(), None)
        conn.setSSLSocketFactory(ctx.getSocketFactory())
        return True
    except Exception:
        return False


def _java_char_array(jvm, text: str):
    """Truststore password for Apache SSLContexts.loadTrustMaterial."""
    pwd = text or ""
    if not pwd:
        return None
    try:
        return jvm.java.lang.String(pwd).toCharArray()
    except (AttributeError, TypeError):
        pass
    try:
        char_type = jvm.java.lang.Character.TYPE
    except AttributeError:
        char_type = jvm.java.lang.Class.forName("char")
    arr = jvm.java.lang.reflect.Array.newInstance(char_type, len(pwd))
    reflect = jvm.java.lang.reflect.Array
    for i, ch in enumerate(pwd):
        # Py4J: index assign with ord(int) fails (Integer → char); use Array.set + str
        reflect.set(arr, i, ch)
    return arr


def _python_bytes_to_java_byte_array(jvm, data: bytes):
    """Build jbyte[] from Python bytes without index-assign or java.lang.String.

    CDF NiFi / Py4J: ``Array.newInstance`` results can be immutable Python ``bytes``;
    ``java.lang.String(...)`` often becomes a Python ``str`` (no ``getBytes``).
    """
    if not data:
        return jvm.java.lang.reflect.Array.newInstance(jvm.java.lang.Byte.TYPE, 0)
    try:
        baos = _java_byte_array_output_stream(jvm, len(data))
    except TypeError:
        baos = _java_byte_array_output_stream(jvm, None)
    for b in data:
        baos.write(_java_signed_byte(b))
    return baos.toByteArray()


def _write_python_bytes_to_output_stream(out, jvm, data: bytes) -> None:
    """POST body to java.net.HttpURLConnection output stream."""
    if not data:
        return
    for b in data:
        out.write(_java_signed_byte(b))


def _read_java_stream(jvm, stream) -> bytes:
    if stream is None:
        return b""
    try:
        read_all = stream.readAllBytes()
        stream.close()
        return _java_byte_array_to_bytes(read_all)
    except AttributeError:
        pass
    baos = _java_byte_array_output_stream(jvm, None)
    buf = jvm.java.lang.reflect.Array.newInstance(jvm.java.lang.Byte.TYPE, 8192)
    while True:
        n = int(stream.read(buf))
        if n == -1:
            break
        baos.write(buf, 0, n)
    stream.close()
    return _java_byte_array_to_bytes(baos.toByteArray())


def _is_https_url_connection(jvm, conn) -> bool:
    """Py4J: static isInstance is on java.lang.Class, not the HttpsURLConnection type."""
    try:
        https_cls = jvm.java.lang.Class.forName("javax.net.ssl.HttpsURLConnection")
        return bool(https_cls.isInstance(conn))
    except Exception:
        return False


def _apply_tls_apache_insecure(jvm, conn) -> bool:
    try:
        SSLContexts = jvm.org.apache.http.ssl.SSLContexts
        TrustAll = jvm.org.apache.http.conn.ssl.TrustAllStrategy
        NoopHNV = jvm.org.apache.http.conn.ssl.NoopHostnameVerifier
        ssl_context = (
            SSLContexts.custom()
            .loadTrustMaterial(None, TrustAll.INSTANCE)
            .build()
        )
        conn.setSSLSocketFactory(ssl_context.getSocketFactory())
        conn.setHostnameVerifier(NoopHNV.INSTANCE)
        return True
    except TypeError as exc:
        if "JavaPackage" not in str(exc) and "not callable" not in str(exc):
            raise
        return False
    except Exception:
        return False


def _apply_tls_apache_secure(jvm, conn, ca: str) -> bool:
    try:
        SSLContexts = jvm.org.apache.http.ssl.SSLContexts
        if ca and _usable_pem(ca):
            ssl_context = (
                SSLContexts.custom()
                .loadTrustMaterial(_java_file(jvm, ca), None)
                .build()
            )
            conn.setSSLSocketFactory(ssl_context.getSocketFactory())
            return True
        System = jvm.java.lang.System
        ts_path = System.getProperty("javax.net.ssl.trustStore")
        ts_pass = System.getProperty("javax.net.ssl.trustStorePassword") or ""
        if ts_path:
            ts_s = str(ts_path).strip()
            f = _java_file(jvm, ts_s)
            if f.isFile():
                pwd = str(ts_pass).strip()
                if pwd:
                    ssl_context = (
                        SSLContexts.custom()
                        .loadTrustMaterial(f, _java_char_array(jvm, pwd))
                        .build()
                    )
                else:
                    ssl_context = (
                        SSLContexts.custom().loadTrustMaterial(f, None).build()
                    )
                conn.setSSLSocketFactory(ssl_context.getSocketFactory())
                return True
        return False
    except TypeError as exc:
        if "JavaPackage" not in str(exc) and "not callable" not in str(exc):
            raise
        return False
    except Exception:
        return False


def _apply_tls(jvm, conn, ca_certificate_path: str, insecure_tls: bool) -> None:
    if not _is_https_url_connection(jvm, conn):
        return
    if insecure_tls:
        if _apply_tls_apache_insecure(jvm, conn):
            return
        _apply_tls_insecure_javax(jvm, conn)
        return
    ca = (ca_certificate_path or "").strip()
    if _apply_tls_apache_secure(jvm, conn, ca):
        return
    if _apply_tls_secure_javax_pem(jvm, conn, ca):
        return
    if _apply_tls_secure_javax_truststore(jvm, conn):
        return
    default_ctx = jvm.javax.net.ssl.SSLContext.getDefault()
    conn.setSSLSocketFactory(default_ctx.getSocketFactory())


def _read_http_response_body(jvm, conn, code: int) -> bytes:
    if code < 400:
        raw = _read_java_stream(jvm, conn.getInputStream())
    else:
        raw = _read_java_stream(jvm, conn.getErrorStream())
        if not raw:
            raw = _read_java_stream(jvm, conn.getInputStream())
    return raw


def _java_http_post(
    jvm,
    url_str: str,
    body_bytes: bytes,
    *,
    ca_certificate_path: str,
    insecure_tls: bool,
    extra_headers: dict[str, str] | None = None,
    content_type: str = "application/x-ndjson",
) -> tuple[int, str]:
    url_obj = _java_url(jvm, url_str)
    conn = url_obj.openConnection()
    _apply_tls(jvm, conn, ca_certificate_path, insecure_tls)
    conn.setRequestMethod("POST")
    conn.setDoOutput(True)
    conn.setRequestProperty("Content-Type", content_type)
    conn.setRequestProperty("Content-Length", str(len(body_bytes)))
    for key, value in (extra_headers or {}).items():
        conn.setRequestProperty(key, value)
    out = conn.getOutputStream()
    if isinstance(body_bytes, (bytes, bytearray)):
        _write_python_bytes_to_output_stream(out, jvm, bytes(body_bytes))
    else:
        out.write(body_bytes)
    out.flush()
    out.close()
    code = int(conn.getResponseCode())
    raw = _read_http_response_body(jvm, conn, code)
    return code, raw.decode("utf-8", errors="replace")


def java_http_post_json(
    jvm,
    url_str: str,
    headers: dict[str, str],
    payload: dict[str, Any],
    *,
    ca_certificate_path: str,
    insecure_tls: bool,
) -> dict[str, Any]:
    """HTTPS POST via NiFi JVM trustStore (Azure/OpenAI embeddings on DFX pods without CM PEM)."""
    body_bytes = json.dumps(payload).encode("utf-8")
    merged = dict(headers)
    merged.setdefault("Content-Type", "application/json")
    extra = {k: v for k, v in merged.items() if k.lower() != "content-type"}
    code, text = _java_http_post(
        jvm,
        url_str,
        body_bytes,
        ca_certificate_path=ca_certificate_path,
        insecure_tls=insecure_tls,
        extra_headers=extra,
        content_type=merged.get("Content-Type", "application/json"),
    )
    from triton_embed_opensearch import parse_embeddings_json_response

    if code >= 400:
        from triton_embed_opensearch import azure_embeddings_401_hint

        hint = ""
        if code == 404:
            hint = (
                " — check Azure OpenAI Endpoint (resource base only) and Deployment Name"
            )
        if code == 401:
            dep = ""
            base = url_str.split("/openai/deployments/")[0] if url_str else ""
            if "/openai/deployments/" in url_str:
                dep = url_str.split("/openai/deployments/")[1].split("/")[0]
            hint = azure_embeddings_401_hint(base=base, deployment=dep)
        raise RuntimeError(f"embeddings HTTP {code}: {text[:800]}{hint}")
    return parse_embeddings_json_response(text, http_code=code, url=url_str)


def opensearch_bulk_kerberos(
    jvm,
    kerberos_user,
    host: str,
    bulk_body: bytes,
    *,
    ca_certificate_path: str,
    insecure_tls: bool,
) -> tuple[int, dict[str, Any]]:
    if jvm is None:
        raise RuntimeError("NiFi JVM gateway required for Kerberos OpenSearch bulk")
    if kerberos_user is None:
        raise RuntimeError("Kerberos user not logged in (Kerberos User Service)")

    url = opensearch_bulk_url(host)
    holder: dict[str, Any] = {}

    def _run_post() -> None:
        code, text = _java_http_post(
            jvm,
            url,
            bulk_body,
            ca_certificate_path=ca_certificate_path,
            insecure_tls=insecure_tls,
        )
        holder["code"] = code
        holder["text"] = text

    class BulkPrivilegedAction:
        class Java:
            implements = ["java.security.PrivilegedExceptionAction"]

        def run(self):
            _run_post()
            return None

    kerberos_user.doAs(BulkPrivilegedAction())
    code = int(holder.get("code", 500))
    text = holder.get("text", "")
    try:
        payload = json.loads(text) if text else {"error": "empty response"}
    except json.JSONDecodeError:
        payload = {"error": text[:2000]}
    return code, payload


def opensearch_bulk(
    host: str,
    bulk_body: bytes,
    *,
    username: str,
    password: str,
    ca_certificate_path: str,
    insecure_tls: bool,
    jvm=None,
    kerberos_user=None,
) -> tuple[int, dict[str, Any]]:
    ca = resolve_ca_certificate_path(ca_certificate_path, jvm=jvm)
    host_norm = normalize_opensearch_host(host)
    if kerberos_user is not None and not is_knox_opensearch_host(host_norm):
        return opensearch_bulk_kerberos(
            jvm,
            kerberos_user,
            host,
            bulk_body,
            ca_certificate_path=ca,
            insecure_tls=insecure_tls,
        )
    return opensearch_bulk_basic(
        host_norm,
        bulk_body,
        username=username,
        password=password,
        ca_certificate_path=ca,
        insecure_tls=insecure_tls,
    )


def _docs_to_bulk_ndjson(index: str, docs: list[dict[str, Any]]) -> bytes:
    lines: list[str] = []
    for doc in docs:
        row = dict(doc)
        doc_id = row.pop("_id", None)
        action: dict[str, Any] = {"index": {"_index": index}}
        if doc_id:
            action["index"]["_id"] = doc_id
        lines.append(json.dumps(action))
        lines.append(json.dumps(row))
    return ("\n".join(lines) + "\n").encode("utf-8")


def opensearch_ingest_documents(
    host: str,
    index: str,
    docs: list[dict[str, Any]],
    *,
    username: str,
    password: str,
    ca_certificate_path: str,
    insecure_tls: bool,
    jvm=None,
    kerberos_user=None,
) -> tuple[int, dict[str, Any], str, int]:
    """Bulk on :9200 / Kerberos; Knox Basic uses sequential PUT _doc (bulk POST broken)."""
    host_norm = normalize_opensearch_host(host)
    ca = resolve_ca_certificate_path(ca_certificate_path, jvm=jvm)
    if kerberos_user is not None and not is_knox_opensearch_host(host_norm):
        bulk = _docs_to_bulk_ndjson(index, docs)
        code, payload = opensearch_bulk_kerberos(
            jvm,
            kerberos_user,
            host_norm,
            bulk,
            ca_certificate_path=ca,
            insecure_tls=insecure_tls,
        )
        return code, payload, opensearch_bulk_url(host_norm), len(bulk)
    if is_knox_opensearch_host(host_norm):
        total_bytes = sum(len(json.dumps(d).encode("utf-8")) for d in docs)
        sample_id = "id"
        for raw in docs:
            sample_id = str(raw.get("_id") or raw.get("chunk_id") or sample_id)
            break
        url = (
            f"{host_norm}/{index}/_doc/"
            f"{urllib.parse.quote(sample_id, safe='')}?refresh=true"
        )
        code, payload = opensearch_index_documents_basic(
            host_norm,
            index,
            docs,
            username=username,
            password=password,
            ca_certificate_path=ca,
            insecure_tls=insecure_tls,
        )
        return code, payload, url, total_bytes
    bulk = _docs_to_bulk_ndjson(index, docs)
    code, payload = opensearch_bulk_basic(
        host_norm,
        bulk,
        username=username,
        password=password,
        ca_certificate_path=ca,
        insecure_tls=insecure_tls,
    )
    return code, payload, opensearch_bulk_url(host_norm), len(bulk)