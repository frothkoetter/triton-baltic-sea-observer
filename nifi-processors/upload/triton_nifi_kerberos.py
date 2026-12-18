"""Resolve NiFi KerberosUserService from ProcessContext (CDF Python CS picker workaround)."""
from __future__ import annotations

import os
import re
import shutil
import subprocess
import tempfile
from typing import Any, Iterator


def sync_krb5_env_from_jvm(jvm: Any | None) -> None:
    """Align subprocess kinit with NiFi JVM krb5 / ticket cache when possible."""
    if jvm is None:
        return
    system = jvm.java.lang.System
    krb5 = system.getProperty("java.security.krb5.conf")
    if krb5 and str(krb5).strip():
        os.environ["KRB5_CONFIG"] = str(krb5).strip()
    for prop, env in (
        ("java.security.krb5.kdc", "KRB5_KDC"),
        ("java.security.krb5.realm", "KRB5_REALM"),
    ):
        val = system.getProperty(prop)
        if val and str(val).strip():
            os.environ[env] = str(val).strip()
    cc = system.getProperty("KRB5CCNAME") or system.getProperty(
        "sun.security.krb5.ccache"
    )
    if cc and str(cc).strip():
        os.environ["KRB5CCNAME"] = str(cc).strip()

EMBEDPUT_JAAS_APP_NAME = "EmbedPutKrbPassword"


KERBEROS_USER_SERVICE_FQN = "org.apache.nifi.kerberos.KerberosUserService"
KERBEROS_PASSWORD_USER_FQN = "org.apache.nifi.security.krb.KerberosPasswordUser"
_KERBEROS_CLASSLOADER_ANCHORS = (
    "org.apache.nifi.python.processor.FlowFileTransform",
    "org.apache.nifi.kerberos.KerberosPasswordUserService",
    "org.apache.nifi.kerberos.KerberosUserService",
    "org.apache.nifi.security.krb.ConfigurationUtil",
    KERBEROS_PASSWORD_USER_FQN,
)
_UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
_UNWRAP_ATTRS = (
    "getJavaProcessContext",
    "javaProcessContext",
    "_java_process_context",
    "_process_context",
    "process_context",
    "_processContext",
    "processContext",
    "_delegate",
    "delegate",
    "java_delegate",
)
_MAX_UNWRAP_NODES = 32


def _is_unit_test_mock(obj: Any) -> bool:
    cls = type(obj)
    return cls.__module__ == "unittest.mock" and cls.__name__ in {
        "MagicMock",
        "NonCallableMagicMock",
        "Mock",
    }


def _attr_no_mock_autocreate(obj: Any, name: str) -> Any:
    """Read attribute without creating unittest.mock children (prevents unwrap blow-ups)."""
    if _is_unit_test_mock(obj):
        children = getattr(obj, "_mock_children", None)
        if not children or name not in children:
            return None
        return children[name]
    return getattr(obj, name, None)


def parse_kerberos_service_hint(raw: str | None) -> tuple[str | None, str | None]:
    """
    Parse Kerberos User Service Hint into (service_id, service_name).
    UUID-shaped values are treated as controller-service IDs; otherwise as PG Name column.
    """
    text = (raw or "").strip()
    if not text:
        return None, None
    if _UUID_RE.match(text):
        return text, None
    return None, text


def _unwrap_java_process_context(context: Any) -> Any:
    """Reach a Java ProcessContext from CDF Python wrappers (for CS lookup)."""
    seen: set[int] = set()
    queue: list[Any] = [context]
    while queue and len(seen) < _MAX_UNWRAP_NODES:
        cur = queue.pop(0)
        if cur is None or id(cur) in seen:
            continue
        seen.add(id(cur))
        for attr in _UNWRAP_ATTRS:
            inner = _attr_no_mock_autocreate(cur, attr)
            if inner is None:
                continue
            if callable(inner):
                try:
                    inner = inner()
                except TypeError:
                    continue
            if inner is None or inner is cur:
                continue
            lookup_fn = getattr(inner, "getControllerServiceLookup", None)
            if callable(lookup_fn):
                try:
                    if lookup_fn() is not None:
                        return inner
                except Exception:
                    pass
            queue.append(inner)
    return None


def _value_from_evaluated_prop(evaluated: Any) -> str:
    if evaluated is None:
        return ""
    try:
        val = getattr(evaluated, "getValue", None)
        if callable(val):
            text = val()
            if text is not None and str(text).strip():
                return str(text)
    except Exception:
        pass
    return ""


def resolved_property_value(prop: Any) -> str:
    """NiFi PropertyValue: EL + parameter resolution (same as Java evaluateAttributeExpressions)."""
    if prop is None:
        return ""
    try:
        eval_fn = getattr(prop, "evaluateAttributeExpressions", None)
        if callable(eval_fn):
            text = _value_from_evaluated_prop(eval_fn())
            if text:
                return text
    except Exception:
        pass
    try:
        raw = prop.getValue()
        return str(raw) if raw is not None else ""
    except Exception:
        return ""


def resolved_property_value_for_flowfile(prop: Any, flowfile: Any | None) -> str:
    """Resolve property with optional FlowFile (CDP PG parameters / EL on transform)."""
    if prop is None:
        return ""
    if flowfile is not None:
        try:
            eval_fn = getattr(prop, "evaluateAttributeExpressions", None)
            if callable(eval_fn):
                text = _value_from_evaluated_prop(eval_fn(flowfile))
                if text:
                    return text
        except Exception:
            pass
    return resolved_property_value(prop)


def as_controller_service(prop: Any) -> Any:
    """Python PropertyValue.asControllerService(); tolerate CDF wrappers."""
    if prop is None:
        return None
    try:
        svc = prop.asControllerService()
        if svc is not None:
            return svc
    except Exception:
        pass
    for attr in ("getJavaPropertyValue", "javaPropertyValue", "_property_value"):
        inner = _attr_no_mock_autocreate(prop, attr)
        if inner is None:
            continue
        if callable(inner):
            try:
                inner = inner()
            except TypeError:
                continue
        try:
            svc = inner.asControllerService()
            if svc is not None:
                return svc
        except Exception:
            continue
    return None


def controller_service_lookup(context: Any, jvm: Any) -> Any:
    """ControllerServiceLookup when exposed; CDF Python often only has asControllerService()."""
    java_pc = _attr_no_mock_autocreate(context, "getJavaProcessContext")
    if callable(java_pc):
        try:
            inner = java_pc()
            if inner is not None:
                lookup_fn = getattr(inner, "getControllerServiceLookup", None)
                if callable(lookup_fn):
                    lookup = lookup_fn()
                    if lookup is not None:
                        return lookup
        except Exception:
            pass
    direct = _attr_no_mock_autocreate(context, "getControllerServiceLookup")
    if callable(direct):
        try:
            lookup = direct()
            if lookup is not None:
                return lookup
        except Exception:
            pass
    java_ctx = _unwrap_java_process_context(context)
    if java_ctx is not None:
        lookup_fn = getattr(java_ctx, "getControllerServiceLookup", None)
        if callable(lookup_fn):
            try:
                lookup = lookup_fn()
                if lookup is not None:
                    return lookup
            except Exception:
                pass
    return None


def _iter_java_set(java_set: Any) -> Iterator[Any]:
    if java_set is None:
        return
    it = java_set.iterator()
    while it.hasNext():
        yield it.next()


def _service_enabled(lookup: Any, service_id: Any) -> bool:
    node = lookup.getControllerService(service_id)
    if node is None:
        return False
    state = node.getState()
    name = str(state.name) if state is not None else ""
    return name == "ENABLED"


def service_from_id(lookup: Any, service_id: str, jvm: Any) -> Any:
    sid = (service_id or "").strip()
    if not sid:
        return None
    node = lookup.getControllerService(sid)
    if node is None:
        raise RuntimeError(f"Kerberos User Service ID not found in flow: {sid}")
    service = node.getService()
    if service is None:
        raise RuntimeError(f"Controller service {sid} has no service instance (disabled?)")
    return service


def service_from_name(lookup: Any, jvm: Any, display_name: str) -> Any:
    want = (display_name or "").strip()
    if not want:
        return None
    cs_iface = jvm.org.apache.nifi.kerberos.KerberosUserService
    for sid in _iter_java_set(lookup.getControllerServiceIdentifiers(cs_iface)):
        if not _service_enabled(lookup, sid):
            continue
        if lookup.getControllerServiceName(sid) == want:
            return service_from_id(lookup, str(sid), jvm)
    want_l = want.lower()
    for sid in _iter_java_set(lookup.getControllerServiceIdentifiers(cs_iface)):
        if not _service_enabled(lookup, sid):
            continue
        if str(lookup.getControllerServiceName(sid)).lower() == want_l:
            return service_from_id(lookup, str(sid), jvm)
    raise RuntimeError(
        f"No ENABLED Kerberos User Service named {want!r} in this process group"
    )


def _enabled_kerberos_password_service_ids(lookup: Any, jvm: Any) -> list[str]:
    """ENABLED KerberosPasswordUserService instances in this PG (ReadyFlow / FetchCDP)."""
    enabled: list[str] = []
    cs_iface = jvm.org.apache.nifi.kerberos.KerberosUserService
    for sid in _iter_java_set(lookup.getControllerServiceIdentifiers(cs_iface)):
        if _service_enabled(lookup, sid):
            enabled.append(str(sid))
    if enabled:
        return enabled
    try:
        base = jvm.org.apache.nifi.controller.ControllerService
        for sid in _iter_java_set(lookup.getControllerServiceIdentifiers(base)):
            if not _service_enabled(lookup, sid):
                continue
            node = lookup.getControllerService(sid)
            if node is None:
                continue
            service = node.getService()
            if service is None:
                continue
            name = str(service.getClass().getName())
            if "KerberosPasswordUserService" in name:
                enabled.append(str(sid))
    except Exception:
        pass
    return enabled


def sole_enabled_kerberos_service(lookup: Any, jvm: Any) -> Any:
    """When the PG has exactly one ENABLED KerberosUserService, use it (ReadyFlow)."""
    enabled_ids = _enabled_kerberos_password_service_ids(lookup, jvm)
    if len(enabled_ids) == 1:
        return service_from_id(lookup, enabled_ids[0], jvm)
    return None


def legacy_kerberos_override_set(context: Any) -> bool:
    """True if a retired ID/Name property is still set on the processor (versioned flow)."""
    for name in ("Kerberos User Service ID", "Kerberos User Service Name"):
        if _legacy_property_value(context, name):
            return True
    return False


def _legacy_property_value(context: Any, prop_name: str) -> str:
    prop = context.getProperty(_LegacyDescriptor(prop_name))
    if prop is None:
        return ""
    return (prop.getValue() or "").strip()


class _LegacyDescriptor:
    """Minimal stand-in for nifiapi PropertyDescriptor when reading retired property names."""

    def __init__(self, name: str) -> None:
        self.name = name


def resolve_kerberos_controller_service(
    context: Any,
    *,
    krb_descriptor: Any,
    krb_hint_descriptor: Any | None = None,
    krb_id_descriptor: Any | None = None,
    krb_name_descriptor: Any | None = None,
    jvm: Any,
    allow_singleton: bool = True,
) -> Any:
    """
    Resolve KerberosUserService: CS property → Hint (UUID or Name) → legacy ID/Name
    properties → sole ENABLED service in PG.
    """
    krb_prop = context.getProperty(krb_descriptor)
    if krb_prop is not None and krb_prop.isSet():
        service = as_controller_service(krb_prop)
        if service is not None:
            return service

    lookup = controller_service_lookup(context, jvm)
    if lookup is None and jvm is None:
        return None

    hint_raw = ""
    if krb_hint_descriptor is not None:
        hint_prop = context.getProperty(krb_hint_descriptor)
        hint_raw = (hint_prop.getValue() if hint_prop is not None else None) or ""
    hint_id, hint_name = parse_kerberos_service_hint(hint_raw)

    raw_id = hint_id
    raw_name = hint_name
    if not raw_id and krb_id_descriptor is not None:
        id_prop = context.getProperty(krb_id_descriptor)
        raw_id = (id_prop.getValue() if id_prop is not None else None) or ""
    if not raw_name and krb_name_descriptor is not None:
        name_prop = context.getProperty(krb_name_descriptor)
        raw_name = (name_prop.getValue() if name_prop is not None else None) or ""
    if not raw_id:
        raw_id = _legacy_property_value(context, "Kerberos User Service ID")
    if not raw_name:
        raw_name = _legacy_property_value(context, "Kerberos User Service Name")

    if (raw_id or "").strip():
        if lookup is None:
            return None
        return service_from_id(lookup, raw_id, jvm)

    if lookup is not None and (raw_name or "").strip():
        return service_from_name(lookup, jvm, raw_name)

    if lookup is not None and allow_singleton and jvm is not None:
        return sole_enabled_kerberos_service(lookup, jvm)

    return None


def _append_class_loader(loaders: list[Any], seen: set[int], loader: Any) -> None:
    if loader is None:
        return
    try:
        key = int(loader.hashCode())
    except Exception:
        key = id(loader)
    if key in seen:
        return
    seen.add(key)
    loaders.append(loader)
    try:
        parent = loader.getParent()
    except Exception:
        parent = None
    if parent is not None:
        _append_class_loader(loaders, seen, parent)


def jvm_load_class(jvm: Any, fqn: str, *, preferred_loader: Any = None) -> Any:
    """
    Load a JVM class from NiFi NAR classloaders (Py4J default Class.forName often fails).
    """
    jclass = jvm.java.lang.Class
    loaders: list[Any] = []
    seen: set[int] = set()
    if preferred_loader is not None:
        _append_class_loader(loaders, seen, preferred_loader)
    try:
        _append_class_loader(
            loaders, seen, jvm.java.lang.Thread.currentThread().getContextClassLoader()
        )
    except Exception:
        pass
    try:
        _append_class_loader(loaders, seen, jclass.forName("java.lang.Object").getClassLoader())
    except Exception:
        pass
    for anchor_fqn in _KERBEROS_CLASSLOADER_ANCHORS:
        for loader in list(loaders) + [None]:
            try:
                if loader is None:
                    anchor = jclass.forName(anchor_fqn)
                else:
                    anchor = jclass.forName(anchor_fqn, True, loader)
                _append_class_loader(loaders, seen, anchor.getClassLoader())
                break
            except Exception:
                continue
    errors: list[str] = []
    for loader in loaders + [None]:
        try:
            if loader is None:
                return jclass.forName(fqn)
            return jclass.forName(fqn, True, loader)
        except Exception as exc:
            msg = str(exc)
            if msg and msg not in errors:
                errors.append(msg)
    tail = errors[-1][:400] if errors else "unknown"
    raise RuntimeError(
        f"JVM class not visible to Python processor: {fqn} "
        f"(nifi-security-utils / nifi-kerberos-user-service-nar). {tail}"
    )


def login_kerberos_user(service: Any) -> Any:
    if not hasattr(service, "createKerberosUser"):
        raise RuntimeError(
            "Kerberos User Service must implement KerberosUserService "
            f"(KerberosPasswordUserService); got {type(service).__name__}"
        )
    krb_user = service.createKerberosUser()
    krb_user.login()
    return krb_user


class JaasKerberosDoAs:
    """JDK JAAS Kerberos session with doAs() like NiFi KerberosPasswordUser."""

    def __init__(self, jvm: Any, login_context: Any, subject: Any) -> None:
        self._jvm = jvm
        self._login_context = login_context
        self._subject = subject

    def doAs(self, action: Any) -> Any:
        return self._jvm.javax.security.auth.Subject.doAs(self._subject, action)

    def logout(self) -> None:
        self._login_context.logout()


def _login_kerberos_nifi_password_user(jvm: Any, principal: str, password: str) -> Any:
    kpu_class = jvm_load_class(jvm, KERBEROS_PASSWORD_USER_FQN)
    string_cls = jvm_load_class(jvm, "java.lang.String")
    ctor = kpu_class.getConstructor(string_cls, string_cls)
    krb_user = ctor.newInstance([principal, password])
    krb_user.login()
    return krb_user


def _krb5_login_module_name(jvm: Any) -> str:
    vendor = str(jvm.java.lang.System.getProperty("java.vendor") or "")
    if "IBM" in vendor:
        return "com.ibm.security.auth.module.Krb5LoginModule"
    return "com.sun.security.auth.module.Krb5LoginModule"


def normalize_kerberos_principal(principal: str | None) -> str:
    return (principal or "").strip()


def normalize_kerberos_password(password: str | None) -> str:
    """Strip NiFi parameter whitespace; keep intentional internal spaces."""
    if password is None:
        return ""
    return password.strip("\r\n\t ")


def apply_ticket_cache_to_jvm(jvm: Any | None, ccache_path: str) -> None:
    """Point JVM JAAS at the same ccache as subprocess kinit."""
    if jvm is None:
        return
    ccname = f"FILE:{ccache_path}"
    os.environ["KRB5CCNAME"] = ccname
    system = jvm.java.lang.System
    system.setProperty("java.security.krb5.ccache", ccache_path)
    system.setProperty("KRB5CCNAME", ccname)
    try:
        system.setProperty("sun.security.krb5.ccache", ccache_path)
    except Exception:
        pass


def kerberos_password_user_class_visible(jvm: Any | None) -> bool:
    if jvm is None:
        return False
    try:
        jvm_load_class(jvm, KERBEROS_PASSWORD_USER_FQN)
        return True
    except Exception:
        return False


def kerberos_credential_diagnostics(principal: str | None, password: str | None) -> dict[str, str]:
    """Safe hints for flowfile attributes (no secret values)."""
    princ = normalize_kerberos_principal(principal)
    pwd = normalize_kerberos_password(password)
    realm = ""
    local = princ
    if "@" in princ:
        local, realm = princ.rsplit("@", 1)
    out: dict[str, str] = {
        "rag.kerberos.principal.len": str(len(princ)),
        "rag.kerberos.principal.has_at": str("@" in princ).lower(),
        "rag.kerberos.principal.has_slash": str("/" in princ).lower(),
        "rag.kerberos.password.len": str(len(pwd)),
        "rag.kerberos.password.empty": str(not bool(pwd)).lower(),
    }
    if realm:
        out["rag.kerberos.principal.realm"] = realm[:80]
    if local:
        out["rag.kerberos.principal.local.len"] = str(len(local))
    if princ.startswith("#{"):
        out["rag.kerberos.principal.hint"] = "parameter_not_resolved"
    if pwd.startswith("#{"):
        out["rag.kerberos.password.hint"] = "parameter_not_resolved"
    return out


def _kinit_java_process(
    jvm: Any,
    *,
    argv: list[str],
    password: str,
    env: dict[str, str],
) -> tuple[int, str]:
    """Run kinit via JVM ProcessBuilder (same env semantics as NiFi JVM)."""
    arrays = jvm.java.util.Arrays
    pb = jvm.java.lang.ProcessBuilder(arrays.asList(argv))
    jenv = pb.environment()
    for key, val in env.items():
        jenv.put(key, val)
    pb = pb.redirectErrorStream(True)
    proc = pb.start()
    writer = jvm.java.io.BufferedWriter(
        jvm.java.io.OutputStreamWriter(proc.getOutputStream(), "UTF-8")
    )
    writer.write(password + "\n")
    writer.flush()
    writer.close()
    rc = int(proc.waitFor())
    stream = proc.getInputStream()
    reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(stream, "UTF-8"))
    sb = jvm.java.lang.StringBuilder()
    line = reader.readLine()
    while line is not None:
        sb.append(line)
        sb.append("\n")
        line = reader.readLine()
    reader.close()
    return rc, str(sb)


def _kinit_principal_password(
    principal: str,
    password: str,
    jvm: Any | None = None,
) -> str:
    """
    CDP workload principal: kinit -E + dedicated ccache synced to JVM (no Py4J CallbackHandler).
    Returns ccache file path (caller may unlink after logout).
    """
    princ = normalize_kerberos_principal(principal)
    pwd = normalize_kerberos_password(password)
    sync_krb5_env_from_jvm(jvm)
    kinit_bin = shutil.which("kinit") or "/usr/bin/kinit"
    fd, ccache_path = tempfile.mkstemp(prefix="triton-krb5cc-")
    os.close(fd)
    try:
        os.chmod(ccache_path, 0o600)
    except OSError:
        pass
    apply_ticket_cache_to_jvm(jvm, ccache_path)
    env = os.environ.copy()
    env["KRB5CCNAME"] = f"FILE:{ccache_path}"
    err_parts: list[str] = []
    argv_variants = (
        [kinit_bin, "-E", "-c", ccache_path, princ],
        [kinit_bin, "-E", princ],
        [kinit_bin, "-c", ccache_path, princ],
        [kinit_bin, princ],
    )
    runners: list[tuple[str, Any]] = [("python", None)]
    if jvm is not None:
        runners.insert(0, ("java", jvm))

    for runner_name, runner in runners:
        for argv in argv_variants:
            try:
                if runner_name == "java" and runner is not None:
                    rc, out = _kinit_java_process(runner, argv=argv, password=pwd, env=env)
                    if rc == 0:
                        apply_ticket_cache_to_jvm(jvm, ccache_path)
                        return ccache_path
                    err_parts.append(f"java-kinit: {(out or '')[:300]}")
                else:
                    proc = subprocess.run(
                        argv,
                        input=(pwd + "\n").encode("utf-8"),
                        capture_output=True,
                        check=False,
                        env=env,
                    )
                    if proc.returncode == 0:
                        apply_ticket_cache_to_jvm(jvm, ccache_path)
                        return ccache_path
                    err_parts.append(
                        (proc.stderr or proc.stdout or b"").decode("utf-8", errors="replace")[
                            :300
                        ]
                    )
            except Exception as exc:
                err_parts.append(f"{runner_name}-kinit: {str(exc)[:200]}")
    try:
        os.unlink(ccache_path)
    except OSError:
        pass
    tail = err_parts[-1] if err_parts else "unknown"
    raise RuntimeError(f"kinit failed: {tail[:400]}")


def _write_embedput_jaas_conf(
    principal: str,
    app_name: str,
    module: str,
    *,
    use_ticket_cache: bool = False,
) -> str:
    princ_esc = principal.replace("\\", "\\\\").replace('"', '\\"')
    if use_ticket_cache:
        opts = (
            "  useTicketCache=true\n"
            "  renewTicket=true\n"
            "  doNotPrompt=true\n"
            "  useKeyTab=false\n"
            "  storeKey=true\n"
            "  refreshKrb5Config=true\n"
        )
    else:
        opts = (
            "  useTicketCache=false\n"
            "  useKeyTab=false\n"
            "  storeKey=true\n"
            "  doNotPrompt=false\n"
            "  refreshKrb5Config=true\n"
        )
    content = (
        f"{app_name} {{\n"
        f"  {module} required\n"
        f"{opts}"
        f'  principal="{princ_esc}";\n'
        f"}};\n"
    )
    fd, path = tempfile.mkstemp(prefix="triton-embedput-jaas-", suffix=".conf")
    try:
        os.write(fd, content.encode("utf-8"))
    finally:
        os.close(fd)
    return path


def _refresh_system_jaas_configuration(jvm: Any) -> None:
    try:
        cfg = jvm.javax.security.auth.login.Configuration.getConfiguration()
        if cfg is not None:
            cfg.refresh()
    except Exception:
        pass


def _login_kerberos_jaas_with_temp_conf(
    jvm: Any,
    principal: str,
    *,
    handler: Any | None = None,
    use_ticket_cache: bool = False,
) -> JaasKerberosDoAs:
    """
    CDF Python JVM often has no java.security.auth.login.config — write a one-off jaas.conf.
    """
    module = _krb5_login_module_name(jvm)
    path = _write_embedput_jaas_conf(
        principal,
        EMBEDPUT_JAAS_APP_NAME,
        module,
        use_ticket_cache=use_ticket_cache,
    )
    system = jvm.java.lang.System
    prev = system.getProperty("java.security.auth.login.config")
    try:
        system.setProperty("java.security.auth.login.config", path)
        _refresh_system_jaas_configuration(jvm)
        if handler is not None:
            login_context = jvm.javax.security.auth.login.LoginContext(
                EMBEDPUT_JAAS_APP_NAME,
                handler,
            )
        else:
            login_context = jvm.javax.security.auth.login.LoginContext(
                EMBEDPUT_JAAS_APP_NAME,
            )
        login_context.login()
        subject = login_context.getSubject()
        if subject is None:
            raise RuntimeError("JAAS login returned no Subject")
        return JaasKerberosDoAs(jvm, login_context, subject)
    finally:
        if prev is not None:
            system.setProperty("java.security.auth.login.config", prev)
        else:
            try:
                system.clearProperty("java.security.auth.login.config")
            except Exception:
                pass
        _refresh_system_jaas_configuration(jvm)
        try:
            os.unlink(path)
        except OSError:
            pass


def _login_kerberos_kinit_ticket_cache(
    jvm: Any,
    principal: str,
    password: str,
) -> JaasKerberosDoAs:
    ccache_path = _kinit_principal_password(principal, password, jvm=jvm)
    try:
        return _login_kerberos_jaas_with_temp_conf(
            jvm,
            normalize_kerberos_principal(principal),
            handler=None,
            use_ticket_cache=True,
        )
    except Exception:
        try:
            os.unlink(ccache_path)
        except OSError:
            pass
        raise


def _nifi_jaas_configuration(jvm: Any, principal: str) -> Any:
    """JDK Configuration from NiFi ConfigurationUtil (Java object — not a Py4J proxy)."""
    util = jvm_load_class(jvm, "org.apache.nifi.security.krb.ConfigurationUtil")
    options = jvm.java.util.HashMap()
    options.put("useTicketCache", "false")
    options.put("useKeyTab", "false")
    options.put("doNotPrompt", "false")
    options.put("refreshTicket", "true")
    options.put("principal", principal)
    return util.createConfiguration(options)


def diagnose_kerberos_login_paths(
    jvm: Any,
    principal: str,
    password: str,
) -> dict[str, Any]:
    """
    Non-throwing login path checks (same ordering as login_kerberos_jaas_password / EmbedPut).
    Used by EmbedPutKerberosLiveTest — mirrors rag.error segments when ingest fails.
    """
    princ = normalize_kerberos_principal(principal)
    pwd = normalize_kerberos_password(password)
    out: dict[str, Any] = {
        "credential": {
            "principal_set": bool(princ),
            "principal_has_realm": "@" in princ,
            "password_len": len(pwd),
            "password_empty": not pwd,
        },
        "nifi_kerberos_password_user": None,
        "kinit": None,
        "configuration_util": None,
        "jaas_callback": None,
    }
    try:
        jvm_load_class(jvm, KERBEROS_PASSWORD_USER_FQN)
        out["nifi_kerberos_password_user"] = "visible"
    except Exception as exc:
        out["nifi_kerberos_password_user"] = str(exc)[:300]

    try:
        ccache = _kinit_principal_password(princ, pwd, jvm=jvm)
        out["kinit"] = "ok"
        try:
            os.unlink(ccache)
        except OSError:
            pass
    except Exception as exc:
        out["kinit"] = str(exc)[:400]

    handler = _JaasPasswordCallbackHandler(jvm, princ, pwd)
    try:
        config = _nifi_jaas_configuration(jvm, princ)
        login_context = jvm.javax.security.auth.login.LoginContext(
            EMBEDPUT_JAAS_APP_NAME,
            None,
            handler,
            config,
        )
        login_context.login()
        subject = login_context.getSubject()
        if subject is not None:
            out["configuration_util"] = "ok"
            try:
                login_context.logout()
            except Exception:
                pass
        else:
            out["configuration_util"] = "login ok but no Subject"
    except Exception as exc:
        out["configuration_util"] = str(exc)[:300]

    try:
        session = _login_kerberos_jaas_with_temp_conf(
            jvm, princ, handler=handler, use_ticket_cache=False
        )
        out["jaas_callback"] = "ok"
        try:
            session.logout()
        except Exception:
            pass
    except Exception as exc:
        out["jaas_callback"] = str(exc)[:300]
    return out


def login_kerberos_jaas_password(jvm: Any, principal: str, password: str) -> JaasKerberosDoAs:
    """
    CDF Python: kinit + ticket-cache JAAS only (Py4J CallbackHandler / ConfigurationUtil broken).
    """
    try:
        return _login_kerberos_kinit_ticket_cache(jvm, principal, password)
    except Exception as exc:
        kinit_msg = str(exc)[:400]
        raise RuntimeError(
            "Kerberos kinit + ticket-cache failed on NiFi pod — use same Principal/Password as "
            "ENABLED KerberosPasswordUserService (FetchCDP) or wire Kerberos User Service. "
            f"kinit-cache: {kinit_msg}"
        ) from exc


def login_kerberos_principal_password(jvm, principal: str, password: str) -> Any:
    """
    CDF Python: no ControllerServiceLookup / broken CS dropdown — principal/password from
    flow parameters (#{CDP Workload User}). Prefers NiFi KerberosPasswordUser when visible.
    """
    if jvm is None:
        raise RuntimeError("NiFi JVM gateway required for Kerberos login")
    princ = normalize_kerberos_principal(principal)
    if not princ:
        raise RuntimeError("Kerberos Principal is empty")
    pwd = normalize_kerberos_password(password)
    if not pwd:
        raise RuntimeError("Kerberos Password is empty")
    try:
        return _login_kerberos_nifi_password_user(jvm, princ, pwd)
    except Exception as exc:
        msg = str(exc)
        class_missing = (
            KERBEROS_PASSWORD_USER_FQN in msg
            or "ClassNotFoundException" in msg
            or "not visible" in msg.lower()
        )
        if not class_missing and kerberos_password_user_class_visible(jvm):
            raise RuntimeError(
                "NiFi KerberosPasswordUser.login failed — verify Principal/Password match "
                "ENABLED KerberosPasswordUserService (FetchCDP). "
                f"{msg[:500]}"
            ) from exc
        if not class_missing:
            raise
    return login_kerberos_jaas_password(jvm, princ, pwd)


def _password_char_array(jvm: Any, password: str) -> Any:
    """JDK char[] for PasswordCallback (Py4J cannot pass Python list to setPassword)."""
    from triton_opensearch_kerberos import _java_char_array

    pwd = password or ""
    if not pwd:
        try:
            char_type = jvm.java.lang.Character.TYPE
        except AttributeError:
            char_type = jvm.java.lang.Class.forName("char")
        return jvm.java.lang.reflect.Array.newInstance(char_type, 0)
    chars = _java_char_array(jvm, pwd)
    if chars is not None:
        return chars
    try:
        string_cls = jvm_load_class(jvm, "java.lang.String")
        jstr = string_cls(pwd)
        if hasattr(jstr, "toCharArray"):
            return jstr.toCharArray()
    except Exception:
        pass
    raise RuntimeError("Could not build Java char[] for Kerberos password callback")


class _JaasPasswordCallbackHandler:
    """Supplies principal + password to Krb5LoginModule."""

    class Java:
        implements = ["javax.security.auth.callback.CallbackHandler"]

    def __init__(self, jvm: Any, principal: str, password: str) -> None:
        self._jvm = jvm
        self._principal = principal
        self._password = password or ""

    def handle(self, callbacks: Any) -> None:
        jvm = self._jvm
        pwd_chars = _password_char_array(jvm, self._password)
        items: list[Any] = []
        try:
            n = int(callbacks.length)
            for i in range(n):
                items.append(callbacks[i])
        except (TypeError, AttributeError):
            for cb in callbacks:
                items.append(cb)
        for cb in items:
            cls_name = str(cb.getClass().getName())
            if cls_name.endswith("NameCallback"):
                name = cb.getName()
                if name is None or str(name).strip() == "":
                    cb.setName(self._principal)
            elif cls_name.endswith("PasswordCallback"):
                cb.setPassword(pwd_chars)