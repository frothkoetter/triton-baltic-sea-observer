"""Resolve NiFi KerberosUserService from ProcessContext (CDF Python CS picker workaround)."""
from __future__ import annotations

import re
from typing import Any, Iterator


KERBEROS_USER_SERVICE_FQN = "org.apache.nifi.kerberos.KerberosUserService"
KERBEROS_PASSWORD_USER_FQN = "org.apache.nifi.security.krb.KerberosPasswordUser"
_KERBEROS_CLASSLOADER_ANCHORS = (
    "org.apache.nifi.kerberos.KerberosPasswordUserService",
    "org.apache.nifi.kerberos.KerberosUserService",
)
_UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)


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


def controller_service_lookup(context: Any, jvm: Any) -> Any:
    direct = getattr(context, "getControllerServiceLookup", None)
    if callable(direct):
        return direct()
    for attr in (
        "getJavaProcessContext",
        "javaProcessContext",
        "_java_process_context",
        "_process_context",
        "process_context",
        "_processContext",
        "processContext",
    ):
        inner = getattr(context, attr, None)
        if inner is None:
            continue
        if callable(inner):
            try:
                inner = inner()
            except TypeError:
                continue
        lookup = getattr(inner, "getControllerServiceLookup", None)
        if callable(lookup):
            return lookup()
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


def sole_enabled_kerberos_service(lookup: Any, jvm: Any) -> Any:
    """When the PG has exactly one ENABLED KerberosUserService, use it (ReadyFlow)."""
    cs_iface = jvm.org.apache.nifi.kerberos.KerberosUserService
    enabled_ids: list[str] = []
    for sid in _iter_java_set(lookup.getControllerServiceIdentifiers(cs_iface)):
        if _service_enabled(lookup, sid):
            enabled_ids.append(str(sid))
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
        service = krb_prop.asControllerService()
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


def jvm_load_class(jvm: Any, fqn: str, *, preferred_loader: Any = None) -> Any:
    """
    Load a JVM class from NiFi NAR classloaders (Py4J default Class.forName often fails).
    """
    jclass = jvm.java.lang.Class
    loaders: list[Any] = []
    if preferred_loader is not None:
        loaders.append(preferred_loader)
    try:
        tcl = jvm.java.lang.Thread.currentThread().getContextClassLoader()
        if tcl is not None:
            loaders.append(tcl)
    except Exception:
        pass
    for anchor_fqn in _KERBEROS_CLASSLOADER_ANCHORS:
        for loader in loaders + [None]:
            try:
                if loader is None:
                    anchor = jclass.forName(anchor_fqn)
                else:
                    anchor = jclass.forName(anchor_fqn, True, loader)
                al = anchor.getClassLoader()
                if al is not None:
                    loaders.append(al)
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


def login_kerberos_principal_password(jvm, principal: str, password: str) -> Any:
    """
    CDF Python: no ControllerServiceLookup / broken CS dropdown — same login path as
    KerberosPasswordUserService using flow parameters (#{CDP Workload User}).
    """
    if jvm is None:
        raise RuntimeError("NiFi JVM gateway required for Kerberos login")
    princ = (principal or "").strip()
    if not princ:
        raise RuntimeError("Kerberos Principal is empty")
    pwd = password or ""
    kpu_class = jvm_load_class(jvm, KERBEROS_PASSWORD_USER_FQN)
    string_cls = jvm_load_class(jvm, "java.lang.String")
    ctor = kpu_class.getConstructor(string_cls, string_cls)
    krb_user = ctor.newInstance([princ, pwd])
    krb_user.login()
    return krb_user