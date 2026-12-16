"""Resolve NiFi KerberosUserService from ProcessContext (CDF Python CS picker workaround)."""
from __future__ import annotations

from typing import Any, Iterator


KERBEROS_USER_SERVICE_FQN = "org.apache.nifi.kerberos.KerberosUserService"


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


def _iter_java_set(jvm, java_set: Any) -> Iterator[Any]:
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


def resolve_kerberos_controller_service(
    context: Any,
    *,
    krb_descriptor: Any,
    krb_id_descriptor: Any,
    krb_name_descriptor: Any,
    jvm: Any,
    allow_singleton: bool = True,
) -> Any:
    """
    Resolve KerberosUserService: CS property → ID → Name → sole ENABLED service in PG.
    """
    krb_prop = context.getProperty(krb_descriptor)
    if krb_prop is not None and krb_prop.isSet():
        service = krb_prop.asControllerService()
        if service is not None:
            return service

    lookup = controller_service_lookup(context, jvm)
    if lookup is None and jvm is None:
        return None

    id_prop = context.getProperty(krb_id_descriptor)
    raw_id = id_prop.getValue() if id_prop is not None else None
    if (raw_id or "").strip():
        if lookup is None:
            raise RuntimeError(
                "Kerberos User Service ID is set but ProcessContext has no "
                "ControllerServiceLookup (CDF Python limitation)."
            )
        return service_from_id(lookup, raw_id, jvm)

    name_prop = context.getProperty(krb_name_descriptor)
    raw_name = name_prop.getValue() if name_prop is not None else None
    if lookup is not None and (raw_name or "").strip():
        return service_from_name(lookup, jvm, raw_name)

    if lookup is not None and allow_singleton and jvm is not None:
        return sole_enabled_kerberos_service(lookup, jvm)

    return None


def login_kerberos_user(service: Any) -> Any:
    if not hasattr(service, "createKerberosUser"):
        raise RuntimeError(
            "Kerberos User Service must implement KerberosUserService "
            f"(KerberosPasswordUserService); got {type(service).__name__}"
        )
    krb_user = service.createKerberosUser()
    krb_user.login()
    return krb_user