"""Resolve NiFi KerberosUserService from ProcessContext (CDF Python CS picker workaround)."""
from __future__ import annotations

from typing import Any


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


def resolve_kerberos_controller_service(
    context: Any,
    *,
    krb_descriptor: Any,
    krb_id_descriptor: Any,
    jvm: Any,
) -> Any:
    """KerberosUserService from CS property, else from Kerberos User Service ID."""
    krb_prop = context.getProperty(krb_descriptor)
    if krb_prop is not None and krb_prop.isSet():
        service = krb_prop.asControllerService()
        if service is not None:
            return service

    id_prop = context.getProperty(krb_id_descriptor)
    raw_id = id_prop.getValue() if id_prop is not None else None
    if not (raw_id or "").strip():
        return None

    lookup = controller_service_lookup(context, jvm)
    if lookup is None:
        raise RuntimeError(
            "Kerberos User Service ID is set but this Python ProcessContext "
            "does not expose getControllerServiceLookup — use NiFi 2.11+ or wire "
            "Kerberos User Service when the drop-down works."
        )
    return service_from_id(lookup, raw_id, jvm)


def login_kerberos_user(service: Any) -> Any:
    if not hasattr(service, "createKerberosUser"):
        raise RuntimeError(
            "Kerberos User Service must implement KerberosUserService "
            f"(KerberosPasswordUserService); got {type(service).__name__}"
        )
    krb_user = service.createKerberosUser()
    krb_user.login()
    return krb_user