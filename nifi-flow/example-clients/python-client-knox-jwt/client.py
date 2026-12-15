#!/usr/bin/env python3
"""Query OpenSearch cluster state through Apache Knox with a Knox-issued JWT.

OpenSearch is published by the Knox service ``opensearch`` on the
``cdp-proxy-token`` topology, which accepts a Knox-issued JWT:
    {gateway}/{gateway-name}/cdp-proxy-token/opensearch/_cluster/state

``gateway-name`` is ``gateway`` on premises. On public cloud it is the
cluster name.

Pass a JWT that Knox has already issued. The client sends it on the
OpenSearch request as ``Authorization: Bearer <jwt>``.

Example
-------
    export KNOX_JWT=eyJ...
    python3 client.py \\
        --gateway https://knox.example.com:8443 \\
        --ca-cert /path/to/knox-ca.pem

Pass the self-signed root that issued the gateway certificate as
``--ca-cert``. The gateway sends the intermediates during the handshake.
For a Let's Encrypt staging certificate, that root is
``(STAGING) Pretend Pear X1``:
    https://letsencrypt.org/certs/staging/letsencrypt-stg-root-x1.pem

``--partial-chain`` is the alternative when the CA file contains the
gateway chain but not that root. That matches ``curl --cacert``.
"""

from __future__ import annotations

import argparse
import json
import os
import ssl
import sys
from typing import Any
from urllib.parse import urljoin

import requests
from requests.adapters import HTTPAdapter


TOPOLOGY = "cdp-proxy-token"
SERVICE = "opensearch"
DEFAULT_METRICS = "version,cluster_manager_node,nodes,blocks"


class PartialChainAdapter(HTTPAdapter):
    """Verify TLS the way ``curl --cacert`` does."""

    def build_connection_pool_key_attributes(self, request, verify, cert=None):
        host_params, pool_kwargs = super().build_connection_pool_key_attributes(request, verify, cert)
        if not verify:
            return host_params, pool_kwargs
        if not hasattr(ssl, "VERIFY_X509_PARTIAL_CHAIN"):
            raise RuntimeError("Partial chain verification requires Python 3.10 or newer.")
        if isinstance(verify, str) and os.path.isdir(verify):
            context = ssl.create_default_context(capath=verify)
            pool_kwargs.pop("ca_cert_dir", None)
        elif isinstance(verify, str):
            context = ssl.create_default_context(cafile=verify)
            pool_kwargs.pop("ca_certs", None)
        else:
            context = ssl.create_default_context()
        context.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN
        pool_kwargs["ssl_context"] = context
        return host_params, pool_kwargs


class KnoxOpenSearchClient:
    """OpenSearch REST client that authenticates through Apache Knox."""

    def __init__(
        self,
        gateway: str,
        *,
        service: str = SERVICE,
        gateway_name: str = "gateway",
        ca_cert: str | bool = True,
        partial_chain: bool = False,
        timeout: float = 60.0,
    ) -> None:
        self.gateway = gateway.rstrip("/") + "/"
        self.topology = TOPOLOGY
        self.service = service
        self.gateway_name = gateway_name.strip("/")
        self.timeout = timeout
        self.session = requests.Session()
        self.session.verify = ca_cert
        self.session.headers["Accept"] = "application/json"
        if partial_chain:
            if ca_cert is False:
                raise ValueError("Partial chain verification requires certificate verification.")
            self.session.mount("https://", PartialChainAdapter())

    def cluster_state(
        self,
        jwt: str,
        *,
        metric: str = DEFAULT_METRICS,
        local: bool = False,
    ) -> dict[str, Any]:
        path = "_cluster/state" if metric in ("", "_all") else f"_cluster/state/{metric}"
        response = self.session.get(
            self._url(self.topology, self.service, path),
            headers={"Authorization": f"Bearer {jwt}"},
            params={"local": str(local).lower()},
            timeout=self.timeout,
        )
        self._raise_for_status(response, "OpenSearch cluster state request failed")
        return response.json()

    def get(self, jwt: str, path: str, **kwargs: Any) -> requests.Response:
        return self.session.get(
            self._url(self.topology, self.service, path),
            headers={"Authorization": f"Bearer {jwt}"},
            timeout=self.timeout,
            **kwargs,
        )

    def _url(self, *parts: str) -> str:
        suffix = "/".join(part.strip("/") for part in (self.gateway_name, *parts) if part)
        return urljoin(self.gateway, suffix)

    @staticmethod
    def _raise_for_status(response: requests.Response, message: str) -> None:
        if response.ok:
            return
        detail = response.text.strip().replace("\n", " ")
        if len(detail) > 500:
            detail = detail[:500] + "..."
        location = f" {response.url}" if response.url else ""
        body = f" {detail}" if detail else ""
        raise RuntimeError(f"{message}: HTTP {response.status_code}{location}{body}")


def _summarize(state: dict[str, Any]) -> dict[str, Any]:
    nodes = state.get("nodes") or {}
    summary: dict[str, Any] = {
        "cluster_name": state.get("cluster_name"),
        "cluster_uuid": state.get("cluster_uuid"),
        "state_version": state.get("version"),
        "state_uuid": state.get("state_uuid"),
        "cluster_manager_node": state.get("cluster_manager_node") or state.get("master_node"),
        "node_count": len(nodes),
        "nodes": [
            {
                "id": node_id,
                "name": info.get("name"),
                "roles": info.get("roles"),
                "transport_address": info.get("transport_address"),
            }
            for node_id, info in nodes.items()
        ],
    }
    if "blocks" in state:
        summary["blocks"] = state["blocks"]
    return summary


def _env_flag(name: str) -> bool:
    return os.environ.get(name, "").strip().lower() in {"1", "true", "yes", "on"}


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Query OpenSearch cluster state through Apache Knox "
            f"({TOPOLOGY} / {SERVICE}) using a Knox-issued JWT."
        )
    )
    parser.add_argument(
        "--gateway",
        default=os.environ.get("KNOX_GATEWAY", "https://localhost:8443"),
        help="Knox gateway base URL (env: KNOX_GATEWAY). Default: https://localhost:8443",
    )
    parser.add_argument(
        "--jwt",
        default=os.environ.get("KNOX_JWT"),
        help="Knox-issued JWT (env: KNOX_JWT).",
    )
    parser.add_argument("--service", default=SERVICE, help=f"Knox service name. Default: {SERVICE}")
    parser.add_argument(
        "--gateway-name",
        default=os.environ.get("KNOX_GATEWAY_NAME", "gateway"),
        help=(
            "Knox context path in front of the topology. On premises this is gateway. "
            "On public cloud this is the cluster name. Env: KNOX_GATEWAY_NAME. Default: gateway"
        ),
    )
    parser.add_argument(
        "--metric",
        default=DEFAULT_METRICS,
        help=f"Cluster state metrics. Use _all for the full document. Default: {DEFAULT_METRICS}",
    )
    parser.add_argument("--local", action="store_true", help="Read cluster state from the local OpenSearch node.")
    parser.add_argument("--ca-cert", default=os.environ.get("KNOX_CA_CERT"), help="PEM file for the Knox CA.")
    parser.add_argument(
        "--partial-chain",
        action="store_true",
        default=_env_flag("KNOX_PARTIAL_CHAIN"),
        help=(
            "Trust an intermediate certificate in the CA file when the self-signed root is absent "
            "(env: KNOX_PARTIAL_CHAIN=1). This matches curl --cacert."
        ),
    )
    parser.add_argument("--insecure", action="store_true", help="Do not verify the Knox TLS certificate.")
    parser.add_argument("--timeout", type=float, default=60.0, help="HTTP timeout in seconds. Default: 60")
    parser.add_argument("--raw", action="store_true", help="Print the cluster state JSON unchanged.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if not args.jwt:
        print("Provide a Knox-issued JWT with --jwt or KNOX_JWT.", file=sys.stderr)
        return 2
    if args.insecure and args.ca_cert:
        print("Use either --ca-cert or --insecure.", file=sys.stderr)
        return 2
    if args.insecure and args.partial_chain:
        print("Use either --partial-chain or --insecure.", file=sys.stderr)
        return 2

    verify: str | bool = False if args.insecure else (args.ca_cert or True)
    client = KnoxOpenSearchClient(
        args.gateway,
        service=args.service,
        gateway_name=args.gateway_name,
        ca_cert=verify,
        partial_chain=args.partial_chain,
        timeout=args.timeout,
    )
    state = client.cluster_state(args.jwt, metric=args.metric, local=args.local)
    payload = state if args.raw else _summarize(state)
    json.dump(payload, sys.stdout, indent=2, sort_keys=True)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except requests.RequestException as exc:
        print(f"Request to Knox failed: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
    except RuntimeError as exc:
        print(exc, file=sys.stderr)
        raise SystemExit(1) from exc