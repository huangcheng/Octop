"""Dial an Octop peer through this installation's userspace tailscaled."""

from __future__ import annotations

import asyncio
import ipaddress
import re
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import httpx
from httpcore._backends.auto import AutoBackend
from httpcore._backends.base import SOCKET_OPTION, AsyncNetworkStream

# Dedicated to the plugin's HTTPS listener, never used as a generic tailnet proxy.
PORT = 18443
_HOST = re.compile(r"[a-z0-9-]+\.[a-z0-9-]+\.ts\.net")
_PATH = re.compile(r"/a2a/[A-Za-z0-9_-]+/[a-f0-9]{32}")


def is_tailnet(url: str) -> bool:
    target = httpx.URL(url)
    return target.host.endswith(".ts.net") and target.port == PORT


def checked_target(url: str) -> httpx.URL:
    target = httpx.URL(url)
    if (
        target.scheme != "https"
        or target.port != PORT
        or target.userinfo
        or target.query
        or target.fragment
        or not _HOST.fullmatch(target.host)
        or not _PATH.fullmatch(target.raw_path.decode("ascii"))
    ):
        raise ValueError("Invalid tailnet expert URL")
    return target


def publication_origin(raw: dict[str, Any]) -> str | None:
    host = str((raw.get("Self") or {}).get("DNSName", "")).rstrip(".").lower()
    if raw.get("BackendState") != "Running" or not _HOST.fullmatch(host):
        return None
    if host not in (raw.get("CertDomains") or []):
        return None
    return f"https://{host}:{PORT}"


def peer_address(raw: dict[str, Any], host: str) -> tuple[str, str]:
    """Resolve only actual nodes, excluding self, advertised subnets and exit routes."""
    if raw.get("BackendState") != "Running":
        raise ValueError("Tailnet disconnected")
    for node in (raw.get("Peer") or {}).values():
        if str(node.get("DNSName", "")).rstrip(".").lower() != host:
            continue
        if node.get("Expired") or not node.get("Online"):
            break
        route = "unknown"
        if node.get("CurAddr"):
            route = "direct"
        elif node.get("PeerRelay") or (node.get("Active") and node.get("Relay")):
            route = "relay"
        for value in node.get("TailscaleIPs") or []:
            ip = ipaddress.ip_address(value)
            if ip in ipaddress.ip_network("100.64.0.0/10") or ip in ipaddress.ip_network(
                "fd7a:115c:a1e0::/48"
            ):
                return str(ip), route
    raise ValueError("Unknown tailnet peer")


class _Dial(AutoBackend):
    def __init__(self, socket: Path, host: str, address: str) -> None:
        super().__init__()
        self.socket = socket
        self.host = host
        self.address = address

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[SOCKET_OPTION] | None = None,
    ) -> AsyncNetworkStream:
        if (host, port) != (self.host, PORT):
            raise ValueError("Tailnet origin changed")
        # Mirror Tailscale LocalAPI DialTCP. After the protocol upgrade httpcore
        # starts TLS with the original MagicDNS name, preserving SNI and trust.
        async with asyncio.timeout(min(timeout or 12, 12)):
            stream = await self.connect_unix_socket(str(self.socket))
            try:
                # tailscaled checks the Connection value for lowercase "upgrade" literally.
                await stream.write(
                    (
                        "POST /localapi/v0/dial HTTP/1.1\r\nHost: local-tailscaled.sock\r\n"
                        "Connection: upgrade\r\nUpgrade: ts-dial\r\nContent-Length: 0\r\n"
                        f"Dial-Network: tcp\r\nDial-Host: {self.address}\r\nDial-Port: {PORT}\r\n\r\n"
                    ).encode("ascii")
                )
                response = bytearray()
                while not response.endswith(b"\r\n\r\n"):
                    block = await stream.read(4096)
                    if not block or len(response) + len(block) > 16384:
                        raise ValueError("Invalid tailscaled response")
                    response.extend(block)
                lines = response.lower().split(b"\r\n")
                if not lines[0].startswith(b"http/1.1 101 ") or b"upgrade: ts-dial" not in lines:
                    raise ValueError("Tailnet dial refused")
                return stream
            except BaseException:
                await stream.aclose()
                raise


class TailnetTransport(httpx.AsyncHTTPTransport):
    """Scope a connection to one invitation, including subsequent card endpoints."""

    def __init__(self, target: httpx.URL, socket: Path, address: str) -> None:
        super().__init__(trust_env=False)
        self._target = target
        self._pool._network_backend = _Dial(socket, target.host, address)

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        url = request.url
        if (
            url.scheme != "https"
            or url.host != self._target.host
            or url.port != PORT
            or url.userinfo
            or not (url.path + "/").startswith(self._target.path + "/")
            or ".." in url.path.split("/")
        ):
            raise ValueError("Tailnet invitation changed")
        return await super().handle_async_request(request)
