"""Public-first selection and isolation of private Octop invitations."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi import HTTPException

from octop.api import a2a_routing
from octop.infra.tailscale import transport
from octop.infra.tailscale.paths import TailscalePaths
from octop.infra.tailscale.sharing import Sharing

HOST = "review.demo.ts.net"
ORIGIN = f"https://{HOST}:18443"
URL = ORIGIN + "/a2a/expert/" + "a" * 32


@pytest.mark.parametrize("outcome", ["verified", "wrong", "timeout", "blocked"])
async def test_selects_public_only_for_own_reachable_instance(monkeypatch, outcome):
    server = Mock()
    server.config.public_base_url = "https://public.example/"
    server.tailscale_manager.sharing.origin = ORIGIN
    server.services.repos.secret_repo.get_or_create.return_value = b"fixture"
    request = SimpleNamespace(base_url="http://localhost:8080/")

    async def fetch(url, **options):
        assert url.startswith("https://public.example/a2a/.well-known/octop-reachability/")
        assert options == {"max_bytes": 32, "timeout": 2.5, "max_redirects": 0}
        if outcome == "timeout":
            raise TimeoutError
        if outcome == "blocked":
            raise ValueError("private address")
        nonce = url.rsplit("/", 1)[1]
        proof = await a2a_routing.reachability(nonce, server)
        return url, proof, proof.body if outcome == "verified" else b"wrong"

    check = AsyncMock(side_effect=fetch)
    monkeypatch.setattr(a2a_routing, "safe_get_limited", check)
    selected = await a2a_routing.choose_origin(request, server, "auto", recipient="")
    assert selected == (
        ("https://public.example", False) if outcome == "verified" else (ORIGIN, True)
    )
    assert await a2a_routing.choose_origin(request, server, "tailscale", recipient="") == (
        ORIGIN,
        True,
    )
    assert await a2a_routing.choose_origin(request, server, "auto", recipient="alice") == (
        "http://localhost:8080",
        False,
    )
    assert await a2a_routing.choose_origin(request, server, "current", recipient="") == (
        "http://localhost:8080",
        False,
    )
    server.tailscale_manager.sharing.origin = None
    with pytest.raises(HTTPException) as error:
        await a2a_routing.choose_origin(request, server, "tailscale", recipient="")
    assert error.value.status_code == 409
    check.assert_awaited_once()


@pytest.mark.parametrize(
    "bad",
    [
        URL.replace(HOST, "foreign.example"),
        URL.replace(":18443", ":443"),
        URL.replace("https:", "http:"),
        URL + "/control",
        URL + "?token=bad",
        ORIGIN + "/api/users",
        URL.replace(HOST, "user@" + HOST),
    ],
)
def test_private_transport_rejects_unscoped_targets(bad):
    with pytest.raises(ValueError):
        transport.checked_target(bad)


def test_actual_online_peer_and_route_required():
    node = {"DNSName": HOST + ".", "Online": True, "TailscaleIPs": ["100.120.0.7"], "Relay": "hkg"}
    raw = {"Self": node, "Peer": {}, "BackendState": "Running"}
    assert not transport.publication_origin(raw)
    raw["CertDomains"] = [HOST]
    assert transport.publication_origin(raw) == ORIGIN
    with pytest.raises(ValueError):
        transport.peer_address(raw, HOST)
    raw["Peer"]["id"] = node
    assert transport.peer_address(raw, HOST) == ("100.120.0.7", "unknown")
    node["Active"] = True
    assert transport.peer_address(raw, HOST)[1] == "relay"
    node["CurAddr"] = "direct"
    assert transport.peer_address(raw, HOST)[1] == "direct"
    node["TailscaleIPs"] = ["127.0.0.1", "10.1.1.9", "192.0.2.1"]
    with pytest.raises(ValueError):
        transport.peer_address(raw, HOST)


async def test_tailnet_dial_is_pinned_and_refuses_fallback(tmp_path, monkeypatch):
    stream = AsyncMock()
    stream.read.side_effect = [
        b"HTTP/1.1 101 Switching Protocols\r\n",
        b"Upgrade: ts-dial\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nDial-Self: true\r\n\r\n",
    ]
    socket = tmp_path / "node.sock"
    dial = transport._Dial(socket, HOST, "100.100.1.9")
    open_stream = AsyncMock(return_value=stream)
    monkeypatch.setattr(dial, "connect_unix_socket", open_stream)
    assert await dial.connect_tcp(HOST, 18443) is stream
    open_stream.assert_awaited_once_with(str(socket))
    data = stream.write.await_args.args[0]
    assert b"\r\nConnection: upgrade\r\nUpgrade: ts-dial\r\n" in data
    assert b"Dial-Host: 100.100.1.9\r\nDial-Port: 18443" in data and b"Authorization" not in data
    for host, port in [(HOST, 443), ("elsewhere.invalid", 18443), (HOST, 18443)]:
        with pytest.raises(ValueError):
            await dial.connect_tcp(host, port)
    stream.aclose.assert_awaited_once()
    assert open_stream.await_count == 2


async def test_serve_is_opt_in_scoped_and_torn_down(monkeypatch, tmp_path):
    from contextlib import asynccontextmanager

    raw = {"Self": {"DNSName": HOST + "."}, "BackendState": "Running"}
    share = Sharing(TailscalePaths(tmp_path), lambda: raw)
    closed = []

    @asynccontextmanager
    async def listener():
        try:
            yield 3456
        finally:
            closed.append(True)

    share.listener = listener
    proc = Mock(returncode=None, wait=AsyncMock(return_value=0))
    proc.stdout.readline = AsyncMock(
        side_effect=[b"Available within your tailnet:\n", ORIGIN.encode() + b"\n"]
    )
    start = AsyncMock(return_value=proc)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", start)
    await share.refresh()
    assert not share.origin
    with pytest.raises(ValueError):
        await share.transport(URL)
    share.enabled = True
    await share.refresh()
    assert share.issue == "https" and not share.origin
    start.assert_not_called()
    raw["CertDomains"] = [HOST]
    await share.refresh()
    await share.refresh()
    start.assert_awaited_once()
    assert start.await_args.args[2:] == ("serve", "--https=18443", "http://127.0.0.1:3456")
    assert share.origin == ORIGIN and not closed
    await share.close()
    assert not share.origin and not share.enabled and closed
    proc.terminate.assert_called_once()
