"""Choose the address once, before issuing a credential or sending user content."""

from __future__ import annotations

import asyncio
import hmac
import secrets
from typing import Any, Literal

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request, Response

from octop.api.deps import get_server, require_database
from octop.infra.utils.ssrf_guard import safe_get_limited

Network = Literal["auto", "current", "tailscale"]
public = APIRouter()
_PATH = "/a2a/.well-known/octop-reachability"


def _proof(server: Any, nonce: str) -> bytes:
    key = server.services.repos.secret_repo.get_or_create("a2a.reachability", secrets.token_bytes)
    return hmac.digest(key, nonce.encode("ascii"), "sha256")


@public.get(_PATH + "/{nonce}", include_in_schema=False)
async def reachability(nonce: str, server: Any = Depends(get_server)) -> Response:
    if len(nonce) != 32 or not nonce.isascii() or not nonce.isalnum():
        raise HTTPException(404)
    require_database(server)
    return Response(
        await asyncio.to_thread(_proof, server, nonce),
        media_type="application/octet-stream",
        headers={"Cache-Control": "no-store"},
    )


async def reachable(server: Any, origin: str) -> bool:
    """A DNS answer or a generic 200 from a reverse proxy isn't a working A2A route."""
    try:
        target = httpx.URL(origin)
        if (
            target.scheme != "https"
            or target.userinfo
            or target.query
            or target.fragment
            or target.path != "/"
            or not target.host
            or target.host.endswith(".ts.net")
        ):
            return False
        nonce = secrets.token_hex(16)
        async with asyncio.timeout(3):
            _, _, body = await safe_get_limited(
                f"{origin}{_PATH}/{nonce}", max_bytes=32, timeout=2.5, max_redirects=0
            )
            expected = await asyncio.to_thread(_proof, server, nonce)
        return hmac.compare_digest(body, expected)
    except (ValueError, httpx.HTTPError, httpx.InvalidURL, TimeoutError, OSError):
        return False


async def choose_origin(
    request: Request, server: Any, network: Network, *, recipient: str
) -> tuple[str, bool]:
    current = str(request.base_url).rstrip("/")
    # Named recipients are local accounts, redeemed only by the same installation.
    if recipient and network == "tailscale":
        raise HTTPException(400, "a2a_tailnet_recipient")
    if network == "current" or recipient:
        return current, False
    manager = getattr(server, "tailscale_manager", None)
    private = manager.sharing.origin if manager else None
    if network == "tailscale":
        if not private:
            raise HTTPException(409, "a2a_tailnet_unavailable")
        return private, True
    configured = getattr(getattr(server, "config", None), "public_base_url", "")
    if not isinstance(configured, str):
        configured = ""
    candidate = configured.rstrip("/") or current
    if (private or configured) and await reachable(server, candidate):
        return candidate, False
    if private:
        return private, True
    # Preserve local / intranet and same-instance workflows without a plugin.
    return current, False
