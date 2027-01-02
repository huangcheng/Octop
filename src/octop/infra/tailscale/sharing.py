"""Opt-in private expert sharing on the plugin-owned Tailscale node."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager, AsyncExitStack
from typing import Any

import httpx

from octop.infra.tailscale.paths import TailscalePaths
from octop.infra.tailscale.transport import (
    PORT,
    TailnetTransport,
    checked_target,
    peer_address,
    publication_origin,
)

logger = logging.getLogger(__name__)
SETTING = "tailscale.a2a"
Listener = Callable[[], AbstractAsyncContextManager[int]]


async def _terminate(process: asyncio.subprocess.Process) -> None:
    if process.returncode is None:
        with contextlib.suppress(ProcessLookupError):
            process.terminate()
        try:
            await asyncio.wait_for(process.wait(), timeout=3)
        except TimeoutError:
            with contextlib.suppress(ProcessLookupError):
                process.kill()
            await process.wait()


class Sharing:
    """Both directions require the local lease. Never alter unrelated Serve rules."""

    def __init__(self, paths: TailscalePaths, status: Callable[[], dict[str, Any]]) -> None:
        self.paths = paths
        self._status = status
        self.listener: Listener | None = None
        self._origin: str | None = None
        self._process: asyncio.subprocess.Process | None = None
        self._stack = AsyncExitStack()
        self._lock = asyncio.Lock()
        self.enabled = False
        self.issue: str | None = None

    @property
    def origin(self) -> str | None:
        if self.enabled and self._process and self._process.returncode is None:
            return self._origin
        return None

    async def close(self) -> None:
        async with self._lock:
            self.enabled = False
            self.issue = None
            self._origin = None
            self._process = None
            await self._stack.aclose()

    async def refresh(self) -> None:
        async with self._lock:
            if not self.enabled or not self.listener:
                return
            try:
                raw = await asyncio.to_thread(self._status)
                origin = publication_origin(raw)
                if origin and origin == self.origin:
                    return
                self._origin = None
                await self._stack.aclose()
                if not origin:
                    self.issue = "https" if raw.get("BackendState") == "Running" else "offline"
                    return
                async with AsyncExitStack() as stack:
                    port = await stack.enter_async_context(self.listener())
                    # A foreground Serve session is removed by tailscaled on CLI exit.
                    proc = await asyncio.create_subprocess_exec(
                        str(self.paths.tailscale),
                        f"--socket={self.paths.socket_path}",
                        "serve",
                        f"--https={PORT}",
                        f"http://127.0.0.1:{port}",
                        stdin=asyncio.subprocess.DEVNULL,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.STDOUT,
                    )
                    stack.push_async_callback(_terminate, proc)
                    assert proc.stdout
                    async with asyncio.timeout(8):
                        while line := await proc.stdout.readline():
                            if line.strip().rstrip(b"/") == origin.encode("ascii"):
                                break
                        else:
                            raise RuntimeError("Serve did not start")
                    self._stack = stack.pop_all()
                    self._process = proc
                    self._origin = origin
                    self.issue = None
            except Exception:
                self._origin = None
                await self._stack.aclose()
                self.issue = "serve"
                logger.warning("Tailscale expert listener unavailable", exc_info=True)

    async def _peer(self, url: str) -> tuple[str, str]:
        if not self.enabled:
            raise ValueError("Private collaboration disabled")
        target = checked_target(url)
        raw = await asyncio.to_thread(self._status)
        if not self.enabled:
            raise ValueError("Private collaboration disabled")
        return peer_address(raw, target.host)

    async def route(self, url: str) -> str:
        try:
            _, route = await self._peer(url)
            return route
        except Exception:
            return "unknown"

    async def transport(self, url: str) -> httpx.AsyncBaseTransport:
        address, _ = await self._peer(url)
        return await asyncio.to_thread(
            TailnetTransport, checked_target(url), self.paths.socket_path, address
        )

    async def post(self, url: str, operation: str, **kwargs: Any) -> httpx.Response:
        async with httpx.AsyncClient(
            transport=await self.transport(url), trust_env=False, timeout=15
        ) as client:
            return await client.post(f"{url}/{operation}", **kwargs)
