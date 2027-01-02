"""A dedicated loopback backend for the managed Tailscale Serve session."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import APIRouter, FastAPI, Request
from starlette.responses import PlainTextResponse, Response
from starlette.types import Receive, Scope, Send
from uvicorn import Config
from uvicorn.protocols.http.h11_impl import H11Protocol
from uvicorn.server import ServerState

from octop.i18n import tr
from octop.infra.errors import OctopError
from octop.infra.tailscale.sharing import Sharing
from octop.infra.utils.locale import resolve_request_locale


def private_app(server: Any, publications: Any, routes: APIRouter) -> FastAPI:
    app = FastAPI(openapi_url=None, docs_url=None, redoc_url=None)
    app.state.octop_server = server
    app.state.publications = publications
    app.state.tailnet = True
    app.include_router(routes)
    app.mount("/a2a/{agent_id}/{key_id}", publications)

    @app.exception_handler(OctopError)
    async def unavailable(_: Any, exc: OctopError) -> Response:
        return Response(status_code=404)

    @app.get("/join-expert")
    async def join(request: Request) -> Response:
        # The fragment with the one-use secret never reaches this server.
        return PlainTextResponse(
            tr("a2a_web.private_invitation", resolve_request_locale(request)),
            headers={"Cache-Control": "no-store", "Referrer-Policy": "no-referrer"},
        )

    return app


@asynccontextmanager
async def listen(app: FastAPI, sharing: Sharing) -> AsyncIterator[int]:
    async def guarded(scope: Scope, receive: Receive, send: Send) -> None:
        if not sharing.origin:
            await Response(status_code=404)(scope, receive, send)
            return
        await app(scope, receive, send)

    # No second process signal handler or application lifespan. The host owns both.
    config = Config(
        guarded, log_config=None, proxy_headers=False, ws="none", lifespan="off", interface="asgi3"
    )
    config.load()
    state = ServerState()
    loop = asyncio.get_running_loop()

    def protocol() -> H11Protocol:
        instance = H11Protocol(config, state, {}, _loop=loop)
        instance.access_log = False
        return instance

    listener = await loop.create_server(protocol, "127.0.0.1", 0)
    try:
        yield listener.sockets[0].getsockname()[1]
    finally:
        listener.close()
        await listener.wait_closed()
        for connection in list(state.connections):
            connection.shutdown()
        for task in list(state.tasks):
            task.cancel()
        await asyncio.gather(*state.tasks, return_exceptions=True)
