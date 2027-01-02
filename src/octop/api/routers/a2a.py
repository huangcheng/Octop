"""Authenticated dashboard controls for private A2A peers and invitations."""

from __future__ import annotations

import asyncio
import re
import secrets
import time
from typing import Any, Literal
from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field, SecretStr

from octop.api import a2a_routing
from octop.api.a2a_publications import Publications
from octop.api.deps import get_server, require_permission
from octop.api.routers import a2a_network
from octop.infra.a2a import RUNNER, is_remote
from octop.infra.a2a.access import Policy, redeem, usage_day, valid_link
from octop.infra.a2a.client import peer_headers
from octop.infra.a2a.executor import PUBLISHABLE_KINDS, ExpertExecutor
from octop.infra.a2a.peers import discover, endpoint, load_record, owned, save_record
from octop.infra.agents.manager import AgentCreateSpec
from octop.infra.errors import OctopError
from octop.infra.tailscale.transport import is_tailnet
from octop.infra.users.permissions import user_has_permission
from octop.infra.utils.ssrf_guard import safe_request

public = APIRouter()
router = APIRouter()
experts = require_permission("experts")
connectors = require_permission("connector_custom")
router.include_router(a2a_network.router)
public.include_router(a2a_network.public)


class PeerInput(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    url: str = Field(min_length=1, max_length=2048)
    token: SecretStr | None = None
    code: SecretStr | None = None
    headers: dict[str, SecretStr] = Field(
        default_factory=dict,
        description="Up to eight X- application headers for this peer only. Values are write-only.",
    )

    def custom_headers(self) -> dict[str, str]:
        try:
            return peer_headers({k: v.get_secret_value() for k, v in self.headers.items()})
        except ValueError:
            raise HTTPException(400, "a2a_invalid_headers") from None


class SavePeer(PeerInput):
    name: str = Field(min_length=1, max_length=64)
    agent_id: str | None = None
    source: Literal["friend", "partner", "third_party"] = "third_party"


class Skill(BaseModel):
    id: str
    name: str


class Card(BaseModel):
    tailscale: bool = False
    route: Literal["direct", "relay", "unknown"] | None = None
    name: str
    description: str
    skills: list[Skill]
    verified: bool
    expires_at: int = 0
    policy: Policy | None = None


class Peer(Card):
    header_names: list[str] = Field(default_factory=list)
    favorite: bool = False
    last_used: int = 0
    source: str = "third_party"
    last_check: int = 0
    latency_ms: int | None = None
    status: str = "unknown"
    watch: bool = False
    agent_id: str
    url: str
    enabled: bool


class Invitation(BaseModel):
    policy: Policy = Field(default_factory=Policy)
    pair: bool = False
    label: str = Field(min_length=1, max_length=80)
    skills: list[str] = Field(default_factory=list, max_length=100)


class PublishInput(Invitation):
    network: a2a_routing.Network = Field(
        default="auto",
        description="Prefer verified public HTTPS, use Tailscale when needed, or explicitly choose an address.",
    )


class Link(Invitation):
    tailscale: bool = False
    expires_at: int = 0
    claim_until: int = 0
    usage: dict[str, Any] = Field(default_factory=dict)
    renewal: bool = False
    id: str
    url: str


class Issued(Link):
    token: str | None = None
    code: str | None = None


class Profile(BaseModel):
    agent_id: str
    name: str
    kind: str
    enabled: bool
    links: list[Link]
    listed: bool = False
    summary: str = ""
    requests: list[str] = Field(default_factory=list)


class Directory(BaseModel):
    tailscale_ready: bool = False
    peers: list[Peer]
    experts: list[Profile]


class Dispatch(BaseModel):
    text: str = Field(min_length=1, max_length=32000)
    task_id: str | None = None
    skill: str | None = None


class Job(BaseModel):
    agent_id: str
    key_id: str | None = None
    label: str
    task: dict[str, Any]


class Audit(BaseModel):
    ts: int
    action: str
    target: str | None


def _directory(server: Any, user: Any) -> Directory:
    manager = getattr(server, "tailscale_manager", None)
    result = Directory(
        peers=[], experts=[], tailscale_ready=bool(manager and manager.sharing.origin)
    )
    repos = server.services.repos
    today = usage_day(server.services)
    for row in repos.agent_repo.list_by_user(user.id):
        if row.kind not in PUBLISHABLE_KINDS:
            continue
        _, data = load_record(repos, row)
        info = {"agent_id": row.agent_id, "name": row.name, "enabled": bool(row.enabled)}
        if is_remote(row.agent_id):
            if "peer" in data and user_has_permission(user, "connector_custom"):
                result.peers.append(Peer.model_validate({**data["peer"], **info}))
        else:
            links = [Link(id=k, **v) for k, v in data["links"].items()]
            for link in links:
                if link.usage and link.usage.get("day") != today:
                    link.usage.update(day=today, calls=0)
            result.experts.append(
                Profile(
                    **info,
                    kind=row.kind,
                    listed=data.get("listed", False),
                    summary=data.get("summary", ""),
                    requests=list(data.get("requests", {}).values()),
                    links=links,
                )
            )
    return result


def _publications(request: Request) -> Publications:
    return request.app.state.publications  # type: ignore[no-any-return]


def _credential(body: PeerInput) -> str | None:
    return body.token.get_secret_value().strip() or None if body.token else None


class Claim(BaseModel):
    code: SecretStr
    preview: bool = True


def _redeem(
    server: Any,
    agent: str,
    key: str,
    claim: Claim,
    uid: int | None = None,
    *,
    tailscale: bool = False,
) -> dict[str, Any]:
    repos = server.services.repos
    row = repos.agent_repo.get(agent)
    if not row:
        raise HTTPException(404)
    return redeem(
        repos,
        row,
        key,
        claim.code.get_secret_value(),
        uid=uid,
        preview=claim.preview,
        tailscale=tailscale,
    )


@public.post("/a2a/{agent}/{key}/pair", include_in_schema=False)
async def pair(
    agent: str,
    key: str,
    body: Claim,
    response: Response,
    request: Request,
    server: Any = Depends(get_server),
) -> dict[str, Any]:
    response.headers["Cache-Control"] = "no-store"
    return await asyncio.to_thread(
        _redeem, server, agent, key, body, tailscale=getattr(request.app.state, "tailnet", False)
    )


async def _card(
    body: PeerInput, request: Request, user: Any, server: Any, *, save: bool = False
) -> dict[str, Any]:
    headers = body.custom_headers()
    if body.code and headers:
        raise HTTPException(400, "a2a_invalid_headers")
    private = False
    try:
        address = endpoint(body.url)
        private = is_tailnet(address)
        manager = getattr(server, "tailscale_manager", None)
        sharing = manager.sharing if manager and private else None
        if private and (not sharing or not sharing.enabled):
            raise HTTPException(409, "a2a_tailnet_unavailable")
        if body.code:
            code = body.code.get_secret_value()
            path = urlsplit(address).path
            match = re.fullmatch(r"/a2a/([A-Za-z0-9_-]+)/([0-9a-f]{32})", path)
            if not match or body.token or not re.fullmatch(r"[\w-]{43}", code):
                raise ValueError("invalid invitation")
            claim = Claim(code=body.code, preview=not save)
            if not private and address == str(request.base_url).rstrip("/") + path:
                card = await asyncio.to_thread(_redeem, server, match[1], match[2], claim, user.id)
                card["local"] = True
            else:
                payload = {"code": code, "preview": not save}
                if sharing:
                    response = await sharing.post(address, "pair", json=payload)
                else:
                    response = await safe_request(
                        "POST", address + "/pair", json=payload, timeout=12
                    )
                raw = response.raise_for_status().json()
                card = Card.model_validate(raw).model_dump()
                card["tailscale"] = private
                card["route"] = await sharing.route(address) if sharing else None
                if save:
                    card["token"] = str(raw["token"])
            return card
        info = await discover(address, _credential(body), headers=headers, sharing=sharing)
        if sharing:
            info.update(tailscale=True, route=await sharing.route(address))
        return info
    except HTTPException:
        raise
    except PermissionError:
        raise HTTPException(400, "a2a_key_required") from None
    except Exception:
        if private:
            raise HTTPException(400, "a2a_tailnet_failed") from None
        raise HTTPException(400, "a2a_invite_invalid" if body.code else "a2a_unreachable") from None


@router.get("", summary="List my remote experts and invitations")
async def directory(user: Any = Depends(experts), server: Any = Depends(get_server)) -> Directory:
    return await asyncio.to_thread(_directory, server, user)


@router.post("/discover", summary="Preview a remote expert", dependencies=[Depends(experts)])
async def preview(
    body: PeerInput,
    request: Request,
    user: Any = Depends(connectors),
    server: Any = Depends(get_server),
) -> Card:
    return Card.model_validate(await _card(body, request, user, server))


@router.post(
    "/peers",
    summary="Connect or reconnect a private remote expert",
    dependencies=[Depends(connectors)],
)
async def connect(
    body: SavePeer,
    request: Request,
    user: Any = Depends(experts),
    server: Any = Depends(get_server),
) -> Peer:
    repos = server.services.repos
    manager = server.app_runtime.agent_registry
    try:
        address = endpoint(body.url)
    except ValueError:
        raise HTTPException(400, "a2a_unreachable") from None
    if body.agent_id:
        row = await asyncio.to_thread(owned, repos, body.agent_id, user.id)
        if not is_remote(row.agent_id):
            raise HTTPException(404)
        _, prior = await asyncio.to_thread(load_record, repos, row)
        if prior.get("peer", {}).get("url") != address:
            raise HTTPException(400, "a2a_address_changed")
    else:
        existing = await asyncio.to_thread(repos.agent_repo.list_by_user, user.id)
        if any(item.name == body.name for item in existing):
            raise HTTPException(409, "a2a_duplicate")
        if body.code:
            for item in existing:
                if is_remote(item.agent_id):
                    _, record = await asyncio.to_thread(load_record, repos, item)
                    if record.get("peer", {}).get("url") == address:
                        # Preserve the fresh claim until the owner confirms the update.
                        raise HTTPException(409, "a2a_reconnect")
    started = time.monotonic()
    card = await _card(body, request, user, server, save=True)
    headers = body.custom_headers()
    value = {
        **card,
        "url": address,
        "token": card.get("token") or _credential(body),
        "headers": headers,
        "header_names": list(headers),
        "source": "organization" if card.get("local") else body.source,
        "revision": secrets.token_hex(12),
        "status": "online",
        "last_check": int(time.time()),
        "latency_ms": int(1000 * (time.monotonic() - started)),
    }
    manager.remote_peers.local_app = request.app
    node = getattr(server, "tailscale_manager", None)
    manager.remote_peers.sharing = node.sharing if node else None
    if not body.agent_id:
        row = await manager.create(
            AgentCreateSpec(
                agent_id="a2a-" + secrets.token_hex(8),
                name=body.name,
                user_id=user.id,
                description=card["description"],
                kind="managed",
                config={"managed_runner": RUNNER},
            )
        )

    def persist() -> None:
        old, data = load_record(repos, row)
        if body.agent_id:
            saved = data.get("peer", {})
            for field in ("favorite", "last_used", "watch", "source"):
                if field in saved:
                    value[field] = saved[field]
        data["peer"] = value
        save_record(repos, row, old, data)
        repos.audit_repo.write(actor=str(user.id), action="a2a.connect", target=row.agent_id)

    await asyncio.to_thread(persist)
    manager.remote_peers.forget(row.agent_id)
    return Peer.model_validate(
        {**value, "name": row.name, "enabled": bool(row.enabled), "agent_id": row.agent_id}
    )


@router.delete(
    "/peers/{agent}",
    summary="Remove a remote expert and its connection",
    dependencies=[Depends(connectors)],
)
async def disconnect(
    agent: str, user: Any = Depends(experts), server: Any = Depends(get_server)
) -> dict[str, bool]:
    await asyncio.to_thread(owned, server.services.repos, agent, user.id)
    if not is_remote(agent):
        raise HTTPException(404)
    await server.app_runtime.agent_registry.delete(agent)
    await asyncio.to_thread(
        server.services.audit_repo.write, actor=str(user.id), action="a2a.disconnect", target=agent
    )
    return {"ok": True}


@router.get("/experts/{agent}/skills", summary="List enabled skills available for publication")
async def skills(
    agent: str, user: Any = Depends(experts), server: Any = Depends(get_server)
) -> list[Skill]:
    row = await asyncio.to_thread(owned, server.services.repos, agent, user.id)
    if row.kind != "expert" or not row.enabled:
        return []
    catalog = await ExpertExecutor(server, agent, user.id).enabled_skills()
    return [
        Skill(id=k, name=v.get("display_name") or v.get("name") or k) for k, v in catalog.items()
    ]


@router.post("/experts/{agent}/links", summary="Issue an invitation to one trusted caller")
async def publish(
    agent: str,
    body: PublishInput,
    request: Request,
    response: Response,
    user: Any = Depends(experts),
    server: Any = Depends(get_server),
) -> Issued:
    row = await asyncio.to_thread(owned, server.services.repos, agent, user.id)
    if (
        not body.label.strip()
        or not row.enabled
        or row.kind not in PUBLISHABLE_KINDS
        or is_remote(agent)
    ):
        raise HTTPException(400)
    try:
        body.policy.validate_scope(row.kind, body.skills)
        await ExpertExecutor(server, agent, user.id, kind=row.kind).publish_skills(
            tuple(body.skills)
        )
    except ValueError:
        raise HTTPException(400, "a2a_invalid_skill") from None
    response.headers["Cache-Control"] = "no-store"
    key = secrets.token_hex(16)
    base, private = await a2a_routing.choose_origin(
        request, server, body.network, recipient=body.policy.recipient
    )
    url = base + f"/a2a/{agent}/{key}"
    return Issued.model_validate(
        await _publications(request).change(
            agent,
            user.id,
            key,
            "create",
            url=url,
            label=body.label.strip(),
            skills=body.skills,
            policy=body.policy,
            pair=body.pair,
            tailscale=private,
        )
    )


@router.post(
    "/experts/{agent}/links/{key}/rotate",
    summary="Invalidate the old invitation key and issue a new one",
)
async def rotate(
    agent: str,
    key: str,
    request: Request,
    response: Response,
    pair: bool = False,
    user: Any = Depends(experts),
) -> Issued:
    response.headers["Cache-Control"] = "no-store"
    return Issued.model_validate(
        await _publications(request).change(agent, user.id, key, "rotate", pair=pair)
    )


@router.post(
    "/experts/{agent}/links/{key}/renew",
    summary="Extend a caller's access without changing their credential",
)
async def extend(
    agent: str, key: str, request: Request, user: Any = Depends(experts)
) -> dict[str, bool]:
    await _publications(request).change(agent, user.id, key, "renew")
    return {"ok": True}


@router.delete("/experts/{agent}/links/{key}", summary="Withdraw a caller's access")
async def revoke(
    agent: str, key: str, request: Request, user: Any = Depends(experts)
) -> dict[str, bool]:
    await _publications(request).change(agent, user.id, key, "revoke")
    return {"ok": True}


@router.post(
    "/peers/{agent}/send",
    summary="Send or continue a remote task",
    dependencies=[Depends(connectors)],
)
async def delegate(
    agent: str, body: Dispatch, user: Any = Depends(experts), server: Any = Depends(get_server)
) -> dict[str, Any]:
    try:
        result = await server.app_runtime.agent_registry.remote_peers.submit(
            agent, user.id, body.text, task_id=body.task_id, skill=body.skill
        )
        return dict(result)
    except OctopError:
        raise
    except Exception:
        raise HTTPException(502, "a2a_failed") from None


@router.get("/tasks", summary="List recent tasks for my connected and published experts")
async def jobs(
    request: Request, user: Any = Depends(experts), server: Any = Depends(get_server)
) -> list[Job]:
    catalog = await asyncio.to_thread(_directory, server, user)
    result = []
    publications = _publications(request)
    for expert in catalog.experts:
        for link in expert.links:
            if link.claim_until or not valid_link(link.model_dump()):
                continue
            service = await publications.service(expert.agent_id, link.id, user.id)
            if service:
                for doc in await service.tasks():
                    result.append(
                        Job(
                            agent_id=expert.agent_id,
                            key_id=link.id,
                            label=f"{expert.name} · {link.label}",
                            task=doc,
                        )
                    )
    for peer in catalog.peers:
        await server.app_runtime.agent_registry.remote_peers.restore(peer.agent_id, user.id)
        for doc in reversed(
            server.app_runtime.agent_registry.remote_peers.tasks.get(peer.agent_id, {}).values()
        ):
            result.append(
                Job(
                    agent_id=peer.agent_id,
                    label=peer.name,
                    task={
                        field: doc[field]
                        for field in ("id", "status", "paused", "steps", "input", "interrupted")
                        if field in doc
                    },
                )
            )
    return result


class TaskAction(BaseModel):
    id: str
    key_id: str | None = None
    operation: Literal["get", "cancel", "pause", "resume"] = "get"


@router.post("/tasks/{agent}", summary="Read or cancel an inbound or outbound task")
async def inspect_task(
    agent: str,
    body: TaskAction,
    request: Request,
    user: Any = Depends(experts),
    server: Any = Depends(get_server),
) -> dict[str, Any]:
    cancel = body.operation == "cancel"
    try:
        if body.key_id:
            service = await _publications(request).service(agent, body.key_id, user.id)
            if not service:
                raise HTTPException(404)
            (doc,) = await service.tasks(body.id, cancel=cancel)
            if body.operation in ("pause", "resume"):
                if doc["status"]["state"] not in ("TASK_STATE_SUBMITTED", "TASK_STATE_WORKING"):
                    raise HTTPException(409)
                service.executor.pause(body.id, body.operation == "pause")
                doc["paused"] = service.executor.is_paused(body.id)
        elif user_has_permission(user, "connector_custom"):
            if body.operation in ("pause", "resume"):
                await a2a_network.remote_control(
                    server,
                    agent,
                    user.id,
                    a2a_network.Control(action=body.operation, task_id=body.id),
                )
            doc = await server.app_runtime.agent_registry.remote_peers.query(
                agent, user.id, body.id, cancel=cancel
            )
        else:
            raise HTTPException(403)
        if cancel:
            await asyncio.to_thread(
                server.services.audit_repo.write,
                actor=str(user.id),
                action="a2a.cancel",
                target=agent,
            )
        return dict(doc)
    except (HTTPException, OctopError):
        raise
    except Exception:
        raise HTTPException(502, "a2a_failed") from None


@router.get("/activity", summary="Show my recent A2A activity")
async def activity(user: Any = Depends(experts), server: Any = Depends(get_server)) -> list[Audit]:
    rows = await asyncio.to_thread(server.services.audit_repo.query, actor=str(user.id), limit=100)
    return [
        Audit(ts=r.ts, action=r.action, target=r.target)
        for r in rows
        if r.action.startswith("a2a.")
    ]


class Alert(BaseModel):
    agent_id: str
    label: str
    kind: str
    task_id: str = ""
    timestamp: str = ""


@router.post("/monitor", summary="Refresh recent remote work and pending collaboration alerts")
async def monitor(
    request: Request, user: Any = Depends(experts), server: Any = Depends(get_server)
) -> list[Alert]:
    directory = await asyncio.to_thread(_directory, server, user)
    alerts = []
    runtime = server.app_runtime.agent_registry.remote_peers
    semaphore = asyncio.Semaphore(4)

    async def refresh(peer: Peer) -> None:
        if not peer.enabled:
            return
        async with semaphore:
            await runtime.restore(peer.agent_id, user.id)
            if peer.watch:
                result = await a2a_network.probe(server, peer.agent_id, user.id)
                if result["status"] in {"online", "public"}:
                    alerts.append(Alert(agent_id=peer.agent_id, label=peer.name, kind="available"))
            for tid, doc in list(runtime.tasks.get(peer.agent_id, {}).items()):
                if doc["status"]["state"] in {"TASK_STATE_SUBMITTED", "TASK_STATE_WORKING"}:
                    try:
                        async with asyncio.timeout(6):
                            await runtime.query(peer.agent_id, user.id, tid)
                    except Exception:
                        break

    await asyncio.gather(*(refresh(p) for p in directory.peers), return_exceptions=True)
    for profile in directory.experts:
        if profile.requests or any(link.renewal for link in profile.links):
            alerts.append(Alert(agent_id=profile.agent_id, label=profile.name, kind="access"))
    for job in await jobs(request, user, server):
        state = job.task["status"]["state"]
        if state in {
            "TASK_STATE_AUTH_REQUIRED",
            "TASK_STATE_INPUT_REQUIRED",
            "TASK_STATE_COMPLETED",
            "TASK_STATE_FAILED",
            "TASK_STATE_REJECTED",
        }:
            alerts.append(
                Alert(
                    agent_id=job.agent_id,
                    label=job.label,
                    kind=state.removeprefix("TASK_STATE_"),
                    task_id=job.task["id"],
                    timestamp=job.task["status"].get("timestamp", ""),
                )
            )
    return alerts
