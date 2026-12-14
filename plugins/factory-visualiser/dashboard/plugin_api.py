"""The existing Hermes Webapp gate is the only login."""

import asyncio
import os
from pathlib import Path

import httpx
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse

from gateway.owner_identity import host_owner_subject, principal_subject
from hermes_cli.gateway_client import connect_gateway
from hermes_cli.gateway_runtime import discover_gateway_endpoint, gateway_profile_home
from hermes_cli.plugin_isolation import import_user_code
from persistence.authority.bindings import local_session_id

_roster = import_user_code(Path(__file__).with_name("roster.py"), "factory_visualiser_roster")
if _roster is None:
    raise ImportError("Cannot load the bundled Factory Visualiser roster")
roster = _roster
router = APIRouter()


async def acquire(request: Request, board: str) -> dict:
    # Call only stock read endpoints in the same ASGI app. Let their own Webapp
    # authorization run with the existing cookies; never dial a request-supplied host.
    address = (request.client.host, 0) if request.client else ("", 0)
    transport = httpx.ASGITransport(app=request.app, client=address)
    async with httpx.AsyncClient(transport=transport, base_url=str(request.base_url),
                                 headers={"cookie": request.headers.get("cookie", "")}) as web:
        async def board_read(path, **params):
            response = await web.get("/api/plugins/kanban" + path, params=params)
            response.raise_for_status()
            return response.json()

        async def read_owner(sid, request_id):
            home = gateway_profile_home(request.app.state.webapp_home)
            discovery = await asyncio.to_thread(discover_gateway_endpoint, home)
            endpoint = discovery.endpoint
            if discovery.state != "ready" or endpoint is None:
                return "unknown"
            if sid != local_session_id(endpoint.profile_id, host_owner_subject(), request_id):
                return "unknown"
            # Passing a discovered endpoint cannot start or replace an owner.
            async with connect_gateway(endpoint=endpoint, max_size=2 * 1024 * 1024) as client:
                runtime = await client.rpc("runtime.describe")
                if (runtime["profile_id"], runtime["instance_id"], runtime["authority_epoch"]) != (
                    endpoint.profile_id, endpoint.instance_id, endpoint.authority_epoch,
                ):
                    return "unknown"
                return await roster.owner_status(client.rpc, endpoint.profile_id,
                                                 endpoint.authority_epoch, sid, request_id)

        return await roster.snapshot(board, board_read, read_owner)


@router.get("/snapshot")
async def private_snapshot(request: Request):
    state = request.app.state
    session = getattr(request.state, "session", None)
    if not getattr(state, "auth_required", False) or getattr(state, "ui_surface", None) != "webapp" or session is None:
        raise HTTPException(401, "Unauthorized")
    subject = principal_subject({"user_id": session.user_id, "provider": session.provider, "issuer": session.issuer})
    if subject != host_owner_subject():
        raise HTTPException(403, "Forbidden")
    board = os.environ.get("HERMES_FACTORY_VISUALISER_BOARD", "")
    try:
        async with asyncio.timeout(5):
            data = await acquire(request, board)
    except Exception:
        # Never put raw owner, transport, or board exception details in the response.
        data = roster.unavailable()
    return JSONResponse(data, headers={"Cache-Control": "private, no-store"})
