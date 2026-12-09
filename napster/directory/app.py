"""The directory server: a central index of files and live peers (never file data)."""

from __future__ import annotations

import logging
import time
from typing import Callable

from fastapi import FastAPI, HTTPException, Query, Request
from pydantic import BaseModel

from napster.config import Settings
from napster.activity import ActivityLog
from napster.directory.activity import DirectoryActivityMiddleware
from napster.directory.db import DirectoryDB
from napster.manifest import Manifest

log = logging.getLogger("napster.directory")


class RegisterRequest(BaseModel):
    peer_id: str
    address: str
    files: list[dict] = []


def create_app(db_path: str, settings: Settings | None = None, clock: Callable[[], float] = time.time) -> FastAPI:
    """Build the directory app. `clock` is injectable so tests can move time forward."""
    settings = settings or Settings.from_env()
    ttl = settings.peer_ttl_s
    db = DirectoryDB(db_path)
    app = FastAPI(title="Napster directory")
    activity = ActivityLog(capacity=4096)
    app.state.activity = activity
    app.add_middleware(DirectoryActivityMiddleware, activity=activity)

    @app.get("/activity")
    def commands(after: int = Query(0, ge=0), limit: int = Query(200, ge=1, le=1000)):
        return activity.read(after, limit)

    @app.post("/peers/register")
    def register(req: RegisterRequest, request: Request):
        request.state.peer_id = req.peer_id
        request.state.command_details = {"files": [str(f.get("name", "?")) for f in req.files]}
        try:
            manifests = [Manifest.from_dict(f) for f in req.files]
            db.register_peer(req.peer_id, req.address, manifests, clock())
        except (KeyError, TypeError, ValueError) as e:
            raise HTTPException(422, f"bad manifest: {e}")
        log.info("registered %s at %s with %d file(s)", req.peer_id, req.address, len(manifests))
        return {"ok": True, "heartbeat_interval_s": settings.heartbeat_interval_s}

    @app.post("/peers/{peer_id}/heartbeat")
    def heartbeat(peer_id: str):
        if not db.heartbeat(peer_id, clock()):
            # e.g. the directory lost its database: tell the peer to register again
            raise HTTPException(404, "unknown peer, register again")
        return {"ok": True}

    @app.post("/peers/{peer_id}/leave")
    def leave(peer_id: str):
        db.leave(peer_id)
        log.info("%s left", peer_id)
        return {"ok": True}

    @app.get("/peers")
    def peers():
        return db.all_peers(clock(), ttl)

    @app.get("/files")
    def files(name: str | None = None):
        return db.list_files(clock(), ttl, name)

    @app.get("/files/{file_id}/manifest")
    def manifest(file_id: str):
        m = db.get_manifest(file_id)
        if m is None:
            raise HTTPException(404, "unknown file")
        return m.to_dict()

    @app.get("/files/{file_id}/peers")
    def file_peers(file_id: str):
        if db.get_manifest(file_id) is None:
            raise HTTPException(404, "unknown file")
        return db.live_peers_for(file_id, clock(), ttl)

    @app.get("/health")
    def health():
        return {"ok": True}

    return app
