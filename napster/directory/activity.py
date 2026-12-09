"""Observe incoming directory commands without consuming request bodies."""

from __future__ import annotations

import logging
import time
from urllib.parse import parse_qs

from napster.activity import ActivityLog

log = logging.getLogger("napster.directory.commands")


class DirectoryActivityMiddleware:
    def __init__(self, app, activity: ActivityLog):
        self.app, self.activity = app, activity

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] in {"/activity", "/health", "/docs", "/openapi.json", "/redoc"}:
            return await self.app(scope, receive, send)
        started, status = time.monotonic(), 500

        async def observe(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, observe)
        finally:
            headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope["headers"]}
            state, params = scope.get("state", {}), scope.get("path_params", {})
            peer = state.get("peer_id") or params.get("peer_id") or headers.get("x-peer-id") or "client"
            command = headers.get("x-napster-command") or scope["path"].strip("/").replace("/", " ")
            query = parse_qs(scope.get("query_string", b"").decode("utf-8", errors="replace"))
            details = state.get("command_details", {})
            entry = self.activity.append(
                "request", peer_id=peer, command=command, method=scope["method"], path=scope["path"],
                query=query, status=status, duration_ms=round((time.monotonic() - started) * 1000, 2),
                **details)
            log.info("%s | %s | %s %s | HTTP %s", peer, command, entry["method"], entry["path"], status)
