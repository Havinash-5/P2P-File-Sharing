"""Keeps the directory informed about this peer: register once, then heartbeat forever."""

from __future__ import annotations

import asyncio
import logging

import httpx

from napster.config import Settings
from napster.peer.store import FileStore

log = logging.getLogger("napster.agent")


class DirectoryAgent:
    def __init__(self, directory_url: str, peer_id: str, address: str, store: FileStore,
                 settings: Settings, client: httpx.AsyncClient):
        self.directory_url = directory_url.rstrip("/")
        self.peer_id = peer_id
        self.address = address
        self.store = store
        self.settings = settings
        self.client = client
        self.registered = asyncio.Event()
        self._reannounce = asyncio.Event()
        self._register_lock = asyncio.Lock()

    def headers(self, command: str) -> dict[str, str]:
        return {"X-Peer-ID": self.peer_id, "X-Napster-Command": command}

    def reannounce(self) -> None:
        """Ask the loop to send the (changed) file list to the directory right away."""
        self._reannounce.set()

    async def _register(self, command: str = "register") -> None:
        async with self._register_lock:
            body = {"peer_id": self.peer_id, "address": self.address,
                    "files": [m.to_dict() for m in self.store.manifests()]}
            r = await self.client.post(f"{self.directory_url}/peers/register", json=body,
                                       headers=self.headers(command))
            r.raise_for_status()
            self.registered.set()
            log.info("%s registered with %d file(s)", self.peer_id, len(body["files"]))

    async def announce(self, command: str = "upload") -> bool:
        """Try immediately; the existing agent loop retries a directory outage."""
        try:
            await self._register(command)
            return True
        except httpx.HTTPError:
            self.reannounce()
            return False

    async def run(self) -> None:
        """Register (retrying until the directory answers), then heartbeat every interval.

        A 404 on heartbeat means the directory does not know us (e.g. it lost its
        database), so we register again. Network errors are logged and retried:
        the peer keeps serving chunks even while the directory is down.
        """
        need_register = True
        while True:
            try:
                if need_register or self._reannounce.is_set():
                    need_register = True
                    self._reannounce.clear()
                    await self._register()
                    need_register = False
                else:
                    r = await self.client.post(f"{self.directory_url}/peers/{self.peer_id}/heartbeat",
                                               headers=self.headers("heartbeat"))
                    if r.status_code == 404:
                        log.warning("directory forgot %s; registering again", self.peer_id)
                        need_register = True
                        continue
                    r.raise_for_status()
            except httpx.HTTPError as e:
                log.warning("directory unreachable (%s); will retry", type(e).__name__)
            try:  # sleep one interval, but wake early if a re-announce is requested
                await asyncio.wait_for(self._reannounce.wait(), self.settings.heartbeat_interval_s)
            except asyncio.TimeoutError:
                pass

    async def leave(self) -> None:
        """Best-effort graceful goodbye so the directory stops listing us immediately."""
        try:
            await self.client.post(f"{self.directory_url}/peers/{self.peer_id}/leave", timeout=1.0,
                                   headers=self.headers("leave"))
        except httpx.HTTPError:
            pass
