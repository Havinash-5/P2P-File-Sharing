"""In-process test swarm: a directory and several peers as ASGI apps, no real sockets.

`RouterTransport` plays the network: it delivers each request to the app named by
the URL's host, and can simulate failures deterministically:
  - down:         the host refuses connections (like a stopped container)
  - crash_after:  serve N chunk requests, then cut the next one halfway and go down
"""

from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass, field
from pathlib import Path

import httpx
import pytest

from napster.config import Settings
from napster.directory.app import create_app
from napster.manifest import Manifest, build_manifest
from napster.peer.checkpoint import Checkpoint
from napster.peer.downloader import Downloader
from napster.peer.server import PeerConfig, create_peer_app

CHUNK = 64 * 1024

FAST = Settings(
    chunk_size=CHUNK, max_concurrent_requests=4,
    heartbeat_interval_s=0.2, peer_ttl_s=1.0,
    connect_timeout_s=0.5, read_timeout_s=1.0,
    retry_base_delay_s=0.01, retry_max_delay_s=0.05,
    max_corrupt_per_source=2, stall_timeout_s=2.0,
)


class CutStream(httpx.AsyncByteStream):
    """Delivers the first `limit` bytes of a body, then fails like a reset connection."""

    def __init__(self, inner: httpx.AsyncByteStream, limit: int):
        self.inner, self.limit = inner, limit

    async def __aiter__(self):
        sent = 0
        async for part in self.inner:
            if sent + len(part) >= self.limit:
                yield part[: self.limit - sent]
                raise httpx.ReadError("connection reset by peer")
            sent += len(part)
            yield part

    async def aclose(self):
        await self.inner.aclose()


class RouterTransport(httpx.AsyncBaseTransport):
    def __init__(self):
        self.apps: dict[str, httpx.ASGITransport] = {}
        self.down: set[str] = set()
        self.crash_after: dict[str, int] = {}
        self.served: dict[str, int] = {}
        self.chunk_log: list[tuple[str, int, str | None]] = []   # (host, chunk index, request id)

    def add(self, host: str, app) -> None:
        self.apps[host] = httpx.ASGITransport(app=app)

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host
        if host in self.down:
            raise httpx.ConnectError(f"{host} refused the connection", request=request)
        is_chunk = request.url.path.startswith("/chunks/")
        if is_chunk:
            self.chunk_log.append((host, int(request.url.path.rsplit("/", 1)[1]),
                                   request.headers.get("x-request-id")))
        resp = await self.apps[host].handle_async_request(request)
        if is_chunk and host in self.crash_after:
            self.served[host] = self.served.get(host, 0) + 1
            if self.served[host] > self.crash_after[host]:
                self.down.add(host)          # this host is now dead for everyone
                length = int(resp.headers.get("content-length", "0"))
                return httpx.Response(resp.status_code, headers=resp.headers,
                                      stream=CutStream(resp.stream, length // 2), request=request)
        return resp


@dataclass
class Swarm:
    tmp: Path
    settings: Settings
    transport: RouterTransport
    client: httpx.AsyncClient
    manifest: Manifest
    data: bytes
    peers: dict = field(default_factory=dict)

    async def register(self, *peer_ids: str) -> None:
        for pid in peer_ids or self.peers:
            r = await self.client.post("http://dir/peers/register", json={
                "peer_id": pid, "address": f"http://{pid}", "files": [self.manifest.to_dict()]})
            r.raise_for_status()

    def checkpoint(self) -> Checkpoint:
        return Checkpoint(self.tmp / "downloader" / "checkpoint.db")

    def downloader(self, checkpoint: Checkpoint | None = None, **kw) -> Downloader:
        return Downloader(settings=kw.pop("settings", self.settings), client=self.client,
                          directory_url="http://dir", checkpoint=checkpoint or self.checkpoint(),
                          download_dir=self.tmp / "downloader" / "downloads", **kw)

    def downloaded_bytes(self) -> bytes:
        return (self.tmp / "downloader" / "downloads" / self.manifest.file_id / self.manifest.name).read_bytes()


@pytest.fixture
def make_swarm(tmp_path):
    """make_swarm(n_peers=3, n_chunks=24, corrupt=("peer2",), rate_mibps=50) -> Swarm (async)"""
    clients = []

    def make(n_peers: int = 3, n_chunks: int = 24, corrupt: tuple = (), rate_mibps: float = 50.0,
             settings: Settings = FAST) -> Swarm:
        shared = tmp_path / "shared"
        shared.mkdir(exist_ok=True)
        data = os.urandom(n_chunks * CHUNK - 1000)          # last chunk is shorter
        (shared / "video.bin").write_bytes(data)
        manifest = build_manifest(shared / "video.bin", CHUNK)

        transport = RouterTransport()
        # The directory gets a long TTL: these in-process peers never send heartbeats.
        transport.add("dir", create_app(str(tmp_path / "dir.db"), Settings(peer_ttl_s=3600)))
        swarm_peers = {}
        for i in range(1, n_peers + 1):
            pid = f"peer{i}"
            app = create_peer_app(PeerConfig(peer_id=pid, address=f"http://{pid}", directory_url="http://dir",
                                             data_dir=tmp_path / pid, shared_dir=shared,
                                             corrupt=pid in corrupt, rate_limit_mibps=rate_mibps), settings)
            transport.add(pid, app)
            swarm_peers[pid] = app
        client = httpx.AsyncClient(transport=transport, timeout=httpx.Timeout(
            connect=settings.connect_timeout_s, read=settings.read_timeout_s, write=1.0, pool=None))
        clients.append(client)
        return Swarm(tmp_path, settings, transport, client, manifest, data, swarm_peers)

    yield make
    for app_client in clients:
        asyncio.run(app_client.aclose())


def run(coro):
    return asyncio.run(coro)
