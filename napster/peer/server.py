"""A peer: serves chunks of its shared files to other peers over HTTP.

Two fault-injection knobs exist for the experiments (set by env var at start-up
or changed at runtime with PUT /admin/faults):
  corrupt           flip one byte in every chunk this peer sends
  rate_limit_mibps  cap this peer's total upload speed (0 = unlimited)
"""

from __future__ import annotations

import asyncio
import logging
import os
import socket
import time
from collections import OrderedDict
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass, field
from pathlib import Path

import httpx
from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from napster.config import MiB, Settings
from napster.manifest import read_chunk, sha256_file
from napster.peer.agent import DirectoryAgent
from napster.peer.io import finish_thread
from napster.peer.manager import DownloadManager
from napster.peer.store import FileStore
from napster.peer.uploads import UploadStore

log = logging.getLogger("napster.peer")

PIECE = 64 * 1024            # chunks are streamed in 64 KiB pieces
SEEN_REQUEST_IDS = 4096      # how many recent request IDs a peer remembers


@dataclass
class PeerConfig:
    peer_id: str
    address: str                     # URL other peers use to reach us
    directory_url: str
    data_dir: Path                   # downloads and the checkpoint database
    shared_dir: Path | None = None   # files offered to others at start-up
    corrupt: bool = False
    rate_limit_mibps: float = 0.0
    auto_resume: bool = True         # continue unfinished downloads after a restart

    @classmethod
    def from_env(cls) -> "PeerConfig":
        env = os.environ.get
        peer_id = env("PEER_ID", socket.gethostname())
        port = env("PORT", "8000")
        return cls(
            peer_id=peer_id,
            address=env("ADVERTISE_URL", f"http://{peer_id}:{port}"),
            directory_url=env("DIRECTORY_URL", "http://localhost:8000"),
            data_dir=Path(env("DATA_DIR", f"data/{peer_id}")),
            shared_dir=Path(env("SHARED_DIR")) if env("SHARED_DIR") else None,
            corrupt=env("CORRUPT", "0").lower() in {"1", "true", "yes"},
            rate_limit_mibps=float(env("RATE_LIMIT_MIBPS", "0")),
            auto_resume=env("AUTO_RESUME", "1").lower() in {"1", "true", "yes"},
        )


class RateLimiter:
    """Caps the peer's total upload speed: every piece sent books a time slot."""

    def __init__(self, mibps: float = 0.0):
        self.mibps = mibps
        self._next_free = 0.0

    async def wait(self, nbytes: int) -> None:
        if self.mibps <= 0:
            return
        now = time.monotonic()
        self._next_free = max(self._next_free, now) + nbytes / (self.mibps * MiB)
        await asyncio.sleep(self._next_free - now)


@dataclass
class PeerStats:
    requests: int = 0
    chunks_served: int = 0
    bytes_served: int = 0
    duplicate_request_ids: int = 0
    in_flight: int = 0
    max_in_flight: int = 0
    seen: OrderedDict = field(default_factory=OrderedDict, repr=False)

    def note_request_id(self, request_id: str | None) -> bool:
        """Remember a request ID; return True if we have seen it before (a retry)."""
        if request_id is None:
            return False
        duplicate = request_id in self.seen
        self.seen[request_id] = True
        self.seen.move_to_end(request_id)
        if len(self.seen) > SEEN_REQUEST_IDS:
            self.seen.popitem(last=False)
        if duplicate:
            self.duplicate_request_ids += 1
        return duplicate

    def public(self) -> dict:
        d = asdict(self)
        d.pop("seen")
        return d


class FaultsUpdate(BaseModel):
    corrupt: bool | None = None
    rate_limit_mibps: float | None = None


class DownloadRequest(BaseModel):
    file_id: str | None = None
    name: str | None = None
    duplicate_requests: bool = False     # experiment: send every chunk request twice
    trace: bool = False                  # interactive UI: chunk sources and hash checks


def corrupt_bytes(data: bytes) -> bytes:
    """Flip every bit of one byte in the middle: the chunk now fails its SHA-256 check."""
    if not data:
        return data
    bad = bytearray(data)
    bad[len(bad) // 2] ^= 0xFF
    return bytes(bad)


def create_peer_app(config: PeerConfig, settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    store = FileStore()
    if config.shared_dir:
        for m in store.scan(config.shared_dir, settings.chunk_size):
            log.info("%s shares %s (%d chunks, id %s...)", config.peer_id, m.name, m.num_chunks, m.file_id[:12])
    stats = PeerStats()
    limiter = RateLimiter(config.rate_limit_mibps)
    faults = {"corrupt": config.corrupt}
    uploads = UploadStore(config.data_dir / "uploads", settings.chunk_size)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        client = httpx.AsyncClient(timeout=httpx.Timeout(
            connect=settings.connect_timeout_s, read=settings.read_timeout_s,
            write=settings.read_timeout_s, pool=None))
        agent = DirectoryAgent(config.directory_url, config.peer_id, config.address, store, settings, client)

        def share_download(path, manifest):       # Napster: what you download, you share
            store.add(path, settings.chunk_size, manifest)
            agent.reannounce()

        def unshare(file_id):
            store.remove(file_id)
            agent.reannounce()

        downloads = DownloadManager(peer_id=config.peer_id, directory_url=config.directory_url,
                                    data_dir=config.data_dir, settings=settings, client=client,
                                    on_complete=share_download, on_delete=unshare)
        app.state.agent, app.state.downloads = agent, downloads
        await asyncio.to_thread(uploads.restore, store)
        await downloads.restore_completed()
        agent_task = asyncio.create_task(agent.run())
        if config.auto_resume:
            downloads.resume_all()
        try:
            yield
        finally:
            agent_task.cancel()
            await asyncio.gather(agent_task, return_exceptions=True)
            await downloads.close()
            await agent.leave()
            await client.aclose()
            store.close()

    app = FastAPI(title=f"Napster peer {config.peer_id}", lifespan=lifespan)
    app.state.config = config
    app.state.store = store
    app.state.stats = stats

    @app.get("/chunks/{file_id}/{index}")
    async def get_chunk(file_id: str, index: int, x_request_id: str | None = Header(None)):
        shared = store.get(file_id)
        if shared is None:
            raise HTTPException(404, "file not shared here")
        if not 0 <= index < shared.manifest.num_chunks:
            raise HTTPException(404, "no such chunk")
        stats.requests += 1
        if stats.note_request_id(x_request_id):
            log.info("repeated request id %s for chunk %d", x_request_id, index)

        # Hold a separate descriptor before yielding. Re-upload/unshare may
        # replace the store's descriptor while this response is being read.
        chunk_fd = os.dup(shared.fd)

        def read_leased_chunk():
            try:
                return read_chunk(chunk_fd, shared.manifest, index)
            finally:
                os.close(chunk_fd)

        data = await finish_thread(read_leased_chunk)
        if faults["corrupt"]:
            data = corrupt_bytes(data)

        stats.in_flight += 1
        stats.max_in_flight = max(stats.max_in_flight, stats.in_flight)

        async def body():
            try:
                for start in range(0, len(data), PIECE):
                    piece = data[start:start + PIECE]
                    await limiter.wait(len(piece))
                    yield piece
                    stats.bytes_served += len(piece)
                stats.chunks_served += 1
            finally:
                stats.in_flight -= 1

        return StreamingResponse(body(), media_type="application/octet-stream",
                                 headers={"Content-Length": str(len(data))})

    @app.get("/stats")
    def get_stats():
        return {"peer_id": config.peer_id, **stats.public(),
                "files": [m.name for m in store.manifests()]}

    @app.get("/admin/faults")
    def get_faults():
        return {"corrupt": faults["corrupt"], "rate_limit_mibps": limiter.mibps}

    @app.put("/admin/faults")
    def set_faults(update: FaultsUpdate):
        if update.corrupt is not None:
            faults["corrupt"] = update.corrupt
        if update.rate_limit_mibps is not None:
            limiter.mibps = update.rate_limit_mibps
        log.info("%s faults now %s", config.peer_id, get_faults())
        return get_faults()

    @app.get("/health")
    def health():
        return {"ok": True, "peer_id": config.peer_id}

    @app.post("/uploads", status_code=201)
    async def upload(request: Request, name: str):
        try:
            length = request.headers.get("content-length")
            expected = int(length) if length is not None else None
            if expected is not None and expected < 0:
                raise ValueError("invalid content length")
            manifest = await uploads.receive(request.stream(), name, store, expected)
        except ValueError as exc:
            raise HTTPException(400, str(exc))
        except OSError as exc:
            log.exception("upload could not be stored")
            raise HTTPException(507 if exc.errno == 28 else 500, "could not store upload")
        registered = await app.state.agent.announce("upload")
        return {"peer_id": config.peer_id, "file_id": manifest.file_id, "name": manifest.name,
                "size": manifest.size, "num_chunks": manifest.num_chunks,
                "sha256": manifest.file_hash, "registered": registered, "shared": True}

    @app.get("/shared")
    def shared_files():
        return [{"file_id": m.file_id, "name": m.name, "size": m.size,
                 "num_chunks": m.num_chunks} for m in store.manifests()]

    async def directory_query(path: str, command: str, **params):
        agent = app.state.agent
        try:
            response = await agent.client.get(f"{config.directory_url}{path}", params=params,
                                               headers=agent.headers(command))
            response.raise_for_status()
            return response.json()
        except httpx.HTTPError:
            raise HTTPException(503, "directory unavailable; try again")

    @app.get("/directory/files")
    async def directory_files(name: str | None = None):
        return await directory_query("/files", "files", **({"name": name} if name is not None else {}))

    @app.get("/directory/peers")
    async def directory_peers():
        return await directory_query("/peers", "peers")

    # -- downloads (this peer as a client) ------------------------------------
    @app.post("/downloads")
    async def start_download(req: DownloadRequest):
        file_id = req.file_id or await _resolve_name(req.name)
        shared = store.get(file_id)
        if shared is not None:
            try:
                actual = await asyncio.to_thread(sha256_file, shared.path)
            except OSError:
                actual = None
            if actual == shared.manifest.file_hash:
                return {"file_id": file_id, "status": "complete", "already_downloaded": True,
                        "already_shared": True, "expected_file_hash": shared.manifest.file_hash,
                        "actual_file_hash": actual, "hash_equal": True, "final_path": str(shared.path)}
            store.remove(file_id)
            app.state.agent.reannounce()
        status = app.state.downloads.start(file_id, duplicate_requests=req.duplicate_requests, trace=req.trace)
        return {**status, "file_id": file_id}

    async def _resolve_name(name: str | None) -> str:
        if not name:
            raise HTTPException(422, "give file_id or name")
        matches = await directory_query("/files", "download lookup", name=name)
        if len(matches) != 1:
            raise HTTPException(404 if not matches else 409, f"{len(matches)} files named {name!r}")
        return matches[0]["file_id"]

    @app.get("/downloads")
    def list_downloads():
        return app.state.downloads.all_status()

    @app.get("/downloads/{file_id}")
    def download_status(file_id: str, timeline: bool = False):
        status = app.state.downloads.status(file_id, timeline)
        if status is None:
            raise HTTPException(404, "no such download")
        return status

    @app.get("/downloads/{file_id}/trace")
    def download_trace(file_id: str, after: int = Query(0, ge=0), limit: int = Query(200, ge=1, le=1000)):
        trace = app.state.downloads.trace(file_id, after, limit)
        if trace is None:
            raise HTTPException(404, "no such download")
        return trace

    @app.delete("/downloads/{file_id}")
    async def delete_download(file_id: str):
        await app.state.downloads.delete(file_id)
        return {"ok": True}

    return app
