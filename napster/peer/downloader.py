"""Parallel, verified, resumable download of one file from many sources.

Life of a chunk:
  pending -> request sent to a source (with the chunk's request ID)
          -> bytes streamed in (every byte counted, even from failed attempts)
          -> SHA-256 checked against the manifest   (bad: retry elsewhere, distrust source)
          -> written at its offset + fsync          (data is durable first...)
          -> marked 'done' in the checkpoint        (...then the record says so)
On any network error the same chunk, with the same request ID, is retried on
another source after a short randomised backoff.
"""

from __future__ import annotations

import asyncio
import logging
import os
import random
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

import httpx

from napster.config import Settings
from napster.activity import ActivityLog
from napster.manifest import Manifest, sha256_file, sha256_hex
from napster.peer.checkpoint import Checkpoint
from napster.peer.io import finish_thread, sync_directory

log = logging.getLogger("napster.downloader")

MAX_EVENTS = 200


class DownloadError(Exception):
    """The download cannot finish (e.g. no source has been reachable for too long)."""


class SourceError(Exception):
    """One attempt to get a chunk from one source failed (network error, bad status, short body)."""


# --------------------------------------------------------------------------- sources
@dataclass
class Source:
    peer_id: str
    address: str
    listed: bool = True              # in the directory's latest list of live peers
    in_flight: int = 0
    in_flight_bytes: int = 0         # bytes received so far for its unfinished requests
    failures: int = 0                # consecutive failed attempts
    corrupt: int = 0                 # chunks that failed the hash check
    suspended_until: float = 0.0
    banned: bool = False


class SourcePool:
    """The downloader's own view of its sources, built from what actually happened.

    The directory only says who *should* be alive. Here we remember who failed
    (suspend them for a while) and who sent corrupt data (ban them).
    """

    def __init__(self, settings: Settings, clock=time.monotonic):
        self.settings = settings
        self.clock = clock
        self.sources: dict[str, Source] = {}
        self._turn = 0

    def update(self, peers: list[dict], exclude: str | None = None) -> None:
        listed = {p["peer_id"]: p["address"] for p in peers if p["peer_id"] != exclude}
        for peer_id, address in listed.items():
            src = self.sources.setdefault(peer_id, Source(peer_id, address))
            src.address, src.listed = address, True
        for peer_id, src in self.sources.items():
            if peer_id not in listed:
                src.listed = False

    def usable(self) -> list[Source]:
        now = self.clock()
        return [s for s in self.sources.values() if s.listed and not s.banned and s.suspended_until <= now]

    def pick(self, avoid: set[str] = frozenset()) -> Source | None:
        """Least-busy usable source, preferring ones not in `avoid`; ties rotate."""
        usable = self.usable()
        candidates = [s for s in usable if s.peer_id not in avoid] or usable
        if not candidates:
            return None
        least = min(s.in_flight for s in candidates)
        tied = sorted((s for s in candidates if s.in_flight == least), key=lambda s: s.peer_id)
        self._turn += 1
        return tied[self._turn % len(tied)]

    def report_success(self, src: Source) -> None:
        src.failures = 0

    def report_failure(self, src: Source) -> None:
        """Probably dead or overloaded: don't use it again until the directory would also
        have noticed (one peer TTL). If it is alive after that, it is used again."""
        src.failures += 1
        src.suspended_until = self.clock() + self.settings.peer_ttl_s

    def report_corrupt(self, src: Source) -> bool:
        """Returns True if this source is now banned for the rest of the download."""
        src.corrupt += 1
        if src.corrupt >= self.settings.max_corrupt_per_source and not src.banned:
            src.banned = True
            return True
        return False


# --------------------------------------------------------------------------- metrics
@dataclass
class DownloadMetrics:
    file_id: str = ""
    file_name: str = ""
    size: int = 0
    num_chunks: int = 0
    status: str = "starting"          # starting | running | verifying | complete | failed
    error: str | None = None
    elapsed_s: float = 0.0
    completion_s: float | None = None # includes the final whole-file hash check
    chunks_done: int = 0
    chunks_resumed: int = 0           # valid chunks reused from the checkpoint
    chunks_invalid_on_resume: int = 0 # saved chunks that failed re-verification
    bytes_received: int = 0           # every payload byte that arrived, incl. failed attempts
    bytes_accepted: int = 0           # valid bytes saved, including chunks reused on restart
    session_bytes_received: int = 0
    session_bytes_accepted: int = 0
    refetched_saved_chunks: int = 0   # requests for chunks that were already saved (target 0)
    requests_sent: int = 0
    failed_requests: int = 0
    corrupt_detected: int = 0
    duplicates_ignored: int = 0
    duplicate_requests_sent: int = 0
    duplicate_changed_chunks: int = 0 # completed chunks altered by a duplicate (target 0)
    max_concurrent_requests: int = 0
    hash_equal: bool | None = None
    banned_sources: list = field(default_factory=list)
    per_source_bytes: dict = field(default_factory=dict)
    events: list = field(default_factory=list)      # [elapsed_s, text]
    timeline: list = field(default_factory=list)    # [elapsed_s, chunks_done]

    @property
    def retransmitted_bytes(self) -> int:
        """Bytes received beyond what was needed: partial, corrupt and duplicate transfers."""
        return self.bytes_received - self.bytes_accepted

    def to_dict(self, timeline: bool = False) -> dict:
        d = asdict(self)
        d["retransmitted_bytes"] = self.retransmitted_bytes
        if not timeline:
            d.pop("timeline")
        return d


# --------------------------------------------------------------------------- downloader
class Downloader:
    def __init__(self, *, settings: Settings, client: httpx.AsyncClient, directory_url: str,
                 checkpoint: Checkpoint, download_dir: str | Path, self_peer_id: str | None = None,
                 duplicate_requests: bool = False, trace: bool = False):
        self.settings = settings
        self.client = client
        self.directory_url = directory_url.rstrip("/")
        self.checkpoint = checkpoint
        self.download_dir = Path(download_dir)
        self.self_peer_id = self_peer_id
        self.duplicate_requests = duplicate_requests    # experiment: re-send every request once
        self.trace_enabled = trace
        self.trace = ActivityLog()
        self._active_chunks: dict[int, dict] = {}
        self._actual_file_hash: str | None = None

        self.metrics = DownloadMetrics()
        self.pool = SourcePool(settings)
        self.manifest: Manifest | None = None
        self.final_path: Path | None = None
        self.done: set[int] = set()
        self._saved_before: set[int] = set()
        self._request_ids: dict[int, str] = {}
        self._fd: int | None = None
        self._write_lock = asyncio.Lock()
        self._in_flight = 0
        self._t0 = time.monotonic()
        self._last_progress = self._t0
        self._last_refresh = 0.0

    # -- helpers -------------------------------------------------------------
    def _now(self) -> float:
        return time.monotonic() - self._t0

    def _event(self, text: str) -> None:
        log.info(text)
        if len(self.metrics.events) < MAX_EVENTS:
            self.metrics.events.append([round(self._now(), 3), text])
        self._trace("event", message=text)

    def enable_trace(self) -> None:
        if not self.trace_enabled:
            self.trace_enabled = True
            self._trace("event", message="Live chunk tracing enabled for this process; earlier attempts are not reconstructed.")

    def _trace(self, kind: str, **details) -> None:
        if self.trace_enabled:
            self.trace.append(kind, elapsed_s=round(self._now(), 3), **details)

    def _verify_from(self, src: Source, idx: int, data: bytes, duplicate: bool = False) -> bool:
        # Compute once: tracing exposes the very digest used by the check.
        actual = sha256_hex(data)
        expected = self.manifest.chunk_hashes[idx]
        self._trace("chunk_verified", chunk=idx, peer_id=src.peer_id, expected_hash=expected,
                    actual_hash=actual, match=actual == expected, duplicate=duplicate)
        return actual == expected

    def status(self, timeline: bool = False) -> dict:
        self.metrics.elapsed_s = round(self._now(), 3)
        d = self.metrics.to_dict(timeline)
        d["in_flight"] = {s.peer_id: s.in_flight for s in self.pool.sources.values()}
        d["in_flight_bytes"] = {s.peer_id: s.in_flight_bytes for s in self.pool.sources.values()}
        d["sources"] = sorted(s.peer_id for s in self.pool.usable())
        d["active_chunks"] = [dict(v) for v in self._active_chunks.copy().values()]
        d["expected_file_hash"] = self.manifest.file_hash if self.manifest else None
        d["actual_file_hash"] = self._actual_file_hash
        d["final_path"] = str(self.final_path) if self.final_path else None
        return d

    async def _get_json(self, path: str, **params):
        command = "download manifest" if path.endswith("/manifest") else "download sources"
        r = await self.client.get(f"{self.directory_url}{path}", params=params,
                                  headers={"X-Peer-ID": self.self_peer_id or "downloader",
                                           "X-Napster-Command": command})
        r.raise_for_status()
        return r.json()

    async def _refresh_sources(self, force: bool = False) -> None:
        """Ask the directory who is alive (at most once per second unless forced)."""
        if not force and time.monotonic() - self._last_refresh < 1.0:
            return
        self._last_refresh = time.monotonic()
        try:
            peers = await self._get_json(f"/files/{self.manifest.file_id}/peers")
        except httpx.HTTPError as e:
            self._event(f"directory unreachable ({type(e).__name__}); keeping current sources")
            return
        before = {s.peer_id for s in self.pool.usable()}
        self.pool.update(peers, exclude=self.self_peer_id)
        after = {s.peer_id for s in self.pool.usable()}
        if before != after:
            self._event(f"usable sources: {sorted(after)}")

    # -- the main flow -------------------------------------------------------
    async def run(self, file_id: str) -> DownloadMetrics:
        m = self.metrics
        try:
            await self._prepare(file_id)
            if m.status == "complete":
                return m
            m.status = "running"
            await self._refresh_sources(force=True)
            queue: asyncio.Queue[int] = asyncio.Queue()
            for idx in range(self.manifest.num_chunks):
                if idx not in self.done:
                    queue.put_nowait(idx)
            workers = [asyncio.create_task(self._worker(queue))
                       for _ in range(self.settings.max_concurrent_requests)]
            try:
                await asyncio.gather(*workers)
            finally:
                for w in workers:
                    w.cancel()
                await asyncio.gather(*workers, return_exceptions=True)
            await self._finish()
        except asyncio.CancelledError:
            m.status = "cancelled"
            raise
        except Exception as e:
            m.status, m.error = "failed", f"{type(e).__name__}: {e}"
            self._event(f"download failed: {m.error}")
            if not isinstance(e, (DownloadError, httpx.HTTPError)):
                log.exception("unexpected error")
        finally:
            if self._fd is not None:
                os.close(self._fd)
                self._fd = None
            m.elapsed_s = round(self._now(), 3)
        return m

    async def _prepare(self, file_id: str) -> None:
        """Load or create the checkpoint, open the .part file, re-verify saved chunks."""
        m = self.metrics
        self.manifest = self.checkpoint.manifest(file_id)
        if self.manifest is None:
            self.manifest = Manifest.from_dict(await self._get_json(f"/files/{file_id}/manifest"))
            if self.manifest.file_id != file_id:
                raise DownloadError("directory returned a manifest for a different file")
        man = self.manifest
        if (not man.name or man.name in {".", ".."} or Path(man.name).name != man.name
                or "\\" in man.name):
            raise DownloadError("manifest name must be a plain filename")
        if len(man.file_id) != 64 or any(c not in "0123456789abcdef" for c in man.file_id):
            raise DownloadError("manifest file ID must be a SHA-256 hash")
        self.download_dir.mkdir(parents=True, exist_ok=True)
        row = self.checkpoint.get(file_id)
        # Keep existing checkpoint paths readable; new files each get their own directory.
        self.final_path = Path(row["final_path"]) if row else self.download_dir / file_id / man.name
        part_path = Path(row["part_path"]) if row else self.final_path.with_name(man.name + ".part")
        self.final_path.parent.mkdir(parents=True, exist_ok=True)
        sync_directory(self.download_dir)
        self.checkpoint.begin(man, part_path, self.final_path)
        m.file_id, m.file_name, m.size, m.num_chunks = man.file_id, man.name, man.size, man.num_chunks

        # A crash can happen after rename/fsync but before the SQLite completion update.
        # Verify the existing final file before creating an empty replacement .part file.
        if (self.final_path.is_file() and self.final_path.stat().st_size == man.size
                and await asyncio.to_thread(sha256_file, self.final_path) == man.file_hash):
            self.done = set(range(man.num_chunks))
            for idx in self.done - self.checkpoint.done_chunks(file_id):
                self.checkpoint.mark_done(file_id, idx)
            self._saved_before = set(self.done)
            m.bytes_accepted = man.size
            m.bytes_received = self.checkpoint.ensure_received(file_id, man.size)
            m.chunks_done = m.chunks_resumed = man.num_chunks
            m.hash_equal, m.status = True, "complete"
            self._actual_file_hash = man.file_hash
            sync_directory(self.final_path.parent)
            self.checkpoint.set_status(file_id, "complete")
            m.completion_s = round(self._now(), 3)
            m.timeline.append([m.completion_s, m.chunks_done])
            self._event("recovered verified final file; no chunks fetched again")
            return

        self.checkpoint.set_status(man.file_id, "active")   # resume it after a crash

        self._fd = os.open(part_path, os.O_RDWR | os.O_CREAT, 0o644)
        os.ftruncate(self._fd, man.size)                  # pre-size the file (sparse)
        sync_directory(part_path.parent)
        self._request_ids = self.checkpoint.request_ids(file_id)

        saved = self.checkpoint.done_chunks(file_id)
        if saved:
            valid = await asyncio.to_thread(self._reverify, saved)
            invalid = saved - valid
            if invalid:
                self.checkpoint.mark_pending(file_id, invalid)
            self.done = set(valid)
            self._saved_before = set(valid)
            m.chunks_resumed, m.chunks_invalid_on_resume = len(valid), len(invalid)
            self._event(f"resuming: {len(valid)} saved chunks valid, {len(invalid)} invalid")
        m.bytes_accepted = sum(man.chunk_range(idx)[1] for idx in self.done)
        m.bytes_received = self.checkpoint.ensure_received(file_id, m.bytes_accepted)
        m.chunks_done = len(self.done)
        m.timeline.append([0.0, m.chunks_done])

    def _reverify(self, saved: set[int]) -> set[int]:
        valid = set()
        for idx in saved:
            offset, length = self.manifest.chunk_range(idx)
            if self.manifest.verify_chunk(idx, os.pread(self._fd, length, offset)):
                valid.add(idx)
        return valid

    async def _worker(self, queue: asyncio.Queue) -> None:
        """One of `max_concurrent_requests` workers: each has at most one request in flight."""
        while True:
            try:
                idx = queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            await self._fetch_until_done(idx)

    async def _fetch_until_done(self, idx: int) -> None:
        request_id = self._request_ids[idx]               # same ID for every retry
        tried: set[str] = set()
        attempt = 0
        while idx not in self.done:
            attempt += 1
            src = await self._acquire_source(avoid=tried)
            tried.add(src.peer_id)
            if idx in self._saved_before:
                self.metrics.refetched_saved_chunks += 1
            try:
                data = await self._fetch(src, idx, request_id)
            except SourceError as e:
                self.metrics.failed_requests += 1
                self.pool.report_failure(src)
                self._event(f"chunk {idx} from {src.peer_id} failed ({e}); trying another source")
                await self._backoff(attempt)
                continue
            if not self._verify_from(src, idx, data):
                self.metrics.corrupt_detected += 1
                if self.pool.report_corrupt(src):
                    self.metrics.banned_sources.append(src.peer_id)
                    self._event(f"{src.peer_id} banned after {src.corrupt} corrupt chunks")
                else:
                    self._event(f"chunk {idx} from {src.peer_id} failed SHA-256 check")
                continue
            self.pool.report_success(src)
            accepted = await self._accept(idx, data)
            self._trace("chunk_saved" if accepted else "duplicate_ignored", chunk=idx, peer_id=src.peer_id)
            if self.duplicate_requests:
                await self._send_duplicate(src, idx, request_id)

    async def _acquire_source(self, avoid: set[str]) -> Source:
        """Pick a source; if none is usable, ask the directory again and wait."""
        while True:
            src = self.pool.pick(avoid)
            if src is None:
                await self._refresh_sources()
                src = self.pool.pick(avoid)
            if src is not None:
                src.in_flight += 1
                return src
            if time.monotonic() - self._last_progress > self.settings.stall_timeout_s:
                raise DownloadError(f"no usable source for {self.settings.stall_timeout_s:.0f} s")
            await asyncio.sleep(0.5)

    async def _backoff(self, attempt: int) -> None:
        """Exponential backoff with full jitter: random wait in [0, base * 2^(attempt-1)]."""
        cap = min(self.settings.retry_max_delay_s, self.settings.retry_base_delay_s * 2 ** (attempt - 1))
        await asyncio.sleep(random.uniform(0, cap))

    async def _fetch(self, src: Source, idx: int, request_id: str) -> bytes:
        """One attempt. Counts every byte as it arrives. Caller already did src.in_flight += 1."""
        _, length = self.manifest.chunk_range(idx)
        url = f"{src.address}/chunks/{self.manifest.file_id}/{idx}"
        m = self.metrics
        buf = bytearray()
        self._in_flight += 1
        m.requests_sent += 1
        m.max_concurrent_requests = max(m.max_concurrent_requests, self._in_flight)
        if self.trace_enabled:
            self._active_chunks[idx] = {"chunk": idx, "peer_id": src.peer_id, "received": 0, "size": length}
        self._trace("chunk_requested", chunk=idx, peer_id=src.peer_id, request_id=request_id)
        try:
            async with self.client.stream("GET", url, headers={"X-Request-ID": request_id}) as resp:
                if resp.status_code != 200:
                    raise SourceError(f"HTTP {resp.status_code}")
                async for piece in resp.aiter_raw():
                    # Count before accepting data: the ledger survives SIGKILL midway
                    # through a chunk, so a restart cannot hide discarded payload.
                    self.checkpoint.record_received(self.manifest.file_id, len(piece))
                    buf += piece
                    src.in_flight_bytes += len(piece)
                    m.bytes_received += len(piece)
                    m.session_bytes_received += len(piece)
                    m.per_source_bytes[src.peer_id] = m.per_source_bytes.get(src.peer_id, 0) + len(piece)
                    if idx in self._active_chunks:
                        self._active_chunks[idx]["received"] = len(buf)
                    if len(buf) > length:
                        raise SourceError("more data than the chunk size")
        except httpx.HTTPError as e:
            raise SourceError(type(e).__name__) from e
        finally:
            self._in_flight -= 1
            src.in_flight -= 1
            src.in_flight_bytes -= len(buf)
            self._active_chunks.pop(idx, None)
        if len(buf) != length:
            raise SourceError(f"short body: {len(buf)} of {length} bytes")
        return bytes(buf)

    async def _accept(self, idx: int, data: bytes) -> bool:
        """Store a verified chunk exactly once. A second copy of a finished chunk is ignored,
        so repeated requests or late replies cannot change completed data (idempotence)."""
        async with self._write_lock:
            if idx in self.done:
                self.metrics.duplicates_ignored += 1
                return False
            offset, _ = self.manifest.chunk_range(idx)
            # Finish the data/checkpoint transaction even during graceful cancellation;
            # do not close its file descriptor or SQLite connection under the thread.
            marked = await finish_thread(self._commit_chunk, idx, offset, data)
            if not marked:
                self.metrics.duplicates_ignored += 1                             # (already recorded)
            self.done.add(idx)                                                   # 2. record says done
            m = self.metrics
            m.bytes_accepted += len(data)
            m.session_bytes_accepted += len(data)
            m.chunks_done = len(self.done)
            self._last_progress = time.monotonic()
            m.timeline.append([round(self._now(), 3), m.chunks_done])
            return True

    def _commit_chunk(self, idx: int, offset: int, data: bytes) -> bool:
        self._write_durably(offset, data)
        return self.checkpoint.mark_done(self.manifest.file_id, idx)

    def _write_durably(self, offset: int, data: bytes) -> None:
        os.pwrite(self._fd, data, offset)
        os.fdatasync(self._fd)                      # force the bytes to the disk

    async def _send_duplicate(self, src: Source, idx: int, request_id: str) -> None:
        """Experiment: send the same request (same ID) again, as a retry whose original reply
        also arrived would. The second reply must leave the saved chunk untouched."""
        self.metrics.duplicate_requests_sent += 1
        src.in_flight += 1
        try:
            data = await self._fetch(src, idx, request_id)
        except SourceError:
            return
        if self._verify_from(src, idx, data, duplicate=True):
            await self._accept(idx, data)           # -> ignored, counted in duplicates_ignored
            self._trace("duplicate_ignored", chunk=idx, peer_id=src.peer_id)
        offset, length = self.manifest.chunk_range(idx)
        on_disk = await asyncio.to_thread(os.pread, self._fd, length, offset)
        if not self.manifest.verify_chunk(idx, on_disk):
            self.metrics.duplicate_changed_chunks += 1

    async def _finish(self) -> None:
        """Whole-file check, then atomically give the file its final name."""
        m = self.metrics
        m.status = "verifying"
        part_path = Path(self.checkpoint.get(self.manifest.file_id)["part_path"])
        os.fsync(self._fd)
        digest = await asyncio.to_thread(sha256_file, part_path)
        self._actual_file_hash = digest
        m.hash_equal = digest == self.manifest.file_hash
        self._trace("file_verified", expected_hash=self.manifest.file_hash, actual_hash=digest, match=m.hash_equal)
        if not m.hash_equal:
            raise DownloadError("whole-file SHA-256 mismatch")
        os.replace(part_path, self.final_path)     # atomic rename
        sync_directory(self.final_path.parent)  # make the rename itself durable
        self.checkpoint.set_status(self.manifest.file_id, "complete")
        m.completion_s = round(self._now(), 3)
        m.status = "complete"
        self._event(f"complete in {m.completion_s:.2f} s, SHA-256 matches")
