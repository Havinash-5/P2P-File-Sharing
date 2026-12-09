"""Runs downloads inside a peer process: start, report progress, resume after restart."""

from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path
from typing import Callable

import httpx

from napster.config import Settings
from napster.manifest import Manifest, sha256_file
from napster.peer.checkpoint import Checkpoint
from napster.peer.downloader import Downloader

log = logging.getLogger("napster.manager")


class DownloadManager:
    def __init__(self, *, peer_id: str, directory_url: str, data_dir: Path, settings: Settings,
                 client: httpx.AsyncClient,
                 on_complete: Callable[[Path, Manifest], None] = lambda path, manifest: None,
                 on_delete: Callable[[str], None] = lambda file_id: None):
        self.peer_id = peer_id
        self.directory_url = directory_url
        self.settings = settings
        self.client = client
        self.checkpoint = Checkpoint(Path(data_dir) / "checkpoint.db")
        self.download_dir = Path(data_dir) / "downloads"
        self.on_complete = on_complete
        self.on_delete = on_delete
        self.jobs: dict[str, tuple[Downloader, asyncio.Task]] = {}

    def start(self, file_id: str, duplicate_requests: bool = False, trace: bool = False) -> dict:
        """Start (or join) the download of `file_id`; returns its current status."""
        job = self.jobs.get(file_id)
        if job and not job[1].done():
            if trace:
                job[0].enable_trace()
            return job[0].status()
        row = self.checkpoint.get(file_id)
        if row and row["status"] == "complete":
            manifest = Manifest.from_json(row["manifest"])
            path = Path(row["final_path"])
            try:
                valid = (path.is_file() and path.stat().st_size == manifest.size
                         and sha256_file(path) == manifest.file_hash)
            except OSError:
                valid = False
            if valid:
                return {"file_id": file_id, "status": "complete", "already_downloaded": True,
                        "expected_file_hash": manifest.file_hash, "actual_file_hash": manifest.file_hash,
                        "final_path": str(path), "hash_equal": True}
            self.checkpoint.set_status(file_id, "active")
            self.on_delete(file_id)
        d = Downloader(settings=self.settings, client=self.client, directory_url=self.directory_url,
                       checkpoint=self.checkpoint, download_dir=self.download_dir,
                       self_peer_id=self.peer_id, duplicate_requests=duplicate_requests, trace=trace)
        self.jobs[file_id] = (d, asyncio.create_task(self._run(d, file_id)))
        return d.status()

    async def _run(self, d: Downloader, file_id: str) -> None:
        metrics = await d.run(file_id)
        if metrics.status == "complete":
            self.on_complete(d.final_path, d.manifest)   # the new file becomes shareable

    def status(self, file_id: str, timeline: bool = False) -> dict | None:
        job = self.jobs.get(file_id)
        if job:
            return job[0].status(timeline)
        row = self.checkpoint.get(file_id)
        if row:
            return {"file_id": file_id, "status": "complete" if row["status"] == "complete" else "paused",
                    "chunks_done": len(self.checkpoint.done_chunks(file_id))}
        return None

    def all_status(self) -> list[dict]:
        ids = dict.fromkeys([*(row["file_id"] for row in self.checkpoint.downloads()), *self.jobs])
        return [self.status(file_id) for file_id in ids]

    def trace(self, file_id: str, after: int = 0, limit: int = 200) -> dict | None:
        job = self.jobs.get(file_id)
        if job:
            job[0].enable_trace()
            return job[0].trace.read(after, limit)
        if self.checkpoint.get(file_id):
            return {"session_id": None, "entries": [], "next_seq": 0, "latest_seq": 0,
                    "first_seq": 1, "truncated": False,
                    "message": "Detailed trace belongs to the previous peer process; saved file progress remains durable."}
        return None

    async def restore_completed(self) -> None:
        """Verify and re-share completed downloads before announcing the peer's files."""
        for row in self.checkpoint.downloads():
            if row["status"] != "complete":
                continue
            manifest = Manifest.from_json(row["manifest"])
            path = Path(row["final_path"])
            if (path.is_file() and path.stat().st_size == manifest.size
                    and await asyncio.to_thread(sha256_file, path) == manifest.file_hash):
                self.on_complete(path, manifest)
            else:
                log.warning("saved file %s missing or damaged; scheduling recovery", manifest.name)
                self.checkpoint.set_status(row["file_id"], "active")

    async def delete(self, file_id: str) -> None:
        """Cancel and forget a download, removing its files (used between experiment runs)."""
        job = self.jobs.pop(file_id, None)
        if job and not job[1].done():
            job[1].cancel()
            await asyncio.gather(job[1], return_exceptions=True)
        row = self.checkpoint.get(file_id)
        if row:
            for p in (row["part_path"], row["final_path"]):
                if os.path.exists(p):
                    os.remove(p)
            self.checkpoint.delete(file_id)
        self.on_delete(file_id)

    def resume_all(self) -> list[str]:
        """After a restart: continue every download the checkpoint says is unfinished."""
        active = self.checkpoint.active()
        for file_id in active:
            log.info("resuming download of %s...", file_id[:12])
            self.start(file_id)
        return active

    async def close(self) -> None:
        for _, task in self.jobs.values():
            task.cancel()
        await asyncio.gather(*(t for _, t in self.jobs.values()), return_exceptions=True)
        self.checkpoint.close()
