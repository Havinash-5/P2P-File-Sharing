"""Stream laptop files into durable peer-owned storage and restore them on restart."""

from __future__ import annotations

import asyncio
import logging
import os
import tempfile
from pathlib import Path
from typing import AsyncIterable

from napster.manifest import Manifest, build_manifest
from napster.peer.io import finish_thread, sync_directory
from napster.peer.store import FileStore

log = logging.getLogger("napster.uploads")


def validate_name(name: str) -> None:
    if (not name or name in {".", ".."} or Path(name).name != name or "\\" in name
            or any(ord(c) < 32 or ord(c) == 127 for c in name)):
        raise ValueError("upload name must be a plain filename")


class UploadStore:
    def __init__(self, root: Path, chunk_size: int):
        self.root, self.chunk_size = Path(root), chunk_size
        self.root.mkdir(parents=True, exist_ok=True)
        self._publish_lock = asyncio.Lock()

    def restore(self, store: FileStore) -> None:
        for folder in sorted(self.root.iterdir()):
            if not folder.is_dir() or folder.name.startswith("."):
                continue
            try:
                manifest = Manifest.from_json((folder / "manifest.json").read_text())
                validate_name(manifest.name)
                actual = build_manifest(folder / "content", manifest.chunk_size, manifest.name)
                if folder.name != manifest.file_id or actual != manifest:
                    raise ValueError("saved upload no longer matches its manifest")
                store.add(folder / "content", manifest.chunk_size, manifest)
            except (OSError, ValueError, KeyError, TypeError) as exc:
                log.warning("not sharing invalid saved upload %s: %s", folder.name, exc)

    def _publish(self, staging: Path, manifest: Manifest) -> Path:
        target = self.root / manifest.file_id
        target.mkdir(exist_ok=True)
        # Content names never come from user input. This also allows uploading a
        # file literally named 'manifest.json' without colliding with metadata.
        os.replace(staging / "content", target / "content")
        os.replace(staging / "manifest.json", target / "manifest.json")
        sync_directory(target)
        sync_directory(self.root)
        return target / "content"

    async def receive(self, pieces: AsyncIterable[bytes], name: str, store: FileStore,
                      expected_size: int | None = None) -> Manifest:
        validate_name(name)
        with tempfile.TemporaryDirectory(prefix=".incoming-", dir=self.root) as temporary:
            staging = Path(temporary)
            path = staging / "content"
            received = 0
            with path.open("wb") as output:
                async for piece in pieces:
                    if piece:
                        await finish_thread(output.write, piece)
                        received += len(piece)
                await finish_thread(output.flush)
                await finish_thread(os.fsync, output.fileno())
            if expected_size is not None and received != expected_size:
                raise ValueError(f"incomplete upload: {received} of {expected_size} bytes")
            manifest = await finish_thread(build_manifest, path, self.chunk_size, name)
            async with self._publish_lock:
                # Preserve the already-known canonical name for identical bytes.
                known = store.get(manifest.file_id)
                if known is not None:
                    manifest = known.manifest
                metadata = staging / "manifest.json"
                with metadata.open("w") as output:
                    output.write(manifest.to_json())
                    output.flush()
                    os.fsync(output.fileno())
                final = await finish_thread(self._publish, staging, manifest)
                # Even when these bytes were already in SHARED_DIR, serve the
                # peer-owned copy, independent of later edits to the original.
                store.remove(manifest.file_id)
                store.add(final, manifest.chunk_size, manifest)
            return manifest
