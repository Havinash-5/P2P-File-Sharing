"""The files a peer offers to others, kept open for fast positional reads."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from napster.manifest import Manifest, build_manifest, read_chunk

SKIP_SUFFIXES = {".part", ".tmp"}


@dataclass
class SharedFile:
    manifest: Manifest
    path: Path
    fd: int

    def read_chunk(self, index: int) -> bytes:
        return read_chunk(self.fd, self.manifest, index)


class FileStore:
    def __init__(self) -> None:
        self._files: dict[str, SharedFile] = {}

    def add(self, path: str | Path, chunk_size: int, manifest: Manifest | None = None) -> Manifest:
        """Share a file. Builds its manifest unless one is given (e.g. a verified download)."""
        path = Path(path)
        manifest = manifest or build_manifest(path, chunk_size)
        if manifest.file_id in self._files:
            return manifest
        self._files[manifest.file_id] = SharedFile(manifest, path, os.open(path, os.O_RDONLY))
        return manifest

    def scan(self, directory: str | Path, chunk_size: int) -> list[Manifest]:
        """Share every regular file in `directory` (hidden and partial files are skipped)."""
        directory = Path(directory)
        if not directory.is_dir():
            return []
        return [
            self.add(p, chunk_size)
            for p in sorted(directory.iterdir())
            if p.is_file() and not p.name.startswith(".") and p.suffix not in SKIP_SUFFIXES
        ]

    def get(self, file_id: str) -> SharedFile | None:
        return self._files.get(file_id)

    def remove(self, file_id: str) -> None:
        shared = self._files.pop(file_id, None)
        if shared:
            os.close(shared.fd)

    def manifests(self) -> list[Manifest]:
        return [f.manifest for f in self._files.values()]

    def close(self) -> None:
        for file_id in list(self._files):
            self.remove(file_id)
