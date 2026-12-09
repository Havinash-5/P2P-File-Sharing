"""Split files into fixed-size chunks and describe them with SHA-256 hashes.

A manifest is the "fingerprint sheet" of a file: its size, the chunk size, the
SHA-256 of every chunk and the SHA-256 of the whole file. The whole-file hash is
also the file's identifier (content addressing), so two peers holding the same
bytes always advertise the same file_id.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Manifest:
    name: str
    size: int
    chunk_size: int
    chunk_hashes: tuple[str, ...]
    file_hash: str

    def __post_init__(self) -> None:
        num_chunks(self.size, self.chunk_size)
        if not isinstance(self.name, str) or not self.name:
            raise ValueError("manifest name must be a nonempty string")
        if not isinstance(self.chunk_hashes, (tuple, list)):
            raise ValueError("chunk hashes must be a list or tuple")
        for value in (self.file_hash, *self.chunk_hashes):
            if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
                raise ValueError("manifest hashes must be lowercase SHA-256 hashes")
        if self.num_chunks != num_chunks(self.size, self.chunk_size):
            raise ValueError("manifest chunk count does not match size / chunk_size")

    @property
    def file_id(self) -> str:
        return self.file_hash

    @property
    def num_chunks(self) -> int:
        return len(self.chunk_hashes)

    def chunk_range(self, index: int) -> tuple[int, int]:
        """Return (offset, length) of chunk `index`. The last chunk may be shorter."""
        if not 0 <= index < self.num_chunks:
            raise IndexError(f"chunk {index} out of range 0..{self.num_chunks - 1}")
        offset = index * self.chunk_size
        return offset, min(self.chunk_size, self.size - offset)

    def verify_chunk(self, index: int, data: bytes) -> bool:
        """True if `data` is exactly the original bytes of chunk `index`."""
        return sha256_hex(data) == self.chunk_hashes[index]

    # -- serialisation ---------------------------------------------------
    def to_dict(self) -> dict:
        return {
            "file_id": self.file_id,
            "name": self.name,
            "size": self.size,
            "chunk_size": self.chunk_size,
            "chunk_hashes": list(self.chunk_hashes),
            "file_hash": self.file_hash,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "Manifest":
        m = cls(
            name=d["name"],
            size=d["size"],
            chunk_size=d["chunk_size"],
            chunk_hashes=tuple(d["chunk_hashes"]),
            file_hash=d["file_hash"],
        )
        if m.num_chunks != num_chunks(m.size, m.chunk_size):
            raise ValueError("manifest chunk count does not match size / chunk_size")
        if "file_id" in d and d["file_id"] != m.file_id:
            raise ValueError("manifest file_id does not match file_hash")
        return m

    def to_json(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def from_json(cls, text: str) -> "Manifest":
        return cls.from_dict(json.loads(text))


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def num_chunks(size: int, chunk_size: int) -> int:
    """Number of chunks needed for `size` bytes (ceiling division)."""
    if type(size) is not int or size < 0:
        raise ValueError("file size must be a nonnegative integer")
    if type(chunk_size) is not int or chunk_size <= 0:
        raise ValueError("chunk size must be a positive integer")
    return (size + chunk_size - 1) // chunk_size


def build_manifest(path: str | Path, chunk_size: int, name: str | None = None) -> Manifest:
    """Read the file once, hashing every chunk and the whole file in the same pass."""
    num_chunks(0, chunk_size)
    path = Path(path)
    whole = hashlib.sha256()
    chunk_hashes = []
    size = 0
    with open(path, "rb") as f:
        while data := f.read(chunk_size):
            whole.update(data)
            chunk_hashes.append(sha256_hex(data))
            size += len(data)
    return Manifest(
        name=name or path.name,
        size=size,
        chunk_size=chunk_size,
        chunk_hashes=tuple(chunk_hashes),
        file_hash=whole.hexdigest(),
    )


def read_chunk(fd: int, manifest: Manifest, index: int) -> bytes:
    """Read chunk `index` from an open file descriptor without moving its offset."""
    offset, length = manifest.chunk_range(index)
    return os.pread(fd, length, offset)


def sha256_file(path: str | Path, block_size: int = 4 * 1024 * 1024) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while block := f.read(block_size):
            h.update(block)
    return h.hexdigest()
