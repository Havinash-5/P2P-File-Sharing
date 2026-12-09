"""SQLite storage for the directory: which peers exist, which files exist, who holds what.

Liveness is "soft state": we never delete a peer when it goes quiet; we just
stop listing it once its last heartbeat is older than the TTL. A peer that
comes back simply heartbeats (or re-registers) and is listed again.
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path

from napster.manifest import Manifest

SCHEMA = """
CREATE TABLE IF NOT EXISTS peers (
    peer_id   TEXT PRIMARY KEY,
    address   TEXT NOT NULL,          -- base URL, e.g. http://peer1:8000
    last_seen REAL NOT NULL           -- directory's clock at the last register/heartbeat
);
CREATE TABLE IF NOT EXISTS files (
    file_id    TEXT PRIMARY KEY,      -- SHA-256 of the whole file
    name       TEXT NOT NULL,
    size       INTEGER NOT NULL,
    chunk_size INTEGER NOT NULL,
    manifest   TEXT NOT NULL          -- full manifest as JSON
);
CREATE TABLE IF NOT EXISTS peer_files (
    peer_id TEXT NOT NULL REFERENCES peers(peer_id),
    file_id TEXT NOT NULL REFERENCES files(file_id),
    PRIMARY KEY (peer_id, file_id)
);
"""


class DirectoryDB:
    def __init__(self, path: str | Path):
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        with self._tx() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript(SCHEMA)

    @contextmanager
    def _tx(self):
        """One connection per operation: commit on success, roll back on error."""
        conn = sqlite3.connect(self.path, timeout=10)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    # -- writes ----------------------------------------------------------
    def register_peer(self, peer_id: str, address: str, manifests: list[Manifest], now: float) -> None:
        """Insert or refresh a peer and replace the list of files it holds (one transaction)."""
        if len({m.file_id for m in manifests}) != len(manifests):
            raise ValueError("duplicate file IDs in registration")
        with self._tx() as conn:
            conn.execute(
                "INSERT INTO peers (peer_id, address, last_seen) VALUES (?, ?, ?) "
                "ON CONFLICT(peer_id) DO UPDATE SET address = excluded.address, last_seen = excluded.last_seen",
                (peer_id, address, now),
            )
            for m in manifests:
                existing = conn.execute("SELECT manifest FROM files WHERE file_id = ?", (m.file_id,)).fetchone()
                if existing:
                    known = Manifest.from_json(existing["manifest"])
                    if (known.size, known.chunk_size, known.chunk_hashes) != (m.size, m.chunk_size, m.chunk_hashes):
                        raise ValueError("file ID already registered with a different chunk layout")
                conn.execute(
                    "INSERT OR IGNORE INTO files (file_id, name, size, chunk_size, manifest) VALUES (?, ?, ?, ?, ?)",
                    (m.file_id, m.name, m.size, m.chunk_size, m.to_json()),
                )
            conn.execute("DELETE FROM peer_files WHERE peer_id = ?", (peer_id,))
            conn.executemany(
                "INSERT INTO peer_files (peer_id, file_id) VALUES (?, ?)",
                [(peer_id, m.file_id) for m in manifests],
            )

    def heartbeat(self, peer_id: str, now: float) -> bool:
        """Refresh last_seen. Returns False if the peer is unknown (it must register)."""
        with self._tx() as conn:
            cur = conn.execute("UPDATE peers SET last_seen = ? WHERE peer_id = ?", (now, peer_id))
            return cur.rowcount == 1

    def leave(self, peer_id: str) -> bool:
        """Graceful departure: make the peer look dead immediately."""
        with self._tx() as conn:
            cur = conn.execute("UPDATE peers SET last_seen = 0 WHERE peer_id = ?", (peer_id,))
            return cur.rowcount == 1

    # -- reads -----------------------------------------------------------
    def list_files(self, now: float, ttl: float, name: str | None = None) -> list[dict]:
        query = (
            "SELECT f.file_id, f.name, f.size, f.chunk_size, "
            "       COUNT(p.peer_id) AS live_peers "
            "FROM files f "
            "LEFT JOIN peer_files pf ON pf.file_id = f.file_id "
            "LEFT JOIN peers p ON p.peer_id = pf.peer_id AND p.last_seen > ? "
        )
        params: list = [now - ttl]
        if name is not None:
            query += "WHERE f.name = ? "
            params.append(name)
        query += "GROUP BY f.file_id ORDER BY f.name"
        with self._tx() as conn:
            return [dict(r) for r in conn.execute(query, params)]

    def get_manifest(self, file_id: str) -> Manifest | None:
        with self._tx() as conn:
            row = conn.execute("SELECT manifest FROM files WHERE file_id = ?", (file_id,)).fetchone()
        return Manifest.from_json(row["manifest"]) if row else None

    def live_peers_for(self, file_id: str, now: float, ttl: float) -> list[dict]:
        with self._tx() as conn:
            rows = conn.execute(
                "SELECT p.peer_id, p.address, ? - p.last_seen AS seen_ago "
                "FROM peers p JOIN peer_files pf ON pf.peer_id = p.peer_id "
                "WHERE pf.file_id = ? AND p.last_seen > ? ORDER BY p.peer_id",
                (now, file_id, now - ttl),
            )
            return [dict(r) for r in rows]

    def all_peers(self, now: float, ttl: float) -> list[dict]:
        with self._tx() as conn:
            rows = conn.execute(
                "SELECT p.peer_id, p.address, ? - p.last_seen AS seen_ago, p.last_seen > ? AS alive, "
                "       (SELECT COUNT(*) FROM peer_files pf WHERE pf.peer_id = p.peer_id) AS files "
                "FROM peers p ORDER BY p.peer_id",
                (now, now - ttl),
            )
            return [{**dict(r), "alive": bool(r["alive"])} for r in rows]
