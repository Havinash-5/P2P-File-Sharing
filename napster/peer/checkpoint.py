"""Durable progress record for downloads, stored in SQLite.

The one rule that makes resuming safe: a chunk is marked 'done' only AFTER its
bytes were verified and forced to disk. So after a crash at any moment, every
'done' row points at good data. (On resume we still re-verify, which also
catches damage to the partial file.)
"""

from __future__ import annotations

import sqlite3
import threading
import time
import uuid
from pathlib import Path

from napster.manifest import Manifest

SCHEMA = """
CREATE TABLE IF NOT EXISTS downloads (
    file_id    TEXT PRIMARY KEY,
    manifest   TEXT NOT NULL,
    part_path  TEXT NOT NULL,
    final_path TEXT NOT NULL,
    status     TEXT NOT NULL,         -- 'active' | 'complete'
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS chunks (
    file_id      TEXT NOT NULL REFERENCES downloads(file_id) ON DELETE CASCADE,
    idx          INTEGER NOT NULL,
    request_id   TEXT NOT NULL,       -- one ID per chunk, reused for every retry
    status       TEXT NOT NULL,       -- 'pending' | 'done'
    completed_at REAL,
    PRIMARY KEY (file_id, idx)
);
CREATE TABLE IF NOT EXISTS transfer_bytes (
    file_id TEXT PRIMARY KEY REFERENCES downloads(file_id) ON DELETE CASCADE,
    received INTEGER NOT NULL DEFAULT 0
);
"""


class Checkpoint:
    def __init__(self, path: str | Path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        # One connection, used from the event loop and from worker threads, so guard it.
        self._conn = sqlite3.connect(str(path), check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=FULL")   # a commit is on disk when it returns
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._conn.executescript(SCHEMA)

    def _write(self, sql: str, params=()) -> int:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(sql, params)
                self._conn.execute("COMMIT")
                return cur.rowcount
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise

    def _read(self, sql: str, params=()) -> list[sqlite3.Row]:
        with self._lock:
            return self._conn.execute(sql, params).fetchall()

    # -- downloads ---------------------------------------------------------
    def begin(self, manifest: Manifest, part_path: Path, final_path: Path) -> bool:
        """Create the record (all chunks pending) unless it exists. Returns True if new."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    "INSERT OR IGNORE INTO downloads VALUES (?, ?, ?, ?, 'active', ?)",
                    (manifest.file_id, manifest.to_json(), str(part_path), str(final_path), time.time()))
                created = cur.rowcount == 1
                if created:
                    self._conn.executemany(
                        "INSERT INTO chunks (file_id, idx, request_id, status) VALUES (?, ?, ?, 'pending')",
                        [(manifest.file_id, i, uuid.uuid4().hex) for i in range(manifest.num_chunks)])
                self._conn.execute("INSERT OR IGNORE INTO transfer_bytes (file_id) VALUES (?)",
                                   (manifest.file_id,))
                self._conn.execute("COMMIT")
                return created
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise

    def get(self, file_id: str) -> dict | None:
        rows = self._read("SELECT * FROM downloads WHERE file_id = ?", (file_id,))
        return dict(rows[0]) if rows else None

    def manifest(self, file_id: str) -> Manifest | None:
        row = self.get(file_id)
        return Manifest.from_json(row["manifest"]) if row else None

    def set_status(self, file_id: str, status: str) -> None:
        self._write("UPDATE downloads SET status = ? WHERE file_id = ?", (status, file_id))

    def active(self) -> list[str]:
        return [r["file_id"] for r in self._read("SELECT file_id FROM downloads WHERE status = 'active'")]

    def downloads(self) -> list[dict]:
        return [dict(r) for r in self._read("SELECT * FROM downloads ORDER BY created_at")]

    def received_bytes(self, file_id: str) -> int:
        rows = self._read("SELECT received FROM transfer_bytes WHERE file_id = ?", (file_id,))
        return rows[0]["received"] if rows else 0

    def record_received(self, file_id: str, nbytes: int) -> None:
        """Durably count each received payload piece, including unfinished attempts."""
        self._write("UPDATE transfer_bytes SET received = received + ? WHERE file_id = ?",
                    (nbytes, file_id))

    def ensure_received(self, file_id: str, minimum: int) -> int:
        """Older checkpoints have no byte ledger; their verified bytes are a lower bound."""
        self._write("UPDATE transfer_bytes SET received = MAX(received, ?) WHERE file_id = ?",
                    (minimum, file_id))
        return self.received_bytes(file_id)

    def delete(self, file_id: str) -> None:
        self._write("DELETE FROM downloads WHERE file_id = ?", (file_id,))

    # -- chunks ------------------------------------------------------------
    def request_ids(self, file_id: str) -> dict[int, str]:
        return {r["idx"]: r["request_id"]
                for r in self._read("SELECT idx, request_id FROM chunks WHERE file_id = ?", (file_id,))}

    def done_chunks(self, file_id: str) -> set[int]:
        return {r["idx"] for r in self._read(
            "SELECT idx FROM chunks WHERE file_id = ? AND status = 'done'", (file_id,))}

    def mark_done(self, file_id: str, idx: int) -> bool:
        """Record a verified, durably written chunk. Idempotent: returns False if it was
        already done, and then changes nothing (not even completed_at)."""
        return self._write(
            "UPDATE chunks SET status = 'done', completed_at = ? "
            "WHERE file_id = ? AND idx = ? AND status = 'pending'",
            (time.time(), file_id, idx)) == 1

    def mark_pending(self, file_id: str, idxs: set[int]) -> None:
        """Send chunks back to 'pending' (their saved bytes failed re-verification)."""
        if idxs:
            marks = ",".join("?" * len(idxs))
            self._write(f"UPDATE chunks SET status = 'pending', completed_at = NULL "
                        f"WHERE file_id = ? AND idx IN ({marks})", (file_id, *sorted(idxs)))

    def chunk(self, file_id: str, idx: int) -> dict:
        return dict(self._read("SELECT * FROM chunks WHERE file_id = ? AND idx = ?", (file_id, idx))[0])

    def close(self) -> None:
        with self._lock:
            self._conn.close()
