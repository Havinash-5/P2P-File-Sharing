"""Bounded, cursor-based diagnostic events, separate from correctness state."""

from __future__ import annotations

import threading
import time
import uuid
from collections import deque


class ActivityLog:
    def __init__(self, capacity: int = 4096):
        self.session_id = uuid.uuid4().hex
        self._entries: deque[dict] = deque(maxlen=capacity)
        self._sequence = 0
        self._lock = threading.Lock()

    def append(self, kind: str, **details) -> dict:
        with self._lock:
            self._sequence += 1
            entry = {"seq": self._sequence, "time": time.time(), "kind": kind, **details}
            self._entries.append(entry)
            return dict(entry)

    def read(self, after: int = 0, limit: int = 200) -> dict:
        with self._lock:
            first = self._entries[0]["seq"] if self._entries else self._sequence + 1
            entries = [dict(e) for e in self._entries if e["seq"] > after][:limit]
            return {"session_id": self.session_id, "entries": entries,
                    "first_seq": first, "latest_seq": self._sequence,
                    "next_seq": entries[-1]["seq"] if entries else after,
                    "truncated": after < first - 1}
