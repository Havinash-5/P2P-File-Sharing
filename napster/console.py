"""Dependency-free terminal views and cursor handling for diagnostic logs."""
from __future__ import annotations

import shutil
import sys
from collections import deque


def text(value: object) -> str:
    return "".join(c if c.isprintable() else " " for c in str(value))


def trace_lines(event: dict, verbose: bool = False) -> list[str]:
    if event["kind"] == "chunk_verified":
        status = "MATCH" if event["match"] else "MISMATCH - rejected"
        duplicate = " (duplicate)" if event.get("duplicate") else ""
        prefix = f"Chunk {event['chunk']} <- {text(event['peer_id'])}{duplicate}: SHA-256 {status}"
        if verbose:
            return [prefix, f"  expected: {event['expected_hash']}", f"  received: {event['actual_hash']}"]
        return [f"{prefix} | expected={event['expected_hash'][:12]} received={event['actual_hash'][:12]}"]
    if event["kind"] == "event":
        return [text(event["message"])]
    if event["kind"] == "duplicate_ignored":
        return [f"Chunk {event['chunk']} <- {text(event['peer_id'])}: duplicate ignored"]
    return []


class ProgressView:
    def __init__(self, verbose: bool = False):
        self.verbose, self.tty = verbose, sys.stdout.isatty()
        self.recent: deque[str] = deque(maxlen=6)
        self._height, self._last_line = 0, ""

    def note(self, message: str) -> None:
        message = text(message)
        self.recent.append(message)
        if not self.tty:
            print(message)

    def event(self, event: dict) -> None:
        for line in trace_lines(event, self.verbose):
            self.note(line)

    def render(self, status: dict) -> None:
        n, done = status.get("num_chunks", 0), status.get("chunks_done", 0)
        ratio = done / n if n else (1.0 if status.get("status") == "complete" else 0.0)
        ratio = max(0.0, min(1.0, ratio))
        bar = "#" * int(28 * ratio)
        rate = status.get("session_bytes_accepted", 0) / 1048576 / max(status.get("elapsed_s", 0), 1e-9)
        line = f"[{bar:<28}] {ratio:6.1%} | {done}/{n} chunks | {rate:.1f} MiB/s | {status['status']}"
        if not self.tty:
            if line != self._last_line:
                print(line)
                self._last_line = line
            return
        transfers = [f"  Chunk {e['chunk']} <- {text(e['peer_id'])}: {e['received'] / 1024:.0f}/{e['size'] / 1024:.0f} KiB"
                     for e in status.get("active_chunks", [])]
        lines = [line, "Active chunk transfers:"] + (transfers or ["  Waiting / verifying / saving"])
        lines += ["Recent hash checks and events:", *self.recent]
        self.clear()
        width = max(20, shutil.get_terminal_size((100, 30)).columns - 1)
        for current in lines:
            print(text(current)[:width])
        self._height = len(lines)

    def clear(self) -> None:
        if self.tty and self._height:
            sys.stdout.write(f"\033[{self._height}A\033[J")
            sys.stdout.flush()
            self._height = 0


class EventCursor:
    def __init__(self):
        self.session_id: str | None = None
        self.after = 0

    def read(self, client, url: str, limit: int = 200) -> tuple[list[dict], list[str]]:
        entries, notices = [], []
        while True:
            response = client.get(url, params={"after": self.after, "limit": limit})
            response.raise_for_status()
            page = response.json()
            session = page.get("session_id")
            if self.session_id is not None and session != self.session_id:
                notices.append("Peer/server restarted: diagnostic history starts a new session; saved progress is separate.")
                self.session_id, self.after = session, 0
                continue
            self.session_id = session
            if page.get("truncated"):
                notices.append("Older diagnostic entries expired from the bounded history.")
            entries.extend(page["entries"])
            self.after = page["next_seq"]
            if self.after >= page.get("latest_seq", self.after) or not page["entries"]:
                return entries, notices
