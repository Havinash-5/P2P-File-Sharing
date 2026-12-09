"""Shared settings for the directory server and the peers.

Every field can be overridden with an environment variable of the same name
(upper-case). docker-compose uses this to configure each container, and the
tests use it to shrink chunk sizes and timeouts so they run fast.
"""

from __future__ import annotations

import os
import math
from dataclasses import dataclass, fields

MiB = 1024 * 1024


@dataclass(frozen=True)
class Settings:
    # --- File layout (spec: "Each file will be divided into 1 MiB chunks") ---
    chunk_size: int = 1 * MiB

    # --- Downloader (spec: "at most four requests running at once") ---
    max_concurrent_requests: int = 4

    # --- Liveness tracking: peers send a heartbeat every interval; the
    # directory treats a peer as dead after peer_ttl_s without one
    # (3 missed heartbeats). ---
    heartbeat_interval_s: float = 2.0
    peer_ttl_s: float = 6.0

    # --- Per-request timeouts used by the downloader to notice a dead or
    # stuck source without waiting for the directory. ---
    connect_timeout_s: float = 2.0
    read_timeout_s: float = 5.0

    # --- Retry policy: exponential backoff with jitter, capped. ---
    retry_base_delay_s: float = 0.2
    retry_max_delay_s: float = 3.0

    # --- A source whose chunks fail the hash check this many times is
    # blacklisted for the rest of the download. ---
    max_corrupt_per_source: int = 2

    # --- Give up if no chunk at all could be completed for this long
    # (e.g. every source holding the file is gone). ---
    stall_timeout_s: float = 60.0

    def __post_init__(self) -> None:
        for name in ("chunk_size", "max_concurrent_requests", "max_corrupt_per_source"):
            value = getattr(self, name)
            if type(value) is not int or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        for name in ("heartbeat_interval_s", "peer_ttl_s", "connect_timeout_s",
                     "read_timeout_s", "stall_timeout_s", "retry_base_delay_s", "retry_max_delay_s"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
                raise ValueError(f"{name} must be finite")
            minimum = 0 if name.startswith("retry_") else 0.0
            if value < minimum or (not name.startswith("retry_") and value == 0):
                raise ValueError(f"{name} has an invalid delay")
        if self.retry_max_delay_s < self.retry_base_delay_s:
            raise ValueError("retry_max_delay_s must be at least retry_base_delay_s")

    @classmethod
    def from_env(cls, **overrides) -> "Settings":
        """Build settings from defaults, then env vars, then explicit overrides."""
        values = {}
        for f in fields(cls):
            raw = os.environ.get(f.name.upper())
            if raw is not None:
                values[f.name] = _cast(f.default, raw)
        values.update(overrides)
        return cls(**values)


def _cast(default, raw: str):
    """Convert an env-var string to the same type as the field's default."""
    if isinstance(default, bool):
        return raw.strip().lower() in {"1", "true", "yes", "on"}
    return type(default)(raw)
