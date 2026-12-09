"""Shared durable I/O helpers for chunk serving, uploads and downloads."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import Callable


def sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


async def finish_thread(fn: Callable, *args):
    """Finish I/O before cancellation allows its resources to be closed."""
    task = asyncio.create_task(asyncio.to_thread(fn, *args))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await task
        raise
