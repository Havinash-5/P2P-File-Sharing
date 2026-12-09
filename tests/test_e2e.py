"""Step 8: end-to-end tests with real processes, real HTTP and real signals.

Seven OS processes (directory + peer1..peer6) on 127.0.0.1:8300-8306, a 3 MiB file
in 64 KiB chunks, and a per-peer upload limit so the download lasts a few seconds.
Run only these:  pytest -m e2e      Skip them:  pytest -m "not e2e"
"""

import os
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

from cluster import DOWNLOADER, LocalCluster  # noqa: E402
from napster.manifest import build_manifest, sha256_file  # noqa: E402

pytestmark = pytest.mark.e2e

CHUNK = 64 * 1024
ENV = {
    "CHUNK_SIZE": str(CHUNK),
    "RATE_LIMIT_MIBPS": "0.4",          # 3 MiB / (4 x 0.4 MiB/s) ~ 2 s
    "HEARTBEAT_INTERVAL_S": "0.3",
    "PEER_TTL_S": "1.0",
    "CONNECT_TIMEOUT_S": "1.0",
    "READ_TIMEOUT_S": "2.0",
    "RETRY_BASE_DELAY_S": "0.05",
    "RETRY_MAX_DELAY_S": "0.3",
    "STALL_TIMEOUT_S": "20",
}


@pytest.fixture
def cluster(tmp_path):
    shared = tmp_path / "shared"
    shared.mkdir()
    (shared / "song.bin").write_bytes(os.urandom(48 * CHUNK))
    c = LocalCluster(tmp_path / "run", shared, ENV, base_port=8300)
    c.up()
    try:
        c.wait_ready(timeout=30)
        c.manifest = build_manifest(shared / "song.bin", CHUNK)
        yield c
    finally:
        c.down()


def status(c, file_id):
    return httpx.get(f"{c.url(DOWNLOADER)}/downloads/{file_id}", timeout=2).json()


def wait_for(c, file_id, predicate, timeout=30.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            s = status(c, file_id)
            if predicate(s):
                return s
        except httpx.HTTPError:
            pass                          # the downloader may be restarting
        time.sleep(0.05)
    raise TimeoutError(f"condition not reached; last status: {s}")


def start_download(c, **extra):
    r = httpx.post(f"{c.url(DOWNLOADER)}/downloads", json={"name": "song.bin", **extra}, timeout=5)
    r.raise_for_status()
    return r.json()["file_id"]


def test_source_crash_and_downloader_restart(cluster):
    c = cluster
    file_id = start_download(c)
    n = c.manifest.num_chunks

    s = wait_for(c, file_id, lambda s: s.get("chunks_done", 0) >= n // 4)
    busy = [p for p, k in s["in_flight"].items() if k > 0] or ["peer1"]
    c.kill(busy[0])                                     # an active source crashes

    wait_for(c, file_id, lambda s: s.get("chunks_done", 0) >= n // 2)
    c.kill(DOWNLOADER)                                  # the downloader crashes...
    c.start(DOWNLOADER)                                 # ...and comes back

    s = wait_for(c, file_id, lambda s: s["status"] in ("complete", "failed"))
    assert s["status"] == "complete" and s["hash_equal"] is True
    assert s["chunks_resumed"] >= n // 2
    assert s["refetched_saved_chunks"] == 0
    assert s["bytes_received"] >= c.manifest.size
    assert s["bytes_accepted"] == c.manifest.size
    assert s["session_bytes_accepted"] < c.manifest.size
    final = c.workdir / DOWNLOADER / "downloads" / file_id / "song.bin"
    assert sha256_file(final) == c.manifest.file_hash


def test_completed_download_is_reshared_after_real_restart(cluster):
    c = cluster
    file_id = start_download(c)
    s = wait_for(c, file_id, lambda s: s["status"] in ("complete", "failed"))
    assert s["status"] == "complete"
    c.kill(DOWNLOADER)
    c.start(DOWNLOADER)
    c.wait_ready()
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        holders = httpx.get(f"{c.url('directory')}/files/{file_id}/peers").json()
        if DOWNLOADER in {p["peer_id"] for p in holders}:
            break
        time.sleep(0.05)
    assert DOWNLOADER in {p["peer_id"] for p in holders}
    response = httpx.get(f"{c.url(DOWNLOADER)}/chunks/{file_id}/0")
    assert response.status_code == 200
    assert c.manifest.verify_chunk(0, response.content)
    assert httpx.get(f"{c.url(DOWNLOADER)}/downloads").json()[0]["status"] == "complete"


def test_corrupt_source_is_banned(cluster):
    c = cluster
    httpx.put(f"{c.url('peer2')}/admin/faults", json={"corrupt": True}).raise_for_status()
    file_id = start_download(c)
    s = wait_for(c, file_id, lambda s: s["status"] in ("complete", "failed"))
    assert s["status"] == "complete" and s["hash_equal"] is True
    assert s["corrupt_detected"] == 2 and s["banned_sources"] == ["peer2"]


def test_duplicate_requests_change_nothing(cluster):
    c = cluster
    file_id = start_download(c, duplicate_requests=True)
    s = wait_for(c, file_id, lambda s: s["status"] in ("complete", "failed"))
    n = c.manifest.num_chunks
    assert s["status"] == "complete" and s["hash_equal"] is True
    assert s["duplicates_ignored"] == n and s["duplicate_changed_chunks"] == 0
    repeats = sum(httpx.get(f"{c.url(p)}/stats").json()["duplicate_request_ids"]
                  for p in ("peer1", "peer2", "peer3", "peer4", "peer5"))
    assert repeats == n


def test_graceful_stop_leaves_directory_at_once(cluster):
    c = cluster
    c.stop("peer3")                                     # SIGTERM: peer says goodbye
    peers = {p["peer_id"]: p for p in httpx.get(f"{c.url('directory')}/peers").json()}
    assert peers["peer3"]["alive"] is False             # no need to wait for the TTL
    assert peers["peer4"]["alive"] is True


def test_crashed_peer_expires_after_ttl(cluster):
    c = cluster
    c.kill("peer4")                                     # SIGKILL: no goodbye
    alive = lambda: {p["peer_id"]: p["alive"] for p in httpx.get(f"{c.url('directory')}/peers").json()}
    assert alive()["peer4"] is True                     # the directory cannot know yet
    time.sleep(float(ENV["PEER_TTL_S"]) + 0.5)
    assert alive()["peer4"] is False                    # silence for longer than the TTL


def test_laptop_upload_and_interactive_clients_with_real_peers(cluster, tmp_path):
    """Real CLI -> peer1 storage -> restart -> peer4 download and directory UI."""
    c = cluster
    laptop = tmp_path / "Laptop Notes.pdf"
    data = b"uploaded from the laptop\0" * 12000
    laptop.write_bytes(data)

    def cli(*args):
        result = subprocess.run([sys.executable, "-m", "napster.cli", *args], cwd=ROOT,
                                text=True, capture_output=True, timeout=25)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    uploaded = cli("--peer", c.url("peer1"), "upload", str(laptop))
    assert "MATCH - peer1 now serves Laptop Notes.pdf" in uploaded
    manifest = build_manifest(laptop, CHUNK)
    laptop.unlink()  # The uploaded copy must be independent of the original path.
    c.kill("peer1")
    c.start("peer1")
    c.wait_ready()
    assert "Laptop Notes.pdf" in cli("--peer", c.url("peer4"), "files")
    assert "Already downloaded" in cli("--peer", c.url("peer1"), "download", manifest.file_id)
    output = cli("--peer", c.url("peer4"), "download", "Laptop Notes.pdf", "--verbose")
    assert "<- peer1: SHA-256 MATCH" in output
    assert f"Received file SHA-256: {manifest.file_hash}" in output
    final = c.workdir / "peer4" / "downloads" / manifest.file_id / manifest.name
    assert final.read_bytes() == data
    snapshot = cli("--directory", c.url("directory"), "directory", "--once")
    for command in ("upload", "files", "download manifest", "download sources"):
        assert command in snapshot
    assert "peer1" in snapshot and "peer4" in snapshot
