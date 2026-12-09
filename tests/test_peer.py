import asyncio
import os
import time

import httpx
import pytest
from fastapi.testclient import TestClient

from napster.config import MiB, Settings
from napster.directory.app import create_app
from napster.manifest import build_manifest
from napster.peer.agent import DirectoryAgent
from napster.peer.server import PeerConfig, RateLimiter, create_peer_app
from napster.peer.store import FileStore

CHUNK = 4096
SETTINGS = Settings(chunk_size=CHUNK)


@pytest.fixture
def shared(tmp_path):
    d = tmp_path / "shared"
    d.mkdir()
    data = os.urandom(5 * CHUNK + 100)
    (d / "movie.bin").write_bytes(data)
    (d / ".hidden").write_bytes(b"x")
    (d / "half.part").write_bytes(b"x")
    return d, data


@pytest.fixture
def peer(tmp_path, shared):
    config = PeerConfig(peer_id="peer1", address="http://peer1", directory_url="http://dir",
                        data_dir=tmp_path / "data", shared_dir=shared[0])
    # No `with`: the lifespan (directory agent) does not run, we only test the HTTP endpoints.
    return TestClient(create_peer_app(config, SETTINGS))


def file_id_of(shared):
    return build_manifest(shared[0] / "movie.bin", CHUNK).file_id


def test_store_skips_hidden_and_partial_files(shared):
    store = FileStore()
    assert [m.name for m in store.scan(shared[0], CHUNK)] == ["movie.bin"]
    store.close()


def test_serves_every_chunk_correctly(peer, shared):
    m = build_manifest(shared[0] / "movie.bin", CHUNK)
    for i in range(m.num_chunks):
        r = peer.get(f"/chunks/{m.file_id}/{i}")
        assert r.status_code == 200
        assert int(r.headers["content-length"]) == len(r.content)
        assert m.verify_chunk(i, r.content)
    assert b"".join(peer.get(f"/chunks/{m.file_id}/{i}").content for i in range(m.num_chunks)) == shared[1]


def test_unknown_file_or_chunk_is_404(peer, shared):
    assert peer.get("/chunks/nope/0").status_code == 404
    assert peer.get(f"/chunks/{file_id_of(shared)}/99").status_code == 404


def test_corrupt_mode_breaks_the_hash(peer, shared):
    m = build_manifest(shared[0] / "movie.bin", CHUNK)
    peer.put("/admin/faults", json={"corrupt": True})
    bad = peer.get(f"/chunks/{m.file_id}/2").content
    assert len(bad) == CHUNK and not m.verify_chunk(2, bad)
    peer.put("/admin/faults", json={"corrupt": False})
    assert m.verify_chunk(2, peer.get(f"/chunks/{m.file_id}/2").content)


def test_repeated_request_ids_are_counted(peer, shared):
    fid = file_id_of(shared)
    peer.get(f"/chunks/{fid}/0", headers={"X-Request-ID": "req-A"})
    peer.get(f"/chunks/{fid}/1", headers={"X-Request-ID": "req-B"})
    peer.get(f"/chunks/{fid}/0", headers={"X-Request-ID": "req-A"})  # a retry
    stats = peer.get("/stats").json()
    assert stats["requests"] == 3
    assert stats["duplicate_request_ids"] == 1
    assert stats["chunks_served"] == 3


def test_rate_limiter_caps_throughput():
    async def main():
        limiter = RateLimiter(mibps=4.0)              # 4 MiB/s
        start = time.monotonic()
        for _ in range(8):
            await limiter.wait(MiB // 8)              # 1 MiB in total
        return time.monotonic() - start

    assert 0.22 <= asyncio.run(main()) < 0.6          # ideal 0.25 s


def test_agent_registers_and_recovers_after_directory_wipe(tmp_path, shared):
    settings = Settings(chunk_size=CHUNK, heartbeat_interval_s=0.05, peer_ttl_s=1.0)

    async def main():
        transport = httpx.ASGITransport(app=create_app(str(tmp_path / "a.db"), settings))
        async with httpx.AsyncClient(transport=transport) as client:
            store = FileStore()
            m = store.add(shared[0] / "movie.bin", CHUNK)
            agent = DirectoryAgent("http://dir", "peer1", "http://peer1", store, settings, client)
            task = asyncio.create_task(agent.run())
            await asyncio.wait_for(agent.registered.wait(), 2)
            peers = (await client.get(f"http://dir/files/{m.file_id}/peers")).json()
            assert [p["peer_id"] for p in peers] == ["peer1"]

            # The directory restarts with an empty database: the next heartbeat gets 404
            # and the agent registers again on its own.
            transport.app = create_app(str(tmp_path / "b.db"), settings)
            agent.registered.clear()
            await asyncio.wait_for(agent.registered.wait(), 2)
            assert len((await client.get(f"http://dir/files/{m.file_id}/peers")).json()) == 1

            task.cancel()
            await agent.leave()
            assert (await client.get(f"http://dir/files/{m.file_id}/peers")).json() == []
            store.close()

    asyncio.run(main())
