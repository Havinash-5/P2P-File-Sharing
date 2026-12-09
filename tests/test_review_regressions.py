"""Checks for directory updates, validation and reuse of completed downloads."""
import asyncio
import dataclasses

import httpx
import pytest
from fastapi.testclient import TestClient

from conftest import FAST, run
from napster.config import Settings
from napster.directory.app import create_app
from napster.manifest import build_manifest
from napster.peer.agent import DirectoryAgent
from napster.peer.manager import DownloadManager
from napster.peer.store import FileStore


@pytest.mark.parametrize("field,value", [
    ("size", -1), ("chunk_size", 0), ("size", 1.5),
    ("file_hash", "bad"), ("chunk_hashes", ["wrong"]),
])
def test_registration_rejects_invalid_manifest(tmp_path, field, value):
    path = tmp_path / "f"
    path.write_bytes(b"x")
    manifest = build_manifest(path, 1).to_dict()
    manifest[field] = value
    client = TestClient(create_app(str(tmp_path / "dir.db")))
    response = client.post("/peers/register", json={
        "peer_id": "p", "address": "http://p", "files": [manifest]})
    assert response.status_code == 422
    assert client.get("/peers").json() == []


def test_duplicate_and_conflicting_layout_registration_roll_back(tmp_path):
    path = tmp_path / "f"
    path.write_bytes(b"abcd")
    first = build_manifest(path, 2).to_dict()
    other = build_manifest(path, 4).to_dict()
    client = TestClient(create_app(str(tmp_path / "dir.db")))

    def register(files, address="http://p"):
        return client.post("/peers/register", json={
            "peer_id": "p", "address": address, "files": files})

    assert register([first]).status_code == 200
    assert register([first, first]).status_code == 422
    assert register([other], "http://changed").status_code == 422
    assert client.get("/peers").json()[0]["address"] == "http://p"
    assert client.get(f"/files/{first['file_id']}/manifest").json() == first
    assert len(client.get(f"/files/{first['file_id']}/peers").json()) == 1


@pytest.mark.parametrize("field,value", [
    ("chunk_size", 0), ("max_concurrent_requests", 0), ("max_concurrent_requests", 1.5),
    ("read_timeout_s", 0), ("connect_timeout_s", -1), ("stall_timeout_s", float("inf")),
    ("heartbeat_interval_s", float("nan")), ("retry_base_delay_s", -1),
])
def test_invalid_settings_fail_at_construction(field, value):
    with pytest.raises(ValueError):
        dataclasses.replace(Settings(), **{field: value})


def test_failed_file_update_is_retried_and_later_updates_are_kept(tmp_path):
    async def main():
        store = FileStore()
        path = tmp_path / "one"
        path.write_bytes(b"first")
        store.add(path, 16)
        attempts = []
        retried = asyncio.Event()
        initial = asyncio.Event()

        async def handle(request):
            if request.url.path.endswith("/register"):
                import json
                body = json.loads(request.content)
                attempts.append(body["files"])
                if len(attempts) == 1:
                    initial.set()
                elif len(attempts) == 2:
                    return httpx.Response(503)
                elif len(attempts) == 3:
                    # Another completed file arrives while registration is in progress.
                    path2 = tmp_path / "two"
                    path2.write_bytes(b"second")
                    store.add(path2, 16)
                    agent.reannounce()
                elif len(attempts) == 4:
                    retried.set()
            return httpx.Response(200)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
            agent = DirectoryAgent("http://dir", "p", "http://p", store, FAST, client)
            task = asyncio.create_task(agent.run())
            try:
                await asyncio.wait_for(initial.wait(), 1)
                agent.reannounce()
                await asyncio.wait_for(retried.wait(), 1)
                assert len(attempts[3]) == 2
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                store.close()
    run(main())


@pytest.mark.parametrize("damage", ["truncate", "same_size", "missing"])
def test_completed_download_is_checked_before_reuse(make_swarm, damage):
    swarm = make_swarm(n_peers=1, n_chunks=3)

    async def main():
        await swarm.register()
        removed = []
        manager = DownloadManager(peer_id="peer6", directory_url="http://dir",
                                  data_dir=swarm.tmp / "managed", settings=FAST,
                                  client=swarm.client, on_delete=removed.append)
        try:
            manager.start(swarm.manifest.file_id)
            await manager.jobs[swarm.manifest.file_id][1]
            assert manager.start(swarm.manifest.file_id)["already_downloaded"]
            path = manager.jobs[swarm.manifest.file_id][0].final_path
            if damage == "missing":
                path.unlink()
            elif damage == "truncate":
                path.write_bytes(b"x")
            else:
                path.write_bytes(b"x" * len(swarm.data))
            status = manager.start(swarm.manifest.file_id)
            assert not status.get("already_downloaded")
            assert removed == [swarm.manifest.file_id]
            await manager.jobs[swarm.manifest.file_id][1]
            assert path.read_bytes() == swarm.data
        finally:
            await manager.close()
    run(main())
