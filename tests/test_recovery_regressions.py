"""Regression coverage for finalization, storage isolation and restart accounting."""

import asyncio
import dataclasses
import os

import httpx
import pytest

from conftest import CHUNK, FAST, run
from napster.peer.server import PeerConfig, create_peer_app


def test_completed_file_is_shared_after_peer_restart(make_swarm, monkeypatch):
    swarm = make_swarm(n_peers=2, n_chunks=4)

    async def main():
        await swarm.register()
        downloader = swarm.downloader()
        assert (await downloader.run(swarm.manifest.file_id)).status == "complete"
        downloader.checkpoint.close()

        real_client = httpx.AsyncClient
        monkeypatch.setattr(httpx, "AsyncClient",
                            lambda **kwargs: real_client(transport=swarm.transport, **kwargs))
        app = create_peer_app(PeerConfig(
            peer_id="peer6", address="http://peer6", directory_url="http://dir",
            data_dir=swarm.tmp / "downloader"), swarm.settings)
        swarm.transport.add("peer6", app)
        async with app.router.lifespan_context(app):
            await asyncio.wait_for(app.state.agent.registered.wait(), 2)
            response = await swarm.client.get(f"http://peer6/chunks/{swarm.manifest.file_id}/0")
            assert response.status_code == 200
            assert swarm.manifest.verify_chunk(0, response.content)
            peers = (await swarm.client.get(f"http://dir/files/{swarm.manifest.file_id}/peers")).json()
            assert "peer6" in {p["peer_id"] for p in peers}
            downloads = (await swarm.client.get("http://peer6/downloads")).json()
            assert downloads[0]["status"] == "complete"

    run(main())


def test_different_files_with_same_name_are_isolated(make_swarm):
    swarm = make_swarm(n_peers=1, n_chunks=8)
    other_dir = swarm.tmp / "other"
    other_dir.mkdir()
    other_data = os.urandom(len(swarm.data))
    other_path = other_dir / swarm.manifest.name
    other_path.write_bytes(other_data)
    other_manifest = swarm.peers["peer1"].state.store.add(other_path, CHUNK)

    async def main():
        await swarm.register()
        response = await swarm.client.post("http://dir/peers/register", json={
            "peer_id": "peer1", "address": "http://peer1",
            "files": [swarm.manifest.to_dict(), other_manifest.to_dict()]})
        response.raise_for_status()
        first, second = swarm.downloader(), swarm.downloader()
        results = await asyncio.gather(first.run(swarm.manifest.file_id), second.run(other_manifest.file_id))
        assert all(m.status == "complete" for m in results)
        assert first.final_path != second.final_path
        assert first.final_path.read_bytes() == swarm.data
        assert second.final_path.read_bytes() == other_data
        first.checkpoint.close()
        second.checkpoint.close()

    run(main())


def test_crash_after_rename_recovers_without_any_source(make_swarm, monkeypatch):
    swarm = make_swarm(n_peers=2, n_chunks=8)

    async def main():
        await swarm.register()
        downloader = swarm.downloader()
        real_set_status = downloader.checkpoint.set_status

        def crash_after_rename(file_id, status):
            if status == "complete":
                raise RuntimeError("simulated crash after final rename")
            real_set_status(file_id, status)

        monkeypatch.setattr(downloader.checkpoint, "set_status", crash_after_rename)
        assert (await downloader.run(swarm.manifest.file_id)).status == "failed"
        assert downloader.final_path.read_bytes() == swarm.data
        downloader.checkpoint.close()
        swarm.transport.down.update({"peer1", "peer2", "dir"})
        restarted = swarm.downloader()
        metrics = await restarted.run(swarm.manifest.file_id)
        assert metrics.status == "complete" and metrics.hash_equal is True
        assert metrics.chunks_resumed == swarm.manifest.num_chunks
        assert metrics.session_bytes_received == metrics.requests_sent == 0
        assert restarted.checkpoint.get(swarm.manifest.file_id)["status"] == "complete"
        restarted.checkpoint.close()

    run(main())


def test_partial_payload_is_still_counted_after_restart(make_swarm):
    settings = dataclasses.replace(FAST, max_concurrent_requests=1, stall_timeout_s=0.1)
    swarm = make_swarm(n_peers=1, n_chunks=4, settings=settings)
    swarm.transport.crash_after["peer1"] = 0

    async def main():
        await swarm.register()
        first = swarm.downloader()
        metrics = await first.run(swarm.manifest.file_id)
        assert metrics.status == "failed"
        assert metrics.bytes_received == CHUNK // 2
        assert metrics.bytes_accepted == 0
        first.checkpoint.close()

        swarm.transport.down.clear()
        swarm.transport.crash_after.clear()
        restarted = swarm.downloader()
        metrics = await restarted.run(swarm.manifest.file_id)
        assert metrics.status == "complete" and metrics.hash_equal is True
        assert metrics.bytes_received == len(swarm.data) + CHUNK // 2
        assert metrics.bytes_accepted == len(swarm.data)
        assert metrics.retransmitted_bytes == CHUNK // 2
        assert metrics.session_bytes_received == len(swarm.data)
        restarted.checkpoint.close()

    run(main())


def test_old_checkpoint_keeps_its_paths_and_reuses_valid_data(make_swarm):
    swarm = make_swarm(n_peers=1, n_chunks=4)
    downloads = swarm.tmp / "downloader" / "downloads"
    downloads.mkdir(parents=True)
    part = downloads / "video.bin.part"
    part.write_bytes(swarm.data[:CHUNK] + b"\0" * (len(swarm.data) - CHUNK))
    cp = swarm.checkpoint()
    cp.begin(swarm.manifest, part, downloads / "video.bin")
    cp.mark_done(swarm.manifest.file_id, 0)
    cp.close()

    async def main():
        await swarm.register()
        d = swarm.downloader()
        metrics = await d.run(swarm.manifest.file_id)
        assert metrics.status == "complete" and metrics.chunks_resumed == 1
        assert d.final_path == downloads / "video.bin"
        assert d.final_path.read_bytes() == swarm.data
        assert metrics.bytes_received == metrics.bytes_accepted == len(swarm.data)
        d.checkpoint.close()

    run(main())


@pytest.mark.parametrize("name", ["../escape.bin", "/tmp/escape.bin", "..", "bad\\path.bin"])
def test_manifest_name_cannot_escape_download_directory(make_swarm, name):
    swarm = make_swarm(n_peers=1, n_chunks=4)
    bad = dataclasses.replace(swarm.manifest, name=name)

    async def main():
        response = await swarm.client.post("http://dir/peers/register", json={
            "peer_id": "peer1", "address": "http://peer1", "files": [bad.to_dict()]})
        response.raise_for_status()
        d = swarm.downloader()
        metrics = await d.run(bad.file_id)
        assert metrics.status == "failed" and "plain filename" in metrics.error
        assert metrics.requests_sent == 0
        d.checkpoint.close()

    run(main())
