"""Peer CLI, streamed laptop uploads, discovery, traces and directory visibility."""
import asyncio
import hashlib
import json
from contextlib import AsyncExitStack

import httpx
import pytest

from conftest import CHUNK, run
from napster import cli
from napster.activity import ActivityLog
from napster.console import EventCursor
from napster.manifest import sha256_hex
from napster.peer.server import PeerConfig, create_peer_app
from napster.peer.store import FileStore
from napster.peer.uploads import UploadStore


async def pieces(data):
    for start in range(0, len(data), 7777):
        yield data[start:start + 7777]


def test_uploaded_file_is_discovered_downloaded_and_traced(make_swarm, monkeypatch):
    swarm = make_swarm(n_peers=2, n_chunks=2)
    real_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: real_client(transport=swarm.transport, **kw))
    data = b"laptop document\0" * 19000

    async def main():
        async with AsyncExitStack() as stack:
            for app in swarm.peers.values():
                await stack.enter_async_context(app.router.lifespan_context(app))
                await asyncio.wait_for(app.state.agent.registered.wait(), 3)
            uploaded = await swarm.client.post("http://peer1/uploads", params={"name": "My Notes.pdf"},
                                               content=pieces(data), headers={"Content-Length": str(len(data))})
            assert uploaded.status_code == 201, uploaded.text
            info = uploaded.json()
            assert info["registered"] is True and info["peer_id"] == "peer1"
            assert info["sha256"] == sha256_hex(data)
            own = (await swarm.client.post("http://peer1/downloads", json={"file_id": info["file_id"]})).json()
            assert own["already_shared"] is True and own["actual_file_hash"] == sha256_hex(data)
            rows = (await swarm.client.get("http://peer2/directory/files")).json()
            assert any(r["file_id"] == info["file_id"] and r["live_peers"] == 1 for r in rows)
            await swarm.client.get("http://peer2/directory/peers")
            response = await swarm.client.post("http://peer2/downloads", json={"name": "My Notes.pdf", "trace": True})
            assert response.status_code == 200
            job = swarm.peers["peer2"].state.downloads.jobs[info["file_id"]]
            await asyncio.wait_for(job[1], 10)
            downloader = job[0]
            assert downloader.metrics.status == "complete", downloader.metrics.error
            assert downloader.final_path.read_bytes() == data
            assert downloader.metrics.max_concurrent_requests <= 4
            trace = (await swarm.client.get(f"http://peer2/downloads/{info['file_id']}/trace", params={"limit": 1000})).json()
            checks = [e for e in trace["entries"] if e["kind"] == "chunk_verified"]
            assert len(checks) == info["num_chunks"]
            for event in checks:
                offset = event["chunk"] * CHUNK
                assert event["peer_id"] == "peer1" and event["match"] is True
                assert event["expected_hash"] == event["actual_hash"] == sha256_hex(data[offset:offset + CHUNK])
            status = (await swarm.client.get(f"http://peer2/downloads/{info['file_id']}")).json()
            assert status["expected_file_hash"] == status["actual_file_hash"] == sha256_hex(data)
            events = (await swarm.client.get("http://dir/activity", params={"limit": 1000})).json()["entries"]
            assert any(e["peer_id"] == "peer1" and e["command"] == "upload" and "My Notes.pdf" in e["files"] for e in events)
            for command in ("files", "peers", "download lookup", "download manifest", "download sources"):
                assert any(e["peer_id"] == "peer2" and e["command"] == command and e["status"] == 200 for e in events)
            # The local original is not needed to serve the durable copy. Recreate
            # peer1 with no SHARED_DIR and the same DATA_DIR, as after a restart.
            return info

    info = run(main())

    async def restart():
        app = create_peer_app(PeerConfig(peer_id="peer1", address="http://peer1", directory_url="http://dir",
                                        data_dir=swarm.tmp / "peer1"), swarm.settings)
        swarm.transport.add("peer1", app)
        async with app.router.lifespan_context(app):
            await asyncio.wait_for(app.state.agent.registered.wait(), 3)
            shared = (await swarm.client.get("http://peer1/shared")).json()
            assert [r["file_id"] for r in shared] == [info["file_id"]]
            chunk = await swarm.client.get(f"http://peer1/chunks/{info['file_id']}/0")
            assert chunk.content == data[:CHUNK]
    run(restart())


def test_every_peer_can_upload_and_announce(make_swarm, monkeypatch):
    swarm = make_swarm(n_peers=6, n_chunks=1)
    real_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: real_client(transport=swarm.transport, **kw))

    async def main():
        async with AsyncExitStack() as stack:
            for pid, app in swarm.peers.items():
                await stack.enter_async_context(app.router.lifespan_context(app))
                response = await swarm.client.post(f"http://{pid}/uploads", params={"name": f"{pid}.txt"},
                                                    content=f"uploaded at {pid}".encode())
                assert response.status_code == 201, response.text
                result = response.json()
                assert result["registered"] is True
                holders = (await swarm.client.get(f"http://dir/files/{result['file_id']}/peers")).json()
                assert [p["peer_id"] for p in holders] == [pid]
                assert (await swarm.client.get(f"http://{pid}/chunks/{result['file_id']}/0")).content == f"uploaded at {pid}".encode()
    run(main())


def test_upload_during_directory_outage_is_saved_then_announced(make_swarm, monkeypatch):
    swarm = make_swarm(n_peers=1, n_chunks=1)
    real_client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: real_client(transport=swarm.transport, **kw))

    async def main():
        app = swarm.peers["peer1"]
        async with app.router.lifespan_context(app):
            await asyncio.wait_for(app.state.agent.registered.wait(), 3)
            swarm.transport.down.add("dir")
            response = await swarm.client.post("http://peer1/uploads", params={"name": "offline.txt"}, content=b"offline copy")
            assert response.status_code == 201 and response.json()["registered"] is False
            fid = response.json()["file_id"]
            assert (await swarm.client.get(f"http://peer1/chunks/{fid}/0")).content == b"offline copy"
            swarm.transport.down.remove("dir")
            for _ in range(50):
                holders = await swarm.client.get(f"http://dir/files/{fid}/peers")
                if holders.status_code == 200 and holders.json():
                    assert holders.json()[0]["peer_id"] == "peer1"
                    break
                await asyncio.sleep(0.05)
            else:
                raise AssertionError("upload was not reannounced after directory recovery")
    run(main())


@pytest.mark.parametrize("name", ["../escape", "/tmp/escape", "..", "bad\\name", "bad\x00name", "bad\nname"])
def test_upload_rejects_invalid_names(tmp_path, name):
    store = FileStore()
    uploads = UploadStore(tmp_path / "uploads", 1024)
    with pytest.raises(ValueError, match="plain filename"):
        run(uploads.receive(pieces(b"data"), name, store))
    assert list((tmp_path / "uploads").iterdir()) == []
    store.close()


def test_upload_empty_duplicate_same_names_and_metadata_filename(tmp_path):
    store = FileStore()
    uploads = UploadStore(tmp_path / "uploads", 1024)

    async def main():
        a = await uploads.receive(pieces(b"first"), "same.txt", store)
        b = await uploads.receive(pieces(b"second"), "same.txt", store)
        duplicate = await uploads.receive(pieces(b"first"), "renamed.txt", store)
        empty = await uploads.receive(pieces(b""), "manifest.json", store)
        assert a.file_id != b.file_id
        assert duplicate == a
        assert empty.num_chunks == 0
        assert len(store.manifests()) == 3
        return a, b, empty
    expected = run(main())
    store.close()
    restored = FileStore()
    uploads.restore(restored)
    assert {m.file_id for m in restored.manifests()} == {m.file_id for m in expected}
    restored.close()


def test_interrupted_upload_does_not_publish_or_leave_staging_files(tmp_path):
    uploads, store = UploadStore(tmp_path / "uploads", 1024), FileStore()

    async def interrupted():
        yield b"some data"
        raise RuntimeError("connection interrupted")
    with pytest.raises(RuntimeError, match="interrupted"):
        run(uploads.receive(interrupted(), "notes.txt", store))
    with pytest.raises(ValueError, match="incomplete upload"):
        run(uploads.receive(pieces(b"short"), "notes.txt", store, expected_size=100))
    assert not store.manifests() and list(uploads.root.iterdir()) == []
    store.close()


def test_corrupted_saved_upload_is_not_shared(tmp_path):
    uploads, store = UploadStore(tmp_path / "uploads", 1024), FileStore()
    manifest = run(uploads.receive(pieces(b"original"), "notes.txt", store))
    store.close()
    (uploads.root / manifest.file_id / "content").write_bytes(b"damaged!")
    restored = FileStore()
    uploads.restore(restored)
    assert not restored.manifests()
    restored.close()


def test_upload_of_already_shared_bytes_uses_its_own_copy(tmp_path):
    original = tmp_path / "original.txt"
    original.write_bytes(b"original content")
    store = FileStore()
    known = store.add(original, 1024)
    uploads = UploadStore(tmp_path / "uploads", 1024)
    uploaded = run(uploads.receive(pieces(b"original content"), "another-name.txt", store))
    assert uploaded == known
    original.write_bytes(b"changed on laptop")
    assert store.get(known.file_id).read_chunk(0) == b"original content"
    store.close()


def test_directory_activity_pagination_and_restart_cursor():
    current = ActivityLog(capacity=2)
    for n in range(3):
        current.append("request", number=n)

    def handle(request):
        return httpx.Response(200, json=current.read(int(request.url.params["after"]), int(request.url.params["limit"])))

    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        cursor = EventCursor()
        events, notices = cursor.read(client, "http://dir/activity", limit=1)
        assert [e["number"] for e in events] == [1, 2]
        assert any("expired" in n for n in notices)
        current = ActivityLog()
        current.append("request", number=99)
        events, notices = cursor.read(client, "http://dir/activity", limit=1)
        assert [e["number"] for e in events] == [99]
        assert any("restarted" in n for n in notices)


def test_cli_streams_laptop_file_to_selected_peer(tmp_path, capsys):
    path = tmp_path / "My laptop notes.pdf"
    data = b"contents from the laptop" * 10000
    path.write_bytes(data)

    def handle(request):
        assert request.url.host == "peer2" and request.url.path == "/uploads"
        assert request.url.params["name"] == path.name
        assert request.read() == data
        return httpx.Response(201, json={"peer_id": "peer2", "name": path.name, "size": len(data),
                                       "sha256": hashlib.sha256(data).hexdigest(), "file_id": "id", "registered": True})
    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        assert cli.upload("http://peer2", str(path), client) == 0
        assert cli.upload("http://peer2", str(tmp_path / "missing"), client) == 1
    assert "MATCH - peer2 now serves My laptop notes.pdf" in capsys.readouterr().out


@pytest.mark.parametrize("argv", [["--peer", "peer2", "download", "notes.pdf", "--verbose"],
                                  ["download", "notes.pdf", "--peer", "peer2", "--verbose"]])
def test_cli_connection_flags_before_or_after_command(argv):
    args = cli.parser().parse_args(argv)
    assert args.peer == "peer2" and args.verbose is True and args.name == "notes.pdf"


def test_container_cli_defaults_to_its_own_peer(monkeypatch):
    monkeypatch.setenv("PEER_ID", "peer4")
    monkeypatch.setenv("DIRECTORY_URL", "http://directory:8000")
    monkeypatch.setenv("PORT", "8000")
    args = cli.parser().parse_args(["shell"])
    assert args.peer == "http://127.0.0.1:8000" and args.directory == "http://directory:8000"
    assert cli.peer_url("peer2") == "http://peer2:8000"


def test_interactive_shell_selects_file_and_handles_spaces(monkeypatch):
    commands = iter(["files", "download 1", 'upload "/tmp/My Notes.pdf"', "use peer2", "whoami", "exit"])
    monkeypatch.setattr("builtins.input", lambda prompt: next(commands))
    calls = []
    monkeypatch.setattr(cli, "download", lambda peer, name, client, verbose: calls.append((peer, name)) or 0)
    monkeypatch.setattr(cli, "upload", lambda peer, path, client, name: calls.append((peer, path)) or 0)

    def handle(request):
        if request.url.path == "/health":
            return httpx.Response(200, json={"peer_id": "peer2"})
        assert request.url.path == "/directory/files"
        return httpx.Response(200, json=[{"name": "My Notes.pdf", "size": 100, "live_peers": 1, "file_id": "f" * 64}])
    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        assert cli.shell(cli.parser().parse_args(["--peer", "peer1", "shell"]), client) == 0
    assert calls == [("http://127.0.0.1:8001", "f" * 64), ("http://127.0.0.1:8001", "/tmp/My Notes.pdf")]


def test_download_cli_shows_real_chunk_source_and_hashes(capsys):
    digest = sha256_hex(b"downloaded")

    def handle(request):
        if request.method == "POST":
            assert json.loads(request.content)["trace"] is True
            return httpx.Response(200, json={"file_id": digest})
        if request.url.path.endswith("/trace"):
            return httpx.Response(200, json={"session_id": "s", "next_seq": 1, "latest_seq": 1,
                "entries": [{"seq": 1, "kind": "chunk_verified", "chunk": 0, "peer_id": "peer3",
                             "expected_hash": digest, "actual_hash": digest, "match": True}]})
        return httpx.Response(200, json={"status": "complete", "num_chunks": 1, "chunks_done": 1,
                                        "expected_file_hash": digest, "actual_file_hash": digest, "hash_equal": True})
    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        assert cli.download("http://peer2", "notes.pdf", client, verbose=True) == 0
    out = capsys.readouterr().out
    assert "Chunk 0 <- peer3: SHA-256 MATCH" in out
    assert "100.0%" in out and f"expected: {digest}" in out and f"received: {digest}" in out


def test_directory_console_displays_peer_commands(capsys):
    log = ActivityLog()
    log.append("request", peer_id="peer2", command="files", method="GET", path="/files",
               status=200, duration_ms=1.2, query={})
    with httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200, json=log.read()))) as client:
        assert cli.directory_console("http://dir", client, once=True) == 0
    out = capsys.readouterr().out
    assert "peer2" in out and "files" in out and "GET /files -> 200" in out
