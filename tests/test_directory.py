import os

import pytest
from fastapi.testclient import TestClient

from napster.config import Settings
from napster.directory.app import create_app
from napster.manifest import build_manifest

SETTINGS = Settings(heartbeat_interval_s=2.0, peer_ttl_s=6.0)


class FakeClock:
    def __init__(self, now: float = 1000.0):
        self.now = now

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def manifest(tmp_path):
    p = tmp_path / "song.mp3"
    p.write_bytes(os.urandom(5000))
    return build_manifest(p, 1024)


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def client(tmp_path, clock):
    return TestClient(create_app(str(tmp_path / "dir.db"), SETTINGS, clock))


def register(client, peer_id, manifests=()):
    r = client.post("/peers/register", json={
        "peer_id": peer_id, "address": f"http://{peer_id}:8000", "files": [m.to_dict() for m in manifests]})
    assert r.status_code == 200
    return r


def test_register_then_lookup(client, manifest):
    register(client, "peer1", [manifest])
    register(client, "peer2", [manifest])
    files = client.get("/files").json()
    assert files == [{"file_id": manifest.file_id, "name": "song.mp3", "size": 5000,
                      "chunk_size": 1024, "live_peers": 2}]
    assert client.get(f"/files/{manifest.file_id}/manifest").json() == manifest.to_dict()
    peers = client.get(f"/files/{manifest.file_id}/peers").json()
    assert [p["peer_id"] for p in peers] == ["peer1", "peer2"]
    assert peers[0]["address"] == "http://peer1:8000"


def test_silent_peer_expires_and_heartbeat_revives_it(client, clock, manifest):
    register(client, "peer1", [manifest])
    register(client, "peer2", [manifest])
    url = f"/files/{manifest.file_id}/peers"

    clock.now += 5.0                          # within TTL: still alive
    client.post("/peers/peer2/heartbeat")     # only peer2 keeps heartbeating
    assert len(client.get(url).json()) == 2

    clock.now += 2.0                          # peer1 silent for 7 s > 6 s TTL
    assert [p["peer_id"] for p in client.get(url).json()] == ["peer2"]
    assert client.get("/files").json()[0]["live_peers"] == 1

    client.post("/peers/peer1/heartbeat")     # peer1 comes back
    assert len(client.get(url).json()) == 2


def test_heartbeat_from_unknown_peer_asks_to_register(client):
    assert client.post("/peers/ghost/heartbeat").status_code == 404


def test_leave_removes_peer_immediately(client, manifest):
    register(client, "peer1", [manifest])
    client.post("/peers/peer1/leave")
    assert client.get(f"/files/{manifest.file_id}/peers").json() == []
    assert client.get("/peers").json()[0]["alive"] is False


def test_reregister_replaces_file_list(client, manifest):
    register(client, "peer1", [manifest])
    register(client, "peer1", [])
    assert client.get(f"/files/{manifest.file_id}/peers").json() == []


def test_unknown_file_is_404(client):
    assert client.get("/files/abc/manifest").status_code == 404
    assert client.get("/files/abc/peers").status_code == 404


def test_bad_manifest_rejected(client, manifest):
    bad = manifest.to_dict()
    bad["chunk_hashes"] = bad["chunk_hashes"][:-1]
    r = client.post("/peers/register", json={"peer_id": "p", "address": "http://p", "files": [bad]})
    assert r.status_code == 422


def test_filter_by_name(client, manifest):
    register(client, "peer1", [manifest])
    assert len(client.get("/files", params={"name": "song.mp3"}).json()) == 1
    assert client.get("/files", params={"name": "other"}).json() == []


def test_state_survives_directory_restart(tmp_path, clock, manifest):
    db = str(tmp_path / "dir.db")
    register(TestClient(create_app(db, SETTINGS, clock)), "peer1", [manifest])
    # A brand-new app process on the same database file: the "restarted" directory.
    restarted = TestClient(create_app(db, SETTINGS, clock))
    assert restarted.get(f"/files/{manifest.file_id}/manifest").json() == manifest.to_dict()
    assert len(restarted.get(f"/files/{manifest.file_id}/peers").json()) == 1
