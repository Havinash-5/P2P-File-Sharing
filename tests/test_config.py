"""The defaults must match the numbers promised in the project specification."""

from napster.config import MiB, Settings


def test_defaults_match_spec():
    s = Settings()
    assert s.chunk_size == 1 * MiB
    assert s.max_concurrent_requests == 4
    # A peer is declared dead only after several missed heartbeats.
    assert s.peer_ttl_s >= 3 * s.heartbeat_interval_s


def test_env_vars_override_defaults(monkeypatch):
    monkeypatch.setenv("CHUNK_SIZE", "4096")
    monkeypatch.setenv("READ_TIMEOUT_S", "0.5")
    s = Settings.from_env()
    assert s.chunk_size == 4096
    assert s.read_timeout_s == 0.5


def test_explicit_overrides_win_over_env(monkeypatch):
    monkeypatch.setenv("MAX_CONCURRENT_REQUESTS", "8")
    assert Settings.from_env(max_concurrent_requests=2).max_concurrent_requests == 2
