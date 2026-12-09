"""Step 4: parallel multi-source download with per-chunk verification."""

import dataclasses

from conftest import FAST, run
from napster.manifest import sha256_hex


def test_downloads_correct_file_from_all_sources(make_swarm):
    swarm = make_swarm(n_peers=3)

    async def main():
        await swarm.register()
        return await swarm.downloader().run(swarm.manifest.file_id)

    m = run(main())
    assert m.status == "complete" and m.hash_equal is True
    assert swarm.downloaded_bytes() == swarm.data
    assert set(m.per_source_bytes) == {"peer1", "peer2", "peer3"}      # load spread over sources
    assert m.bytes_received == m.bytes_accepted == len(swarm.data)      # nothing wasted
    assert m.retransmitted_bytes == 0
    assert m.chunks_done == swarm.manifest.num_chunks


def test_never_more_than_the_concurrency_limit(make_swarm):
    for limit in (1, 2, 4):
        swarm = make_swarm(n_peers=5, settings=dataclasses.replace(FAST, max_concurrent_requests=limit))

        async def main():
            await swarm.register()
            return await swarm.downloader(settings=swarm.settings).run(swarm.manifest.file_id)

        m = run(main())
        assert m.status == "complete"
        assert m.max_concurrent_requests == limit, f"limit {limit}"


def test_corrupt_peer_is_detected_and_banned(make_swarm):
    swarm = make_swarm(n_peers=3, corrupt=("peer2",))

    async def main():
        await swarm.register()
        return await swarm.downloader().run(swarm.manifest.file_id)

    m = run(main())
    assert m.status == "complete" and m.hash_equal is True
    assert swarm.downloaded_bytes() == swarm.data
    assert m.corrupt_detected == FAST.max_corrupt_per_source            # 2 strikes, then banned
    assert m.banned_sources == ["peer2"]
    assert m.retransmitted_bytes == m.corrupt_detected * swarm.manifest.chunk_size


def test_downloader_never_uses_itself_as_a_source(make_swarm):
    swarm = make_swarm(n_peers=3)

    async def main():
        await swarm.register()
        return await swarm.downloader(self_peer_id="peer1").run(swarm.manifest.file_id)

    m = run(main())
    assert m.status == "complete" and "peer1" not in m.per_source_bytes


def test_final_file_only_appears_when_verified(make_swarm):
    swarm = make_swarm(n_peers=2)
    downloads = swarm.tmp / "downloader" / "downloads" / swarm.manifest.file_id

    async def main():
        await swarm.register()
        d = swarm.downloader()
        m = await d.run(swarm.manifest.file_id)
        return m

    m = run(main())
    assert (downloads / "video.bin").exists() and not (downloads / "video.bin.part").exists()
    assert sha256_hex((downloads / "video.bin").read_bytes()) == swarm.manifest.file_id
    assert m.completion_s is not None and m.timeline[-1][1] == swarm.manifest.num_chunks
