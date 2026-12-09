"""Step 6: failover to other sources, request IDs reused on retry, duplicates ignored."""

from collections import defaultdict

from conftest import CHUNK, run


def test_dead_source_listed_by_directory_is_skipped(make_swarm):
    swarm = make_swarm(n_peers=3)
    swarm.transport.down.add("peer2")          # registered, but refuses connections

    async def main():
        await swarm.register()
        return await swarm.downloader().run(swarm.manifest.file_id)

    m = run(main())
    assert m.status == "complete" and swarm.downloaded_bytes() == swarm.data
    assert m.failed_requests >= 1
    assert "peer2" not in m.per_source_bytes


def test_source_crashing_mid_transfer(make_swarm):
    swarm = make_swarm(n_peers=3, n_chunks=40)
    swarm.transport.crash_after["peer1"] = 5   # serves 5 chunks, dies halfway through the 6th

    async def main():
        await swarm.register()
        return await swarm.downloader().run(swarm.manifest.file_id)

    m = run(main())
    assert m.status == "complete" and m.hash_equal is True
    assert swarm.downloaded_bytes() == swarm.data
    assert m.failed_requests >= 1
    # The half chunk that arrived before the crash was received but thrown away:
    assert m.retransmitted_bytes == CHUNK // 2
    assert m.bytes_accepted == len(swarm.data)


def test_retry_reuses_the_same_request_id(make_swarm):
    swarm = make_swarm(n_peers=3, n_chunks=30)
    swarm.transport.crash_after["peer2"] = 3

    async def main():
        await swarm.register()
        return await swarm.downloader().run(swarm.manifest.file_id)

    m = run(main())
    assert m.status == "complete"
    ids_per_chunk = defaultdict(set)
    hosts_per_chunk = defaultdict(set)
    for host, idx, request_id in swarm.transport.chunk_log:
        ids_per_chunk[idx].add(request_id)
        hosts_per_chunk[idx].add(host)
    assert all(len(ids) == 1 for ids in ids_per_chunk.values())          # one ID per chunk
    retried = [i for i, hosts in hosts_per_chunk.items() if len(hosts) > 1]
    assert retried, "expected at least one chunk retried on another source"
    assert len({next(iter(ids_per_chunk[i])) for i in range(swarm.manifest.num_chunks)}) \
        == swarm.manifest.num_chunks                                      # IDs differ between chunks


def test_duplicate_replies_are_ignored(make_swarm):
    swarm = make_swarm(n_peers=3, n_chunks=20)

    async def main():
        await swarm.register()
        d = swarm.downloader(duplicate_requests=True)
        m = await d.run(swarm.manifest.file_id)
        stats = [(await swarm.client.get(f"http://{p}/stats")).json() for p in swarm.peers]
        return m, stats, d

    m, stats, d = run(main())
    n = swarm.manifest.num_chunks
    assert m.status == "complete" and swarm.downloaded_bytes() == swarm.data
    assert m.duplicate_requests_sent == n
    assert m.duplicates_ignored == n                  # every second reply was discarded
    assert m.duplicate_changed_chunks == 0            # completed chunks never changed
    assert sum(s["duplicate_request_ids"] for s in stats) == n   # peers saw the repeated IDs
    assert m.retransmitted_bytes == len(swarm.data)   # the duplicates were pure overhead


def test_late_reply_for_finished_chunk_cannot_overwrite_it(make_swarm):
    swarm = make_swarm(n_peers=1, n_chunks=4)

    async def main():
        await swarm.register()
        d = swarm.downloader()
        await d.run(swarm.manifest.file_id)
        # Re-open the finished file as if the download were still running, then deliver
        # different bytes for chunk 1: _accept must refuse because chunk 1 is done.
        import os
        d._fd = os.open(d.final_path, os.O_RDWR)
        before = swarm.downloaded_bytes()
        accepted = await d._accept(1, b"\xff" * CHUNK)
        os.close(d._fd)
        return accepted, before

    accepted, before = run(main())
    assert accepted is False
    assert swarm.downloaded_bytes() == before == swarm.data


def test_gives_up_when_every_source_is_gone(make_swarm):
    swarm = make_swarm(n_peers=2)
    swarm.transport.down.update({"peer1", "peer2"})

    async def main():
        await swarm.register()
        return await swarm.downloader().run(swarm.manifest.file_id)

    m = run(main())
    assert m.status == "failed" and "no usable source" in m.error
