"""Step 5: durable progress record and resume after a crash."""

import asyncio
import os

from conftest import CHUNK, run
from napster.peer.checkpoint import Checkpoint


def test_begin_is_idempotent_and_request_ids_are_stable(make_swarm, tmp_path):
    swarm = make_swarm()
    cp = Checkpoint(tmp_path / "cp.db")
    assert cp.begin(swarm.manifest, tmp_path / "f.part", tmp_path / "f") is True
    ids = cp.request_ids(swarm.manifest.file_id)
    assert len(ids) == swarm.manifest.num_chunks and len(set(ids.values())) == len(ids)
    assert cp.begin(swarm.manifest, tmp_path / "f.part", tmp_path / "f") is False
    assert cp.request_ids(swarm.manifest.file_id) == ids


def test_mark_done_twice_changes_nothing(make_swarm, tmp_path):
    swarm = make_swarm()
    fid = swarm.manifest.file_id
    cp = Checkpoint(tmp_path / "cp.db")
    cp.begin(swarm.manifest, tmp_path / "f.part", tmp_path / "f")
    assert cp.mark_done(fid, 3) is True
    first = cp.chunk(fid, 3)
    assert cp.mark_done(fid, 3) is False                  # duplicate: no effect
    assert cp.chunk(fid, 3) == first                      # not even the timestamp moved


def test_progress_survives_reopening(make_swarm, tmp_path):
    swarm = make_swarm()
    fid = swarm.manifest.file_id
    cp = Checkpoint(tmp_path / "cp.db")
    cp.begin(swarm.manifest, tmp_path / "f.part", tmp_path / "f")
    cp.mark_done(fid, 0)
    cp.mark_done(fid, 5)
    cp.close()                                            # "process exits"
    again = Checkpoint(tmp_path / "cp.db")
    assert again.done_chunks(fid) == {0, 5}
    assert again.active() == [fid]
    again.mark_pending(fid, {5})
    assert again.done_chunks(fid) == {0}


async def crash_midway(swarm, at_chunks: int):
    """Start a download and kill it (task cancel = process crash) after `at_chunks` chunks."""
    d = swarm.downloader()
    task = asyncio.create_task(d.run(swarm.manifest.file_id))
    while d.metrics.chunks_done < at_chunks:
        await asyncio.sleep(0.001)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    saved = len(d.checkpoint.done_chunks(swarm.manifest.file_id))
    d.checkpoint.close()
    return saved


def test_resume_reuses_every_saved_chunk(make_swarm):
    swarm = make_swarm(n_peers=3, n_chunks=40, rate_mibps=20)

    async def main():
        await swarm.register()
        saved = await crash_midway(swarm, at_chunks=20)
        m = await swarm.downloader().run(swarm.manifest.file_id)   # the "restarted" process
        return saved, m

    saved, m = run(main())
    assert m.status == "complete" and m.hash_equal is True
    assert swarm.downloaded_bytes() == swarm.data
    assert m.chunks_resumed == saved >= 20
    assert m.refetched_saved_chunks == 0                          # the spec's target
    assert m.bytes_accepted == len(swarm.data)                   # lifetime total
    assert m.session_bytes_accepted == len(swarm.data) - saved * CHUNK  # only the missing part moved


def test_damaged_saved_chunk_is_detected_and_fetched_again(make_swarm):
    swarm = make_swarm(n_peers=2, n_chunks=30, rate_mibps=20)

    async def main():
        await swarm.register()
        await crash_midway(swarm, at_chunks=10)
        cp = swarm.checkpoint()
        victim = min(cp.done_chunks(swarm.manifest.file_id))
        part = cp.get(swarm.manifest.file_id)["part_path"]
        cp.close()
        with open(part, "r+b") as f:                              # disk damage while "down"
            f.seek(victim * CHUNK + 100)
            f.write(b"\x00garbage\x00")
        return await swarm.downloader().run(swarm.manifest.file_id)

    m = run(main())
    assert m.chunks_invalid_on_resume == 1
    assert m.status == "complete" and swarm.downloaded_bytes() == swarm.data


class PowerCut(Exception):
    pass


def test_crash_between_write_and_record_is_safe(make_swarm, monkeypatch):
    """Data is written before the checkpoint says 'done'. If we crash in between, the chunk
    is simply still 'pending' and gets fetched again: never marked done without its data."""
    swarm = make_swarm(n_peers=2, n_chunks=12)

    async def main():
        await swarm.register()
        d = swarm.downloader()
        real = d.checkpoint.mark_done

        def crash_on_chunk_5(file_id, idx):
            if idx == 5:
                raise PowerCut("power cut")                      # dies after the write
            return real(file_id, idx)

        monkeypatch.setattr(d.checkpoint, "mark_done", crash_on_chunk_5)
        first = await d.run(swarm.manifest.file_id)
        assert first.status == "failed" and "power cut" in first.error
        d.checkpoint.close()
        cp = swarm.checkpoint()
        assert 5 not in cp.done_chunks(swarm.manifest.file_id)
        return await swarm.downloader(checkpoint=cp).run(swarm.manifest.file_id)

    m = run(main())
    assert m.status == "complete" and swarm.downloaded_bytes() == swarm.data


def test_part_file_is_presized(make_swarm):
    swarm = make_swarm(n_peers=1, n_chunks=8, rate_mibps=5)

    async def main():
        await swarm.register()
        await crash_midway(swarm, at_chunks=2)

    run(main())
    part = swarm.tmp / "downloader" / "downloads" / swarm.manifest.file_id / "video.bin.part"
    assert os.path.getsize(part) == len(swarm.data)
