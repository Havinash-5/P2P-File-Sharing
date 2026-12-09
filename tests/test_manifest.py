import hashlib
import os

import pytest

from napster.manifest import Manifest, build_manifest, num_chunks, read_chunk, sha256_file

CHUNK = 1000


def write(tmp_path, data: bytes):
    p = tmp_path / "f.bin"
    p.write_bytes(data)
    return p


@pytest.mark.parametrize(
    "size, expected_chunks",
    [(0, 0), (1, 1), (CHUNK - 1, 1), (CHUNK, 1), (CHUNK + 1, 2), (5 * CHUNK, 5), (5 * CHUNK + 7, 6)],
)
def test_chunk_count(tmp_path, size, expected_chunks):
    m = build_manifest(write(tmp_path, os.urandom(size)), CHUNK)
    assert m.num_chunks == expected_chunks == num_chunks(size, CHUNK)
    assert m.size == size


def test_hashes_match_hashlib(tmp_path):
    data = os.urandom(3 * CHUNK + 123)
    m = build_manifest(write(tmp_path, data), CHUNK)
    assert m.file_hash == hashlib.sha256(data).hexdigest() == m.file_id
    for i in range(m.num_chunks):
        off, length = m.chunk_range(i)
        assert m.chunk_hashes[i] == hashlib.sha256(data[off : off + length]).hexdigest()


def test_last_chunk_is_shorter(tmp_path):
    m = build_manifest(write(tmp_path, os.urandom(2 * CHUNK + 10)), CHUNK)
    assert m.chunk_range(0) == (0, CHUNK)
    assert m.chunk_range(2) == (2 * CHUNK, 10)
    with pytest.raises(IndexError):
        m.chunk_range(3)


def test_verify_detects_single_bit_flip(tmp_path):
    data = os.urandom(2 * CHUNK)
    m = build_manifest(write(tmp_path, data), CHUNK)
    good = data[CHUNK:]
    bad = bytearray(good)
    bad[500] ^= 0x01
    assert m.verify_chunk(1, good)
    assert not m.verify_chunk(1, bytes(bad))
    assert not m.verify_chunk(0, good)  # right bytes, wrong position


def test_json_round_trip(tmp_path):
    m = build_manifest(write(tmp_path, os.urandom(4 * CHUNK + 1)), CHUNK, name="song.mp3")
    again = Manifest.from_json(m.to_json())
    assert again == m
    assert again.name == "song.mp3"


def test_from_dict_rejects_inconsistent_manifest(tmp_path):
    d = build_manifest(write(tmp_path, os.urandom(2 * CHUNK)), CHUNK).to_dict()
    d["chunk_hashes"].append("00" * 32)
    with pytest.raises(ValueError):
        Manifest.from_dict(d)


def test_read_chunk_and_sha256_file(tmp_path):
    data = os.urandom(3 * CHUNK + 5)
    p = write(tmp_path, data)
    m = build_manifest(p, CHUNK)
    fd = os.open(p, os.O_RDONLY)
    try:
        assert read_chunk(fd, m, 3) == data[3 * CHUNK :]
        assert all(m.verify_chunk(i, read_chunk(fd, m, i)) for i in range(m.num_chunks))
    finally:
        os.close(fd)
    assert sha256_file(p) == m.file_hash


def test_same_content_same_id(tmp_path):
    data = os.urandom(CHUNK * 2)
    a = tmp_path / "a.bin"
    b = tmp_path / "renamed.bin"
    a.write_bytes(data)
    b.write_bytes(data)
    assert build_manifest(a, CHUNK).file_id == build_manifest(b, CHUNK).file_id
