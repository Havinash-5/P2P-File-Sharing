"""Create a deterministic pseudo-random test file (default: 512 MiB).

The same seed always produces the same bytes, so the file's SHA-256 (and
therefore its file_id) is identical on every machine and every run.

    python scripts/make_testfile.py                       # data/shared/testfile.bin, 512 MiB
    python scripts/make_testfile.py --size-mib 8 --out /tmp/small.bin
"""

from __future__ import annotations

import argparse
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from napster.config import MiB  # noqa: E402
from napster.manifest import sha256_file  # noqa: E402


def make_testfile(path: Path, size: int, seed: int = 42) -> str:
    """Write `size` random bytes to `path` and return the file's SHA-256."""
    path.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "wb") as f:
        remaining = size
        while remaining:
            n = min(MiB, remaining)
            f.write(rng.randbytes(n))
            remaining -= n
    tmp.replace(path)  # atomic: a half-written file never has the final name
    return sha256_file(path)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--size-mib", type=int, default=512)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", type=Path, default=Path("data/shared/testfile.bin"))
    args = p.parse_args()

    size = args.size_mib * MiB
    if args.out.exists() and args.out.stat().st_size == size:
        print(f"{args.out} already exists ({args.size_mib} MiB); delete it to regenerate")
        print(f"sha256 = {sha256_file(args.out)}")
        return
    digest = make_testfile(args.out, size, args.seed)
    print(f"wrote {args.out} ({args.size_mib} MiB, seed {args.seed})")
    print(f"sha256 = {digest}")


if __name__ == "__main__":
    main()
