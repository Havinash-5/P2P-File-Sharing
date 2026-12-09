"""A narrated demonstration of recovery, for presenting the project.

    python scripts/demo.py                 # local processes
    python scripts/demo.py --mode docker   # Docker Compose (needs Docker)

1. starts the directory and six peers (16 MiB/s upload per source)
2. shows the directory's view: files and live peers
3. peer6 downloads testfile.bin from five sources, at most 4 requests at once
4. at 50%: the most active source is stopped -> its chunks move to the others
5. at 75%: the downloader itself is killed and restarted -> it resumes from its checkpoint
6. checks the result: SHA-256 equal, no saved chunk downloaded twice
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from cluster import DOWNLOADER, ROOT, make_cluster  # noqa: E402
from make_testfile import make_testfile  # noqa: E402
from napster.config import MiB  # noqa: E402
from napster.manifest import sha256_file  # noqa: E402

FILE = ROOT / "data" / "shared" / "testfile.bin"


def say(text: str) -> None:
    print(f"\n\033[1;34m==> {text}\033[0m")


def bar(s: dict) -> str:
    n, done = s.get("num_chunks") or 1, s.get("chunks_done", 0)
    return f"[{'#' * int(40 * done / n):<40}] {done:3d}/{n} chunks"


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["local", "docker"], default="local")
    p.add_argument("--rate", type=float, default=16.0)
    p.add_argument("--non-interactive", action="store_true", help="exit after verification without a prompt")
    args = p.parse_args()

    if not FILE.exists() or FILE.stat().st_size != 512 * MiB:
        say("creating the 512 MiB test file")
        make_testfile(FILE, 512 * MiB)

    c = make_cluster(args.mode, {"RATE_LIMIT_MIBPS": str(args.rate)})
    say(f"starting the directory and six peers ({args.mode} mode)")
    c.up()
    try:
        c.wait_ready(timeout=180)
        d = c.url("directory")
        say("the directory's view")
        for f in httpx.get(f"{d}/files").json():
            print(f"  file {f['name']}  {f['size'] / MiB:.0f} MiB  id {f['file_id'][:16]}...  live sources: {f['live_peers']}")
        for peer in httpx.get(f"{d}/peers").json():
            print(f"  {peer['peer_id']}  alive={peer['alive']}  files={peer['files']}  {peer['address']}")

        say("peer6 starts downloading testfile.bin (at most 4 requests at once)")
        dl = c.url(DOWNLOADER)
        file_id = httpx.post(f"{dl}/downloads", json={"name": "testfile.bin"}).json()["file_id"]
        stopped, restarted, shown = None, False, 0
        while True:
            try:
                s = httpx.get(f"{dl}/downloads/{file_id}", timeout=2).json()
            except httpx.HTTPError:
                print("\r  (downloader is down... waiting for it to restart)" + " " * 30, end="", flush=True)
                time.sleep(0.2)
                continue
            for t, text in s.get("events", [])[shown:]:
                print(f"\r  event at {t:6.2f} s: {text}" + " " * 20)
            shown = len(s.get("events", []))
            print(f"\r  {bar(s)}", end="", flush=True)
            n, done = s.get("num_chunks") or 0, s.get("chunks_done", 0)
            if n and stopped is None and done >= n / 2:
                busy = [p for p, k in s["in_flight"].items() if k > 0] or ["peer1"]
                stopped = max(busy, key=lambda p: s["in_flight_bytes"].get(p, 0))
                say(f"50% done: stopping {stopped}, a source that is sending right now")
                c.stop(stopped)
            if n and not restarted and done >= 3 * n / 4:
                restarted = True
                say("75% done: killing the downloader (SIGKILL), then starting it again")
                c.kill(DOWNLOADER)
                c.start(DOWNLOADER)
                shown = 0              # the restarted process has a fresh event list
            if s["status"] in ("complete", "failed"):
                break
            time.sleep(0.1)
        print()

        say("result")
        for k in ("status", "hash_equal", "chunks_resumed", "refetched_saved_chunks", "retransmitted_bytes",
                  "failed_requests", "max_concurrent_requests"):
            print(f"  {k:<24} {s.get(k)}")
        digest = c.file_sha256(DOWNLOADER, "testfile.bin", file_id)  # independent hash
        if digest:
            same = digest == sha256_file(FILE)
            print(f"  {'independent SHA-256 check':<24} {'identical to the original' if same else 'DIFFERENT'}")
        else:
            same = False
        time.sleep(0.5)                # let peer6 announce its new file
        holders = [p["peer_id"] for p in httpx.get(f"{d}/files/{file_id}/peers").json()]
        print(f"  {'live holders of the file':<24} {', '.join(holders)}")
        print(f"  ({stopped} is gone; peer6 now shares what it downloaded, as in Napster)")
        if (s["status"] != "complete" or not s.get("hash_equal") or not same
                or not stopped or not restarted or not s.get("chunks_resumed")
                or s.get("refetched_saved_chunks") != 0 or DOWNLOADER not in holders):
            raise RuntimeError("recovery demonstration failed its verification checks")
        if not args.non_interactive:
            try:
                input("\npress Enter to shut everything down ")
            except EOFError:
                pass
    finally:
        c.down()


if __name__ == "__main__":
    main()
