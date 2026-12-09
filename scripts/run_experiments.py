"""Run the experiments from the project specification and record the results.

    python scripts/run_experiments.py --mode local --rate 16 --runs 3
    python scripts/run_experiments.py --mode docker --rate 16 --runs 3

Scenarios (each repeated --runs times, same settings):
  baseline            no failure
  source_stop         an active source (the one with the most data in flight) is stopped
                      with SIGTERM when 50% of the file is downloaded and verified
  source_kill         same, but the source crashes (SIGKILL)               [extra]
  source_stop_no_spare only 4 sources from the start (peer5 stopped), then one is
                      stopped at 50%: no spare source is left            [extra]
  downloader_restart  the downloader is killed at 50% and started again
  corrupt_peer        peer2 flips a byte in every chunk it sends
  duplicate           every chunk request is sent twice (same request ID)

Outputs (in --out, default results/):
  runs.csv                     one row per run
  timelines/<scenario>_<n>.csv (seconds, chunks_done) sampled by this script every 20 ms on
                               one clock for the whole run (also across a downloader restart)
  events/<scenario>_<n>.json   the downloader's event log
  meta.json                    settings, machine and versions
"""

from __future__ import annotations

import argparse
import csv
import json
import platform
import sys
import time
from datetime import datetime
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from cluster import DOWNLOADER, ROOT, SOURCES, Cluster, make_cluster  # noqa: E402
from make_testfile import make_testfile  # noqa: E402
from napster.config import MiB  # noqa: E402
from napster.manifest import sha256_file  # noqa: E402

SCENARIOS = ["baseline", "source_stop", "source_kill", "source_stop_no_spare", "downloader_restart",
             "corrupt_peer", "duplicate"]
SPARE = "peer5"          # stopped before the start in source_stop_no_spare
CORRUPT_PEER = "peer2"
FILE_NAME = "testfile.bin"

COLUMNS = ["scenario", "run", "mode", "rate_mibps", "file_mib", "wall_s", "completion_s",
           "trigger_s", "trigger_chunks", "victim", "bytes_received", "bytes_accepted",
           "retransmitted_bytes", "failed_requests", "corrupt_detected", "banned_sources",
           "chunks_resumed", "refetched_saved_chunks", "duplicates_ignored", "duplicate_changed_chunks",
           "peer_duplicate_ids", "max_concurrent_requests", "hash_equal", "independent_hash_ok", "status"]


class Runner:
    def __init__(self, cluster: Cluster, mode: str, rate: float, file_mib: int, out: Path):
        self.c = cluster
        self.mode = mode
        self.rate = rate
        self.file_mib = file_mib
        self.out = out
        self.dl = cluster.url(DOWNLOADER)
        self.file_id = None
        self.file_hash = None

    # -- helpers ---------------------------------------------------------------
    def get(self, url, **kw):
        return httpx.get(url, timeout=5, **kw)

    def status(self, timeline=False):
        return self.get(f"{self.dl}/downloads/{self.file_id}", params={"timeline": timeline}).json()

    def peer_duplicate_ids(self) -> int:
        total = 0
        for p in SOURCES:
            try:
                total += self.get(f"{self.c.url(p)}/stats").json()["duplicate_request_ids"]
            except httpx.HTTPError:
                pass
        return total

    def reset(self) -> None:
        """Every source up, faults off, and no trace of the previous download on peer6."""
        for p in SOURCES:
            self.c.start(p)
        self.c.wait_ready(n_sources=len(SOURCES), timeout=120)
        for p in SOURCES:
            httpx.put(f"{self.c.url(p)}/admin/faults",
                      json={"corrupt": False, "rate_limit_mibps": self.rate}, timeout=5).raise_for_status()
        files = self.get(f"{self.c.url('directory')}/files", params={"name": FILE_NAME}).json()
        self.file_id = files[0]["file_id"]
        httpx.delete(f"{self.dl}/downloads/{self.file_id}", timeout=30).raise_for_status()
        time.sleep(0.5)          # let peer6's re-announcement (file removed) reach the directory

    def wait_until(self, predicate, timeout=600.0, on_tick=None):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                last = self.status()
            except (httpx.HTTPError, ValueError):
                last = None                       # downloader restarting
            if last is not None:
                if on_tick:
                    on_tick(last)
                if predicate(last):
                    return last
            time.sleep(0.02)
        raise TimeoutError(f"timed out; last status {last}")

    # -- one run -----------------------------------------------------------------
    def run_once(self, scenario: str, run: int) -> dict:
        self.reset()
        if scenario == "source_stop_no_spare":
            self.c.stop(SPARE)
            deadline = time.monotonic() + 30
            while self.get(f"{self.c.url('directory')}/files",
                           params={"name": FILE_NAME}).json()[0]["live_peers"] != len(SOURCES) - 1:
                if time.monotonic() > deadline:
                    raise TimeoutError(f"directory still lists {SPARE}")
                time.sleep(0.2)
        if scenario == "corrupt_peer":
            httpx.put(f"{self.c.url(CORRUPT_PEER)}/admin/faults", json={"corrupt": True}).raise_for_status()
        dup_before = self.peer_duplicate_ids()

        row = {"scenario": scenario, "run": run, "mode": self.mode, "rate_mibps": self.rate,
               "file_mib": self.file_mib, "trigger_s": "", "trigger_chunks": "", "victim": ""}
        t0 = time.monotonic()
        httpx.post(f"{self.dl}/downloads", json={"file_id": self.file_id,
                                                 "duplicate_requests": scenario == "duplicate"},
                   timeout=10).raise_for_status()

        trigger = {"done": False}
        samples: list[list[float]] = []

        def maybe_inject(s):
            if trigger["done"] or scenario not in ("source_stop", "source_kill", "source_stop_no_spare",
                                                   "downloader_restart"):
                return
            n = s.get("num_chunks") or 0
            if n and s.get("chunks_done", 0) >= n / 2:          # 50% downloaded AND verified
                trigger["done"] = True
                row["trigger_s"] = round(time.monotonic() - t0, 3)
                row["trigger_chunks"] = s["chunks_done"]
                if scenario == "downloader_restart":
                    row["victim"] = DOWNLOADER
                    self.c.kill(DOWNLOADER)
                    self.c.start(DOWNLOADER)
                else:
                    # "an active source": the one with the most data in flight right now
                    busy = [p for p, k in s.get("in_flight", {}).items() if k > 0]
                    progress = s.get("in_flight_bytes", {})
                    victim = max(busy, key=lambda p: (progress.get(p, 0), p)) if busy else "peer1"
                    row["victim"] = victim
                    (self.c.kill if scenario == "source_kill" else self.c.stop)(victim)

        def tick(s):
            if s.get("status") != "starting":    # a just-restarted downloader has not loaded its checkpoint yet
                samples.append([round(time.monotonic() - t0, 3), s.get("chunks_done", 0)])
            maybe_inject(s)

        final = self.wait_until(lambda s: s.get("status") in ("complete", "failed"), on_tick=tick)
        row["wall_s"] = round(time.monotonic() - t0, 3)
        full = self.status(timeline=True)

        independent = ""                         # hashed outside the downloader's own code
        if final["status"] == "complete":
            digest = self.c.file_sha256(DOWNLOADER, FILE_NAME, self.file_id)
            if digest:
                independent = digest == self.file_hash
        row.update({
            # Use the experiment's continuous monotonic clock across process restarts.
            "completion_s": row["wall_s"] if final["status"] == "complete" else None,
            "bytes_received": final["bytes_received"],
            "bytes_accepted": final["bytes_accepted"],
            "retransmitted_bytes": final["retransmitted_bytes"],
            "failed_requests": final["failed_requests"],
            "corrupt_detected": final["corrupt_detected"],
            "banned_sources": " ".join(final["banned_sources"]),
            "chunks_resumed": final["chunks_resumed"],
            "refetched_saved_chunks": final["refetched_saved_chunks"],
            "duplicates_ignored": final["duplicates_ignored"],
            "duplicate_changed_chunks": final["duplicate_changed_chunks"],
            "peer_duplicate_ids": self.peer_duplicate_ids() - dup_before,
            "max_concurrent_requests": final["max_concurrent_requests"],
            "hash_equal": final["hash_equal"],
            "independent_hash_ok": independent,
            "status": final["status"],
        })

        name = f"{scenario}_{run}"
        with open(self.out / "timelines" / f"{name}.csv", "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["seconds", "chunks_done"])
            w.writerows(samples)
        (self.out / "events" / f"{name}.json").write_text(json.dumps(
            {"trigger_s": row["trigger_s"], "victim": row["victim"], "events": full.get("events", [])}, indent=1))
        return row


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["local", "docker"], default="local")
    p.add_argument("--rate", type=float, default=16.0, help="upload limit per source peer, MiB/s")
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--file-mib", type=int, default=512)
    p.add_argument("--scenarios", default=",".join(SCENARIOS))
    p.add_argument("--out", type=Path, default=ROOT / "results")
    p.add_argument("--append", action="store_true",
                   help="keep rows of other scenarios already in runs.csv (re-run only --scenarios)")
    args = p.parse_args()

    scenarios = [s for s in args.scenarios.split(",") if s]
    unknown = set(scenarios) - set(SCENARIOS)
    if unknown:
        p.error(f"unknown scenarios: {unknown}")
    for sub in ("timelines", "events"):
        (args.out / sub).mkdir(parents=True, exist_ok=True)

    testfile = ROOT / "data" / "shared" / FILE_NAME
    if not testfile.exists() or testfile.stat().st_size != args.file_mib * MiB:
        print(f"creating {testfile} ({args.file_mib} MiB)")
        make_testfile(testfile, args.file_mib * MiB)

    cluster = make_cluster(args.mode, {"RATE_LIMIT_MIBPS": str(args.rate)})
    runner = Runner(cluster, args.mode, args.rate, args.file_mib, args.out)
    runner.file_hash = sha256_file(testfile)
    meta = {"started": datetime.now().isoformat(timespec="seconds"), "mode": args.mode,
            "rate_mibps_per_source": args.rate, "runs": args.runs, "file_mib": args.file_mib,
            "file_sha256": runner.file_hash, "scenarios": scenarios,
            "python": platform.python_version(), "machine": platform.platform(),
            "cpu_count": __import__("os").cpu_count()}
    meta["byte_accounting"] = "SQLite-durable payload counts across downloader restarts"

    kept = []
    if args.append and (args.out / "runs.csv").exists():
        with open(args.out / "runs.csv") as f:
            kept = [r for r in csv.DictReader(f) if r["scenario"] not in scenarios]
    rows = []
    print(f"starting {args.mode} cluster ...")
    cluster.up()
    try:
        cluster.wait_ready(timeout=180)
        for scenario in scenarios:
            for run in range(1, args.runs + 1):
                row = runner.run_once(scenario, run)
                rows.append(row)
                print(f"{scenario:<19} run {run}: {row['status']:<8} {row['wall_s']:7.2f} s  "
                      f"retransmitted {row['retransmitted_bytes'] / MiB:6.2f} MiB  "
                      f"hash_equal={row['hash_equal']}  victim={row['victim'] or '-'}  "
                      f"resumed={row['chunks_resumed']} refetched={row['refetched_saved_chunks']}  "
                      f"corrupt={row['corrupt_detected']} dup_ignored={row['duplicates_ignored']}")
                ordered = sorted(kept + rows, key=lambda r: (SCENARIOS.index(r["scenario"]), int(r["run"])))
                with open(args.out / "runs.csv", "w", newline="") as f:     # rewrite after each run
                    w = csv.DictWriter(f, fieldnames=COLUMNS)
                    w.writeheader()
                    w.writerows(ordered)
                if (row["status"] != "complete" or row["hash_equal"] is not True
                        or row["independent_hash_ok"] is not True
                        or row["max_concurrent_requests"] > 4
                        or row["refetched_saved_chunks"] != 0
                        or row["duplicate_changed_chunks"] != 0):
                    raise RuntimeError(f"experiment verification failed: {scenario} run {run}")
    finally:
        cluster.down()
        meta["finished"] = datetime.now().isoformat(timespec="seconds")
        (args.out / "meta.json").write_text(json.dumps(meta, indent=2))

    print("\nmean wall time per scenario:")
    for scenario in scenarios:
        times = [r["wall_s"] for r in rows if r["scenario"] == scenario]
        if times:
            print(f"  {scenario:<19} {sum(times) / len(times):7.2f} s  over {len(times)} runs")


if __name__ == "__main__":
    main()
