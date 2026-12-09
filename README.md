# Napster with Reliable File Transfers

Distributed Systems, Project 10 — Sathvik Reddy, Havinash Reddy.

A Napster-style file-sharing system. A **directory** tracks which files exist and which peers are
alive. **Peers** send each other 1 MiB chunks directly. Downloads keep going when a source peer
disconnects, when the downloader itself crashes, when a peer sends corrupted data, and when messages
are duplicated.

## How it works

| Piece | What it does |
|---|---|
| Manifest | the SHA-256 of every 1 MiB chunk and of the whole file; the file's ID is its hash |
| Directory | FastAPI + SQLite; peers register their files and heartbeat every 2 s; silent for 6 s = not listed |
| Peer | serves chunks over HTTP; registers and heartbeats; can download files from other peers |
| Downloader | 4 workers, so at most 4 requests at once; least-busy source first; checks every chunk's SHA-256 |
| Checkpoint | each chunk is written, `fdatasync`ed, and only then recorded as done in SQLite; restart resumes |
| Retries | the same request ID on every retry, sent to another source, after exponential backoff with jitter |
| Idempotence | a reply for a chunk that is already done is ignored, so duplicates never change finished data |
| Restart accounting | payload pieces are counted durably in SQLite, including partial attempts before a crash |

Downloaded files are stored as `DATA_DIR/downloads/<file_id>/<filename>`, so different files with
the same name cannot overwrite each other. At startup, completed files are verified and shared
again. Recovery also recognizes a verified final file if a crash interrupted the last checkpoint
update after its rename.

`bytes_received`, `bytes_accepted` and `retransmitted_bytes` cover the entire download across
restarts. The `session_bytes_*` counters describe only the current process. Experiment CSV
completion times use a continuous clock that includes restart downtime and final verification.

## Interactive peer terminals and live directory console

Start the existing cluster (Docker or local processes), then open as many terminals as needed.
Each host terminal can control a different peer. Activate `.venv` in each terminal first:

```bash
source .venv/bin/activate
python scripts/make_testfile.py
RATE_LIMIT_MIBPS=4 docker compose up -d --build
```

Directory terminal, showing incoming peer commands and their response status:

```bash
python -m napster.cli directory
# Optional quieter view: add --hide-heartbeats
# Snapshot only: python -m napster.cli directory --once
```

Peer1 terminal:

```bash
python -m napster.cli --peer peer1 shell
```

At its prompt, enter commands (quote paths and filenames containing spaces):

```text
whoami
upload "/home/you/Documents/My Notes.pdf"
shared
files
peers
```

`upload` reads the local laptop file and streams its bytes to the selected peer over HTTP.
That peer computes the manifest, saves its own durable copy, immediately announces it to the
directory, and serves it directly to other peers. The laptop path does not need to exist inside
Docker. Changes to the original laptop file do not change the uploaded copy. If the directory is
temporarily unavailable, the copy is saved/served and its announcement is retried.

Peer2 terminal:

```bash
python -m napster.cli --peer peer2 shell
```

```text
files
download "My Notes.pdf"
shared
```

`files` refreshes the directory listing through the selected peer. You can also use `download 1`
to select row 1 from the last `files` result, or use a full file ID to distinguish identical names.
Downloads show a live progress bar, active chunk-to-peer assignments, and recent expected/received
SHA-256 comparisons. `download "My Notes.pdf" --verbose` shows full chunk hashes; the final
whole-file comparison always uses full hashes. In a normal terminal the display updates in place;
redirected output is printed as plain text.

Other shell commands: `downloads`, `status FILE_ID`, `trace FILE_ID --verbose`, `use peer3`,
`help`, and `exit`. Closing the CLI or interrupting its progress display leaves the peer server
running. A separate CLI can be opened for any of peer1 through peer6; every peer supports upload
and download. The original one-shot commands remain available, for example:

```bash
python -m napster.cli --peer peer3 upload "/home/you/photo.jpg"
python -m napster.cli --peer peer4 download photo.jpg --verbose
python -m napster.cli --peer peer4 status FILE_ID
```

Inside a peer container, `docker compose exec peer3 python -m napster.cli shell` automatically
targets peer3. Paths supplied there refer to files **inside that container**; use the host CLI above
for laptop paths. A directory console can also run inside its container with
`docker compose exec directory python -m napster.cli directory`.

Directory requests are logged with peer identity, command, endpoint, status, and elapsed time.
The directory console shows discovery, registrations/uploads, heartbeats, manifest/source
lookups, and departures. File payloads travel peer to peer; local-only commands such as `shared`
do not contact the directory. HTTP responses and the consoles use bounded, cursor-based diagnostic
histories (4,096 recent events). A restart resets diagnostic history; download checkpoints remain
durable. Chunk tracing is enabled by the interactive/one-shot download CLI or trace endpoint and
is separate from the original experiment metrics. Reconnecting after a downloader restart starts
a new diagnostic session; it does not reconstruct the sources of chunks saved by the old process.

Every Docker peer now has its own persistent data volume. `docker compose stop` preserves uploaded
files and download checkpoints; `docker compose down -v` deletes them. The existing automated demo
and experiment launcher intentionally reset their cluster volumes, so run them only when a fresh
demonstration is intended.

## Setup

Requirements: Linux, Python 3.12, and for the container deployment Docker Engine with Compose v2
(4 CPU cores, 8 GB RAM and about 2 GB of free disk are plenty).

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
python scripts/make_testfile.py      # data/shared/testfile.bin: 512 MiB, fixed seed, SHA-256 fe4a880d...
pytest -q                            # full suite, including interactive/upload checks
```

Docker on Ubuntu (once; then log out and back in so the group change applies):

```bash
sudo apt install -y docker.io docker-compose-v2 docker-buildx
sudo usermod -aG docker $USER
```

## Run with Docker (as in the specification)

```bash
RATE_LIMIT_MIBPS=16 docker compose up -d --build   # directory :8000, peerN :800N
docker compose ps                                  # 7 containers, directory "healthy"
python -m napster.cli peers                        # peer1..peer6 alive
python -m napster.cli download testfile.bin        # peer6 downloads, with a live progress bar
docker compose stop peer3                          # a source leaves
docker compose kill -s SIGKILL peer6               # the downloader crashes...
docker compose start peer6                         # ...and resumes from its checkpoint
docker compose down -v                             # remove containers, network and volumes
```

`python scripts/cluster.py --mode docker --rate 16` starts the same deployment with an interactive
console (`kill peer3`, `stop peer3`, `start peer3`, `quit`).

## Run without Docker

The same seven programs run as local processes on 127.0.0.1, on the same ports:

```bash
python scripts/cluster.py --mode local --rate 16   # terminal 1: directory + 6 peers, console
python -m napster.cli download testfile.bin        # terminal 2
```

## Demonstration of recovery

```bash
python scripts/demo.py --mode docker     # or without --mode: local processes
python scripts/demo.py --mode docker --non-interactive  # verify and exit automatically
```

The demo downloads the 512 MiB file from five sources. At 50% it stops the most active source, and at
75% it kills and restarts the downloader. At the end it shows that the SHA-256 matches (also checked
independently, outside the downloader), that no saved chunk was downloaded twice, and that the new
copy is shared.

## Tests

```bash
pytest -q                 # all tests, including the new CLI and upload coverage
pytest -q -m "not e2e"    # fast tests (in-process, no real network)
pytest -q -m e2e          # end-to-end tests: real processes, HTTP and failure signals
```

Regression coverage includes concurrent downloads with identical filenames, restart after the
final rename with every source offline, re-sharing after a real peer restart, partial-transfer
byte accounting across restarts, legacy checkpoints, and invalid filenames.

## Experiments and benchmark results

```bash
python scripts/run_experiments.py --mode docker --rate 16 --runs 3                      # ~7 min -> results/
python scripts/run_experiments.py --mode local --rate 16 --runs 3 --out results-local   # comparison
python scripts/plot_results.py --compare results-local     # results/figures, results/tables
```

Results: 512 MiB file, 5 sources at 16 MiB/s each, 4 parallel requests, 3 runs per scenario, every
node in its own Docker container. All 21 runs ended with a file whose SHA-256 equals the original,
confirmed independently by `sha256sum` inside the container. The last column repeats the suite
with every node as a plain local process.

| Scenario | Mean time (Docker) | Re-sent data | Result | Local processes |
|---|---|---|---|---|
| No failure | 10.68 ± 0.27 s | 0.00 MiB | baseline | 10.87 s |
| Source stopped at 50% | 10.62 s | 0.00 MiB | the spare source takes over | 10.70 s |
| Source killed at 50% | 10.65 s | 0.58 MiB | unfinished payload is retried | 10.76 s |
| Source stopped, only 4 sources | 11.51 s | 0.00 MiB | three sources remain | 11.42 s |
| Downloader restarted at 50% | 12.75 s | 2.08 MiB | 260–261 chunks reused, **0** fetched again | 11.35 s |
| One corrupt peer | 10.76 s | 2.00 MiB | 2 bad chunks detected, peer banned | 10.70 s |
| Every request sent twice | 20.53 s | 512.00 MiB | 512 duplicates ignored, **0** chunks changed | 23.59 s |

The largest mean-time difference outside restart is 3.06 s. For downloader restart, Docker minus local time is +1.41 s. Timing depends on disk synchronization and scheduling on the shared host.

These measurements were recorded on December 1, 2026. The experiment runner writes per-run
completion times, retransmitted bytes, and hash comparisons to `runs.csv` in each output directory.

## Repository layout

```
napster/                     the system
  config.py                  all settings (env-var overridable): chunk size, concurrency, timeouts
  manifest.py                chunking + SHA-256 manifest
  directory/                 directory server (app.py: HTTP API, db.py: SQLite)
  peer/server.py             peer HTTP API: chunks, stats, fault injection, downloads
  peer/agent.py              register / heartbeat / leave
  peer/downloader.py         parallel, verified, resumable download
  peer/checkpoint.py         durable progress record
  peer/manager.py            runs downloads inside a peer; auto-resume after restart
  peer/io.py                 shared directory synchronization and cancellation-safe I/O
  cli.py                     command-line client
scripts/                     make_testfile, cluster (local/docker), demo, run_experiments, plot_results
tests/                       pytest suite (conftest.py has the in-process fake network)
Dockerfile, docker-compose.yml, .dockerignore
requirements.txt             runtime dependencies (installed in the image)
requirements-dev.txt         + pytest and matplotlib for tests and plots
```

## Configuration

Every field of `napster/config.py` can be overridden with an upper-case environment variable,
for example `CHUNK_SIZE`, `MAX_CONCURRENT_REQUESTS`, `HEARTBEAT_INTERVAL_S`, `PEER_TTL_S` or
`READ_TIMEOUT_S`. Peers also read `PEER_ID`, `PORT`, `ADVERTISE_URL`, `DIRECTORY_URL`,
`SHARED_DIR`, `DATA_DIR`, `RATE_LIMIT_MIBPS`, `CORRUPT` and `AUTO_RESUME`. At runtime,
`PUT /admin/faults {"corrupt": true, "rate_limit_mibps": 16}` changes a peer's fault injection.

