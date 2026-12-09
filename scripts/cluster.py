"""Start, stop and crash the directory and the six peers.

Two interchangeable back-ends:
  DockerCluster  one container per node, via docker compose (the setup in the spec)
  LocalCluster   one OS process per node on 127.0.0.1 (no Docker needed)

Both expose the same operations, so the experiment script works with either:
  up(), down(), stop(name) [SIGTERM], kill(name) [SIGKILL], start(name), url(name)
"""

from __future__ import annotations

import hashlib
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
PEERS = [f"peer{i}" for i in range(1, 7)]
SOURCES = PEERS[:5]
DOWNLOADER = "peer6"


class Cluster:
    def url(self, name: str) -> str:
        raise NotImplementedError

    def up(self) -> None: ...
    def down(self) -> None: ...
    def stop(self, name: str) -> None: ...
    def kill(self, name: str) -> None: ...
    def start(self, name: str) -> None: ...

    def file_sha256(self, peer: str, name: str, file_id: str) -> str | None:
        """SHA-256 of a peer's downloaded file, computed outside the peer's own code."""
        return None

    def wait_ready(self, n_sources: int = len(SOURCES), timeout: float = 60.0) -> None:
        """Wait until every node answers and the directory lists `n_sources` live sources."""
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                for name in ["directory", *PEERS]:
                    httpx.get(f"{self.url(name)}/health", timeout=1).raise_for_status()
                files = httpx.get(f"{self.url('directory')}/files", timeout=1).json()
                last = files
                if files and max(f["live_peers"] for f in files) >= n_sources:
                    return
            except (httpx.HTTPError, ValueError) as e:
                last = e
            time.sleep(0.3)
        raise TimeoutError(f"cluster not ready after {timeout:.0f} s (last: {last})")


class LocalCluster(Cluster):
    def __init__(self, workdir: Path, shared_dir: Path, env: dict[str, str] | None = None,
                 base_port: int = 8000):
        self.workdir = Path(workdir)
        self.shared_dir = Path(shared_dir).resolve()
        self.env = env or {}
        self.base_port = base_port
        self.procs: dict[str, subprocess.Popen] = {}

    def port(self, name: str) -> int:
        return self.base_port + (0 if name == "directory" else int(name.removeprefix("peer")))

    def url(self, name: str) -> str:
        return f"http://127.0.0.1:{self.port(name)}"

    def _spawn(self, name: str) -> None:
        env = {**os.environ, **self.env, "PORT": str(self.port(name)), "HOST": "127.0.0.1",
               "PYTHONUNBUFFERED": "1"}
        if name == "directory":
            module = "napster.directory"
            env["DB_PATH"] = str(self.workdir / "directory" / "directory.db")
        else:
            module = "napster.peer"
            env.update(PEER_ID=name, ADVERTISE_URL=self.url(name), DIRECTORY_URL=self.url("directory"),
                       DATA_DIR=str(self.workdir / name))
            if name in SOURCES:
                env["SHARED_DIR"] = str(self.shared_dir)
        (self.workdir / "logs").mkdir(parents=True, exist_ok=True)
        log = open(self.workdir / "logs" / f"{name}.log", "a")
        self.procs[name] = subprocess.Popen([sys.executable, "-m", module], cwd=ROOT, env=env,
                                            stdout=log, stderr=subprocess.STDOUT)

    def up(self, fresh: bool = True) -> None:
        if fresh and self.workdir.exists():
            shutil.rmtree(self.workdir)
        self._spawn("directory")
        time.sleep(0.5)
        for name in PEERS:
            self._spawn(name)

    def _signal(self, name: str, sig: int, timeout: float = 15) -> None:
        proc = self.procs.get(name)
        if proc and proc.poll() is None:
            proc.send_signal(sig)
            try:
                proc.wait(timeout)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

    def file_sha256(self, peer: str, name: str, file_id: str) -> str | None:
        path = self.workdir / peer / "downloads" / file_id / name
        if not path.exists():
            return None
        h = hashlib.sha256()
        with open(path, "rb") as f:
            while block := f.read(4 * 1024 * 1024):
                h.update(block)
        return h.hexdigest()

    def stop(self, name: str) -> None:       # like `docker stop`: SIGTERM, graceful
        self._signal(name, signal.SIGTERM)

    def kill(self, name: str) -> None:       # like `docker kill`: SIGKILL, a crash
        self._signal(name, signal.SIGKILL)

    def start(self, name: str) -> None:      # same data directory: state on disk survives
        if name not in self.procs or self.procs[name].poll() is not None:
            self._spawn(name)

    def down(self) -> None:
        for name in reversed(list(self.procs)):
            self.stop(name)


class DockerCluster(Cluster):
    """Drives docker-compose.yml. Host ports: directory 8000, peerN 800N."""

    def __init__(self, env: dict[str, str] | None = None, project: str = "napster"):
        self.env = {**os.environ, **(env or {})}
        self.base = ["docker", "compose", "-p", project, "-f", str(ROOT / "docker-compose.yml")]

    def _compose(self, *args: str, quiet: bool = False) -> str:
        """Run a compose command. Quiet calls print nothing unless they fail."""
        if not quiet:
            subprocess.run([*self.base, *args], cwd=ROOT, env=self.env, check=True)
            return ""
        r = subprocess.run([*self.base, *args], cwd=ROOT, env=self.env, capture_output=True, text=True)
        if r.returncode != 0:
            raise RuntimeError(f"docker compose {' '.join(args)} failed:\n{r.stderr}")
        return r.stdout

    def url(self, name: str) -> str:
        return "http://127.0.0.1:8000" if name == "directory" else f"http://127.0.0.1:{8000 + int(name[4:])}"

    def up(self, fresh: bool = True) -> None:
        if fresh:
            self._compose("down", "--volumes", "--remove-orphans", quiet=True)
        self._compose("up", "-d", "--build")

    def file_sha256(self, peer: str, name: str, file_id: str) -> str | None:
        try:
            out = self._compose("exec", "-T", peer, "sha256sum", f"/data/downloads/{file_id}/{name}", quiet=True)
        except RuntimeError:
            return None
        return out.split()[0] if out else None

    def stop(self, name: str) -> None:
        self._compose("stop", name, quiet=True)

    def kill(self, name: str) -> None:
        self._compose("kill", "-s", "SIGKILL", name, quiet=True)

    def start(self, name: str) -> None:        # a no-op for a running container
        self._compose("start", name, quiet=True)

    def down(self) -> None:
        self._compose("down", "--volumes", quiet=True)


def make_cluster(mode: str, env: dict[str, str] | None = None) -> Cluster:
    if mode == "docker":
        return DockerCluster(env)
    return LocalCluster(ROOT / "data" / "local", ROOT / "data" / "shared", env)


def main() -> None:
    """Start the whole system and control it interactively:

        python scripts/cluster.py --mode local --rate 16

    then type commands such as:  kill peer3 | stop peer3 | start peer3 | quit
    """
    import argparse

    p = argparse.ArgumentParser(description=main.__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["local", "docker"], default="local")
    p.add_argument("--rate", type=float, default=0.0, help="upload limit per peer in MiB/s (0 = none)")
    args = p.parse_args()

    cluster = make_cluster(args.mode, {"RATE_LIMIT_MIBPS": str(args.rate)})
    cluster.up()
    try:
        cluster.wait_ready()
        print("ready:")
        for name in ["directory", *PEERS]:
            print(f"  {name:<10} {cluster.url(name)}")
        print("commands: kill NAME | stop NAME | start NAME | quit")
        while True:
            try:
                line = input("> ").split()
            except EOFError:
                break
            if not line:
                continue
            if line[0] in ("quit", "exit"):
                break
            if len(line) == 2 and line[0] in ("kill", "stop", "start") and line[1] in ["directory", *PEERS]:
                getattr(cluster, line[0])(line[1])
                print(f"{line[0]} {line[1]}: done")
            else:
                print("?  kill NAME | stop NAME | start NAME | quit")
    except KeyboardInterrupt:
        pass
    finally:
        if args.mode == "local":
            cluster.down()
        else:
            print("containers keep running; stop them with: docker compose down -v")


if __name__ == "__main__":
    main()
