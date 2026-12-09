"""Interactive peer terminals, laptop-file uploads, and a directory console.

  python -m napster.cli --peer peer1 shell
  python -m napster.cli --peer peer1 upload '/home/me/notes.pdf'
  python -m napster.cli --peer peer2 download notes.pdf --verbose
  python -m napster.cli directory

Connection options may precede or follow the command. The host default is
peer6; inside a peer container the default is that container's peer.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shlex
import sys
import time
from pathlib import Path

import httpx

from napster.console import EventCursor, ProgressView, text, trace_lines

MiB = 1024 * 1024


def peer_url(value: str) -> str:
    if re.fullmatch(r"peer[1-6]", value):
        if os.environ.get("DIRECTORY_URL", "").startswith("http://directory:"):
            return f"http://{value}:8000"
        return f"http://127.0.0.1:{8000 + int(value[4:])}"
    if not value.startswith(("http://", "https://")):
        raise ValueError("use peer1..peer6 or a full http://host:port peer URL")
    return value.rstrip("/")


def get_json(client, url: str, **kwargs):
    response = client.get(url, **kwargs)
    response.raise_for_status()
    return response.json()


def show_files(peer: str, client: httpx.Client) -> list[dict]:
    rows = get_json(client, f"{peer}/directory/files")
    print(f"{'#':<4} {'NAME':<28} {'MiB':>9} {'SOURCES':>8}  FILE ID")
    for i, f in enumerate(rows, 1):
        print(f"{i:<4} {text(f['name']):<28} {f['size'] / MiB:9.2f} {f['live_peers']:8}  {f['file_id']}")
    if not rows:
        print("No files registered yet. Use upload LOCAL_PATH on a peer.")
    return rows


def show_peers(peer: str, client: httpx.Client) -> None:
    rows = get_json(client, f"{peer}/directory/peers")
    for p in rows:
        state = "alive" if p["alive"] else "DEAD"
        print(f"{text(p['peer_id']):<10} {state:<5}  last heartbeat {p['seen_ago']:5.1f}s  "
              f"files={p['files']}  {text(p['address'])}")


def show_shared(peer: str, client) -> None:
    rows = get_json(client, f"{peer}/shared")
    for row in rows:
        print(f"{text(row['name']):<28} {row['size'] / MiB:9.2f} MiB  {row['file_id']}")
    if not rows:
        print("This peer is not sharing any files yet.")


def upload(peer: str, path: str, client, name: str | None = None) -> int:
    local = Path(path).expanduser()
    if not local.is_file():
        print(f"error: local file does not exist or is not a regular file: {text(local)}")
        return 1
    digest = hashlib.sha256()
    print(f"Uploading laptop file {text(local)} to {peer} ...")
    with local.open("rb") as source:
        size = os.fstat(source.fileno()).st_size

        def pieces():
            while data := source.read(64 * 1024):
                digest.update(data)
                yield data

        response = client.post(f"{peer}/uploads", params={"name": name or local.name}, content=pieces(),
                               headers={"Content-Type": "application/octet-stream", "Content-Length": str(size)},
                               timeout=httpx.Timeout(120.0, connect=5.0))
        response.raise_for_status()
    result = response.json()
    print(f"Local SHA-256: {digest.hexdigest()}")
    print(f"Peer  SHA-256: {result['sha256']}")
    if digest.hexdigest() != result["sha256"]:
        print("Upload hash MISMATCH")
        return 1
    print(f"MATCH - {text(result['peer_id'])} now serves {text(result['name'])} ({result['size']} bytes)")
    print(f"File ID: {result['file_id']}")
    print("The directory has been updated; other peers can discover this file." if result["registered"] else
          "File saved and shared locally. Directory unavailable; its announcement will be retried.")
    return 0


def _final_hashes(status: dict) -> None:
    if status.get("expected_file_hash"):
        print(f"Expected file SHA-256: {status['expected_file_hash']}")
    if status.get("actual_file_hash"):
        print(f"Received file SHA-256: {status['actual_file_hash']}")
    if status.get("hash_equal") is not None:
        print("Whole-file verification: " + ("MATCH" if status["hash_equal"] else "MISMATCH"))
    if status.get("final_path"):
        print(f"Stored on selected peer: {text(status['final_path'])}")


def download(peer: str, name: str, client: httpx.Client, verbose: bool = False) -> int:
    body = {"file_id": name} if re.fullmatch(r"[0-9a-f]{64}", name) else {"name": name}
    response = client.post(f"{peer}/downloads", json={**body, "trace": True})
    response.raise_for_status()
    status = response.json()
    if status.get("already_downloaded"):
        print("Already downloaded; the peer rechecked its file before reusing it.")
        _final_hashes(status)
        return 0
    file_id = status["file_id"]
    print(f"Download on {peer}: {name}\nFile ID: {file_id}")
    print("Chunk indexes start at 0. Hash MATCH precedes the durable saved-chunk count.")
    view, cursor = ProgressView(verbose), EventCursor()
    unreachable_since = None
    seen_events, trace_available = 0, True
    try:
        while True:
            try:
                status = get_json(client, f"{peer}/downloads/{file_id}")
                if trace_available:
                    try:
                        events, notices = cursor.read(client, f"{peer}/downloads/{file_id}/trace")
                        for notice in notices:
                            view.note(notice)
                        for event in events:
                            view.event(event)
                    except httpx.HTTPStatusError as exc:
                        if exc.response.status_code != 404:
                            raise
                        trace_available = False
                if not trace_available:
                    for _, event in status.get("events", [])[seen_events:]:
                        view.note(event)
                    seen_events = len(status.get("events", []))
                unreachable_since = None
                view.render(status)
                if status["status"] in {"complete", "failed", "cancelled"}:
                    break
            except httpx.HTTPError:
                if unreachable_since is None:
                    unreachable_since = time.monotonic()
                    view.note("Selected peer unreachable; waiting for restart and checkpoint recovery ...")
                    view.render({**status, "status": "waiting for peer"})
                if time.monotonic() - unreachable_since > 60:
                    raise
                time.sleep(0.5)
                continue
            time.sleep(0.2)
    except KeyboardInterrupt:
        view.clear()
        print(f"Stopped watching. The peer's download continues. Use status {file_id} or trace {file_id}.")
        return 130
    finally:
        view.clear()
    _final_hashes(status)
    keys = ["status", "completion_s", "chunks_resumed", "refetched_saved_chunks", "retransmitted_bytes",
            "failed_requests", "corrupt_detected", "banned_sources", "duplicates_ignored", "max_concurrent_requests"]
    print(json.dumps({k: status.get(k) for k in keys}, indent=2))
    if status.get("error"):
        print(f"error: {text(status['error'])}")
    return 0 if status["status"] == "complete" else 1


def directory_console(directory: str, client, once: bool = False, hide_heartbeats: bool = False) -> int:
    print(f"Directory command console: {directory}")
    print("TIME      PEER        COMMAND               REQUEST / RESULT")
    if not once:
        print("Showing incoming commands, including heartbeats. Ctrl+C exits this monitor only.")
    cursor, unavailable = EventCursor(), False
    try:
        while True:
            try:
                events, notices = cursor.read(client, f"{directory}/activity")
                if unavailable:
                    print("Directory connection restored.")
                unavailable = False
                for notice in notices:
                    print(notice)
                for e in events:
                    if hide_heartbeats and e["command"] == "heartbeat":
                        continue
                    when = time.strftime("%H:%M:%S", time.localtime(e["time"]))
                    query = " " + json.dumps(e["query"], ensure_ascii=False) if e.get("query") else ""
                    files = " files=" + ", ".join(e["files"]) if e.get("files") else ""
                    print(text(f"{when}  {e['peer_id']:<10}  {e['command']:<20}  {e['method']} {e['path']}{query} "
                               f"-> {e['status']} ({e['duration_ms']:.1f} ms){files}"), flush=True)
                if once:
                    return 0
            except httpx.HTTPError:
                if once:
                    raise
                if not unavailable:
                    print("Directory unreachable; waiting for it to return ...", flush=True)
                    unavailable = True
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nDirectory monitor closed. The server continues running.")
        return 0


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    directory = os.environ.get("DIRECTORY_URL", "http://127.0.0.1:8000")
    default_peer = (f"http://127.0.0.1:{os.environ.get('PORT', '8000')}" if os.environ.get("PEER_ID")
                    else "http://127.0.0.1:8006")

    def connections(p, defaults=False):
        p.add_argument("--directory", default=directory if defaults else argparse.SUPPRESS)
        p.add_argument("--peer", default=default_peer if defaults else argparse.SUPPRESS,
                       help="peer1..peer6 or full URL (host default: peer6; container default: self)")
        p.add_argument("--verbose", action="store_true", default=False if defaults else argparse.SUPPRESS,
                       help="show full per-chunk SHA-256 values")

    connections(root, True)
    commands = root.add_subparsers(dest="command")
    for name, help_text in (("shell", "interactive terminal for a peer"), ("files", "query directory files through this peer"),
                            ("peers", "query directory peers through this peer"), ("shared", "files served by this peer"),
                            ("downloads", "downloads known to this peer"), ("whoami", "show selected peer identity")):
        connections(commands.add_parser(name, help=help_text))
    up = commands.add_parser("upload", help="copy a laptop file into this peer and advertise it")
    connections(up)
    up.add_argument("path")
    up.add_argument("--name", help="optional advertised filename")
    down = commands.add_parser("download", help="download a directory filename or full file ID")
    connections(down)
    down.add_argument("name")
    for cmd in ("status", "trace"):
        child = commands.add_parser(cmd)
        connections(child)
        child.add_argument("file_id")
    monitor = commands.add_parser("directory", help="live central directory command interface")
    connections(monitor)
    monitor.add_argument("--once", action="store_true", help="show retained commands and exit")
    monitor.add_argument("--hide-heartbeats", action="store_true")
    use = commands.add_parser("use", help="switch peer inside the interactive shell")
    use.add_argument("target")
    return root


def execute(args, client):
    if args.command == "directory":
        return directory_console(args.directory.rstrip("/"), client, args.once, args.hide_heartbeats)
    peer = peer_url(args.peer)
    if args.command == "files":
        return show_files(peer, client)
    if args.command == "peers":
        show_peers(peer, client)
    elif args.command == "shared":
        show_shared(peer, client)
    elif args.command == "whoami":
        identity = get_json(client, f"{peer}/health")
        print(f"Selected peer: {text(identity['peer_id'])} ({peer})")
    elif args.command == "upload":
        return upload(peer, args.path, client, args.name)
    elif args.command == "download":
        return download(peer, args.name, client, args.verbose)
    elif args.command == "status":
        print(json.dumps(get_json(client, f"{peer}/downloads/{args.file_id}"), indent=2))
    elif args.command == "downloads":
        print(json.dumps(get_json(client, f"{peer}/downloads"), indent=2))
    elif args.command == "trace":
        events, notices = EventCursor().read(client, f"{peer}/downloads/{args.file_id}/trace", limit=1000)
        for notice in notices:
            print(notice)
        for event in events:
            for line in trace_lines(event, args.verbose):
                print(line)
        if not events:
            print("No chunk trace retained in this process. Saved download progress is tracked separately.")
    else:
        raise ValueError("use this command inside the peer shell")
    return 0


def error_message(exc: Exception) -> None:
    if isinstance(exc, httpx.HTTPStatusError):
        try:
            detail = exc.response.json().get("detail", exc.response.text)
        except ValueError:
            detail = exc.response.text
        print(f"error: HTTP {exc.response.status_code}: {text(detail)}")
    else:
        print(f"error: {text(exc)}")


def shell(args, client) -> int:
    arguments, selected = parser(), peer_url(args.peer)
    listed: list[dict] = []
    try:
        label = text(get_json(client, f"{selected}/health")["peer_id"])
    except httpx.HTTPError:
        label = selected
    print(f"Selected peer: {label} ({selected})")
    print("Napster peer terminal. Commands: files, peers, shared, upload PATH, download NAME_OR_ID")
    print("Also: download NUMBER (from last files list), downloads, status ID, trace ID, whoami, use PEER, help, exit")
    print('Quote paths/names containing spaces: upload "/home/me/My Notes.pdf"')
    while True:
        try:
            tokens = shlex.split(input(f"napster[{label}]> "))
            if not tokens:
                continue
            if tokens[0] in {"exit", "quit"}:
                print("Peer terminal closed. The peer server continues sharing files.")
                return 0
            if tokens[0] == "help":
                arguments.print_help()
                continue
            namespace = argparse.Namespace(peer=selected, directory=args.directory, verbose=args.verbose)
            command = arguments.parse_args(tokens, namespace=namespace)
            if command.command in {None, "shell"}:
                print("Already in a peer terminal. Type help for commands.")
                continue
            if command.command == "use":
                target = peer_url(command.target)
                identity = get_json(client, f"{target}/health")
                selected, listed = target, []
                label = text(identity["peer_id"])
                print(f"Now controlling {text(identity['peer_id'])} at {selected}")
                continue
            if command.command == "download" and command.name.isdecimal():
                choice = int(command.name)
                if not 1 <= choice <= len(listed):
                    raise ValueError("run files, then choose a valid row number, filename, or full file ID")
                command.name = listed[choice - 1]["file_id"]
            result = execute(command, client)
            if command.command == "files":
                listed = result
        except EOFError:
            print("\nPeer terminal closed. The peer server continues running.")
            return 0
        except KeyboardInterrupt:
            print("\nType exit to leave the peer terminal.")
        except SystemExit:
            continue
        except (httpx.HTTPError, OSError, ValueError) as exc:
            error_message(exc)


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        with httpx.Client(timeout=httpx.Timeout(10.0, connect=3.0)) as client:
            if args.command in {None, "shell"}:
                return shell(args, client)
            result = execute(args, client)
            return result if isinstance(result, int) else 0
    except KeyboardInterrupt:
        return 130
    except (httpx.HTTPError, OSError, ValueError) as exc:
        error_message(exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
