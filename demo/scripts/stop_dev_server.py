#!/usr/bin/env python3
# Copyright 2026 Dennis Logghe
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Stops the dev server left bound to the port recorded in ``.artalized/dev.json``.

`demo/launch.sh` used to stop a previous server with `pkill -f "python -m
artalized_server"`, a process-name string match that misses the server whenever it is
not the direct child of that exact command line (e.g. it is re-executed, wrapped, or
its argv is otherwise reshaped). The mismatch makes the launcher falsely report "No
server running" while the port stays bound, so the subsequent server start aborts with
a port-in-use error.

This script frees the port by the bound resource instead: it reads the port
`.artalized/dev.json` recorded on the previous launch, walks `/proc` (Linux only, no
external tool dependency) to find the PID with a listening socket on that port, and
stops that PID directly. It blocks until the port is confirmed free (or a bounded
timeout elapses), so a caller with `set -e` gets an authoritative pass/fail rather than
a fire-and-forget kill.

Usage:
    python3 demo/scripts/stop_dev_server.py <repo-root>

Exit codes:
    0 -- either a server was stopped and the port is now confirmed free, or no server
         was running (dev.json absent/unusable, or nothing is bound to its port).
    1 -- a process holds the port but could not be freed within the timeout, or the
         holding process could not be signalled (permission denied). The message names
         both the port and the holding PID. When a socket is bound but its owning PID
         could not be identified (e.g. `/proc/<pid>/fd` was inaccessible), the port is
         re-checked directly: still-bound reports an actionable error naming the port
         with the PID as unknown, rather than the misleading "No server running.".
"""

import argparse
import json
import os
import signal
import socket
import sys
import time
from pathlib import Path

_LOOPBACK_HOST = "127.0.0.1"
_MIN_PORT = 1
_MAX_PORT = 65535
_STOP_TIMEOUT_SECONDS = 5.0
_ESCALATE_AFTER_SECONDS = 2.5
_POLL_INTERVAL_SECONDS = 0.1

# Sentinel distinguishing "a socket is bound to the port but its owning PID could not
# be identified" from the ordinary "nothing is bound to the port" case (`None`). The
# two must never be conflated: the former still holds the port and must not be
# reported as "no server running" (see stop_server_on_port).
_PID_UNRESOLVED = -1


def _read_configured_port(dev_json_path: Path) -> int | None:
    """Return the ``port`` recorded in ``dev_json_path``, or ``None`` when unusable."""
    try:
        data = json.loads(dev_json_path.read_text())
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    port = data.get("port")
    # bool is an int subclass, and `True` would otherwise resolve to port 1.
    if not isinstance(port, int) or isinstance(port, bool):
        return None
    if not _MIN_PORT <= port <= _MAX_PORT:
        return None
    return port


def _find_pid_holding_port(port: int) -> int | None:
    """Best-effort Linux ``/proc`` walk: PID of the process listening on ``port``.

    Returns ``None`` when no socket at all is bound to ``port`` (genuinely free), or
    ``_PID_UNRESOLVED`` when a socket IS bound but the owning PID could not be
    identified -- e.g. ``/proc/<pid>/fd`` could not be listed for every candidate
    process (permission denied). The two cases must stay distinguishable: only the
    first means there is nothing to stop.
    """
    hex_port = f"{port:04X}"
    target_inodes: set[str] = set()
    for tcp_file in (Path("/proc/net/tcp"), Path("/proc/net/tcp6")):
        if not tcp_file.exists():
            continue
        for line in tcp_file.read_text().splitlines()[1:]:
            parts = line.split()
            if len(parts) < 10:
                continue
            local_addr = parts[1]
            if ":" not in local_addr or local_addr.split(":")[1].upper() != hex_port:
                continue
            target_inodes.add(parts[9])
    if not target_inodes:
        return None
    for pid_dir in Path("/proc").iterdir():
        if not pid_dir.name.isdigit():
            continue
        try:
            for fd in (pid_dir / "fd").iterdir():
                link = os.readlink(str(fd))
                if any(f"socket:[{inode}]" in link for inode in target_inodes):
                    return int(pid_dir.name)
        except (OSError, PermissionError):
            continue
    return _PID_UNRESOLVED


def _port_is_free(port: int) -> bool:
    """True when a fresh bind to ``port`` on the loopback host succeeds."""
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        probe.bind((_LOOPBACK_HOST, port))
    except OSError:
        return False
    finally:
        probe.close()
    return True


def stop_server_on_port(
    repo_root: Path,
    stop_timeout_seconds: float = _STOP_TIMEOUT_SECONDS,
    escalate_after_seconds: float = _ESCALATE_AFTER_SECONDS,
    poll_interval_seconds: float = _POLL_INTERVAL_SECONDS,
) -> int:
    """Stop whatever holds the port recorded in ``<repo_root>/.artalized/dev.json``.

    Returns the process exit code (0 success/nothing-to-do, 1 failure) rather than
    raising, so the caller controls whether/how to surface it.
    """
    dev_json_path = repo_root / ".artalized" / "dev.json"
    port = _read_configured_port(dev_json_path)
    if port is None:
        print("No server running.")
        return 0

    pid = _find_pid_holding_port(port)
    if pid is None:
        print("No server running.")
        return 0

    if pid == _PID_UNRESOLVED:
        # A socket IS bound to the port -- only the owning PID could not be
        # identified. Confirm the port is actually free before accepting that as
        # "nothing to do"; otherwise the caller would start a new server against a
        # still-held port and fail with an unhelpful generic bind error.
        if _port_is_free(port):
            print("No server running.")
            return 0
        print(
            f"ERROR: Port {port} is in use, but the process holding it could not be "
            "identified (PID unknown).",
            file=sys.stderr,
        )
        return 1

    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        # Already gone between discovery and signalling -- nothing left to stop.
        print("No server running.")
        return 0
    except PermissionError:
        print(
            f"ERROR: Port {port} is held by PID {pid}, but it could not be stopped "
            "(permission denied).",
            file=sys.stderr,
        )
        return 1

    started = time.monotonic()
    deadline = started + stop_timeout_seconds
    escalate_at = started + escalate_after_seconds
    escalated = False
    freed = False
    while time.monotonic() < deadline:
        if _port_is_free(port):
            freed = True
            break
        if not escalated and time.monotonic() >= escalate_at:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            escalated = True
        time.sleep(poll_interval_seconds)

    if freed:
        print(f"Stopped existing server (PID {pid}, port {port}).")
        return 0

    print(
        f"ERROR: Port {port} is still in use by PID {pid} after attempting to stop it.",
        file=sys.stderr,
    )
    return 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repo_root", type=Path, help="Repository root containing .artalized/dev.json")
    args = parser.parse_args()
    return stop_server_on_port(args.repo_root)


if __name__ == "__main__":
    sys.exit(main())
