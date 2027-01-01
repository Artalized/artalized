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

"""Demo of the server-managed Cloudflare tunnel (REQ-PLATFORM-050).

Starts ``artalized_server`` with ``--tunnel cloudflare --tunnel-quick``, waits for the
``Remote access tunnel:`` banner, reads ``tunnel_status`` / ``tunnel_url`` from
``server.info``, then shuts the server down and confirms the ``cloudflared`` child is gone.

By default ``demo/scripts/fake_cloudflared.py`` is placed first on PATH so no Cloudflare
account or network is needed. ``--real`` uses the ``cloudflared`` on the system PATH instead
(quick tunnel, so no account is needed, but outbound access to Cloudflare is).

Exits non-zero on any failed expectation, so it doubles as a smoke check.
"""

import argparse
import json
import os
import re
import secrets
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SERVER_DIR = _REPO_ROOT / "server"
_SERVER_PYTHON = _SERVER_DIR / ".venv" / "bin" / "python"
_FAKE_CLOUDFLARED = Path(__file__).resolve().with_name("fake_cloudflared.py")
_DEMO_SERVER = Path(__file__).resolve().with_name("tunnel_demo_server.py")
_OWNER_TOKEN = secrets.token_urlsafe(32)
_OWNER_SUB = "demo-owner-sub"
_OTHER_TOKEN = secrets.token_urlsafe(32)
_DEADLINE_SECONDS = 20.0

try:
    from websockets.sync.client import connect
except ImportError:
    if _SERVER_PYTHON.is_file() and Path(sys.executable) != _SERVER_PYTHON:
        os.execv(str(_SERVER_PYTHON), [str(_SERVER_PYTHON), *sys.argv])
    raise


class DemoFailure(Exception):
    """An expectation of the demo did not hold."""


def _expect(condition: bool, message: str) -> None:
    if not condition:
        raise DemoFailure(message)
    print(f"  ok: {message}")


def _read_until(process: subprocess.Popen, needle: str) -> str:
    deadline = time.monotonic() + _DEADLINE_SECONDS
    while time.monotonic() < deadline and process.poll() is None:
        line = process.stdout.readline()
        if line:
            print(f"  server| {line.rstrip()}")
            if needle in line:
                return line
    raise DemoFailure(f"did not see {needle!r} in the server output")


def _pid_is_gone(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False


def _query_server_info(port: int) -> dict:
    with connect(f"ws://127.0.0.1:{port}") as ws:
        ws.send(json.dumps({"type": "auth", "id_token": _OWNER_TOKEN}))
        reply = json.loads(ws.recv(timeout=10))
        if reply.get("type") != "auth_ok":
            raise DemoFailure(f"owner sign-in failed: {reply}")
        ws.send(json.dumps({"type": "server.info"}))
        return json.loads(ws.recv(timeout=10))


def _build_environment(workdir: Path, real: bool) -> dict:
    environment = {**os.environ, "HOME": str(workdir / "home")}
    (workdir / "home").mkdir()
    if not real:
        bin_dir = workdir / "bin"
        bin_dir.mkdir()
        (bin_dir / "cloudflared").symlink_to(_FAKE_CLOUDFLARED)
        environment["PATH"] = os.pathsep.join(
            [str(bin_dir), str(Path(sys.executable).parent), os.environ.get("PATH", "")]
        )
        environment["FAKE_CLOUDFLARED_STATE_DIR"] = str(workdir / "state")
    return environment


def _run_demo(real: bool) -> None:
    with tempfile.TemporaryDirectory(prefix="managed-tunnel-demo-") as workdir_name:
        workdir = Path(workdir_name)
        identities = workdir / "identities.json"
        identities.write_text(
            json.dumps(
                {
                    "identities": [
                        {"token": _OWNER_TOKEN, "sub": _OWNER_SUB, "email": "owner@example.com"},
                        {"token": _OTHER_TOKEN, "sub": "demo-other-sub", "email": "other@example.com"},
                    ]
                }
            )
        )
        environment = _build_environment(workdir, real)
        environment["TUNNEL_DEMO_IDENTITIES"] = str(identities)
        print("Step 1: one-command start with a managed quick tunnel")
        process = subprocess.Popen(
            [
                str(_SERVER_PYTHON if _SERVER_PYTHON.is_file() else sys.executable),
                "-u", str(_DEMO_SERVER),
                "--port", "0",
                "--remote-access", "--auth", "--owner-subject", _OWNER_SUB,
                "--config-dir", str(workdir / "none"),
                "--db", str(workdir / "state.db"),
                "--artalized-root", str(_REPO_ROOT),
                "--tunnel", "cloudflare", "--tunnel-quick",
            ],
            cwd=_SERVER_DIR,
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        cloudflared_pid = None
        try:
            port = int(
                re.search(r":(\d+)\s*$", _read_until(process, "Artalized server running on").strip()).group(1)
            )
            banner = _read_until(process, "Remote access tunnel: wss://")
            address = banner.split("Remote access tunnel:")[1].strip()
            _expect(address.startswith("wss://"), f"banner announces the tunnel address {address}")

            print("Step 2: the address is exposed through server.info")
            info = _query_server_info(port)
            _expect(info.get("tunnel_status") == "up", "server.info tunnel_status is 'up'")
            _expect(info.get("tunnel_url") == address, "server.info tunnel_url matches the banner")
            print(f"  tunnel_status={info['tunnel_status']} tunnel_url={info['tunnel_url']}")

            if not real:
                cloudflared_pid = int((workdir / "state" / "pid").read_text())
        finally:
            print("Step 3: clean teardown")
            if process.poll() is None:
                process.send_signal(signal.SIGTERM)
                try:
                    process.wait(timeout=_DEADLINE_SECONDS)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
        if cloudflared_pid is not None:
            deadline = time.monotonic() + 10
            while not _pid_is_gone(cloudflared_pid) and time.monotonic() < deadline:
                time.sleep(0.1)
            _expect(_pid_is_gone(cloudflared_pid), "no cloudflared process remains after shutdown")
        else:
            print("  (real cloudflared: confirm with `pgrep cloudflared` that none remains)")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--real",
        action="store_true",
        help="use the system cloudflared instead of the fake test double",
    )
    args = parser.parse_args()
    try:
        _run_demo(args.real)
    except DemoFailure as failure:
        print(f"FAILED: {failure}", file=sys.stderr)
        return 1
    print("Managed tunnel demo passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
