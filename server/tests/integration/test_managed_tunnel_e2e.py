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

"""End-to-end verification of the server-managed tunnel (REQ-PLATFORM-050).

The real ``artalized_server`` CLI is started as a subprocess with a fake
``cloudflared`` (``demo/scripts/fake_cloudflared.py``) first on ``PATH``. The fake
speaks the CLI shapes the supervisor uses and runs a real TCP forwarding proxy to
the server's loopback bind, so a tunnelled connection reaches the server with peer
address 127.0.0.1 exactly as it would through Cloudflare. No Cloudflare account,
network access or real tunnel is involved, and the test runs on every host.
"""

import json
import os
import re
import signal
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import pytest
from websockets.sync.client import connect

from artalized_pipeline.drained_process import DrainedProcess

_SERVER_DIR = Path(__file__).resolve().parents[2]
_REPO_ROOT = _SERVER_DIR.parent
_FAKE_CLOUDFLARED = _REPO_ROOT / "demo" / "scripts" / "fake_cloudflared.py"
_TUNNEL_DEMO_SERVER = _REPO_ROOT / "demo" / "scripts" / "tunnel_demo_server.py"

_OWNER_TOKEN = "req050-owner-token"
_OWNER_SUB = "req050-owner-sub"
_OTHER_TOKEN = "req050-other-token"
_OTHER_SUB = "req050-other-sub"
_SLUG = "req050-fake"
_DEADLINE = 15.0


@dataclass
class _RunningServer:
    process: DrainedProcess
    port: int
    state_dir: Path

    @property
    def ws_url(self) -> str:
        return f"ws://127.0.0.1:{self.port}"

    def read_until(self, needle: str, timeout: float = _DEADLINE) -> str:
        return self.process.wait_for_line(needle, timeout)

    def fake_pid(self) -> int:
        return int((self.state_dir / "pid").read_text())

    def proxy_port(self) -> int:
        return int((self.state_dir / "proxy_port").read_text())


def _wait_for_file(path: Path, timeout: float = _DEADLINE) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.is_file() and path.read_text().strip():
            return
        time.sleep(0.05)
    raise AssertionError(f"{path} was not written within {timeout}s")


def _pid_is_gone(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False


@pytest.fixture
def launcher(tmp_path: Path):
    """Return a context manager that starts the real server with the fake on PATH."""
    identities = tmp_path / "identities.json"
    identities.write_text(
        json.dumps(
            {
                "identities": [
                    {"token": _OWNER_TOKEN, "sub": _OWNER_SUB, "email": "owner@example.com"},
                    {"token": _OTHER_TOKEN, "sub": _OTHER_SUB, "email": "other@example.com"},
                ]
            }
        )
    )
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "cloudflared").symlink_to(_FAKE_CLOUDFLARED)
    home = tmp_path / "home"
    (home / ".cloudflared").mkdir(parents=True)
    state_dir = tmp_path / "state"
    started: list[DrainedProcess] = []

    @contextmanager
    def start(
        *tunnel_args: str, extra_env: dict[str, str] | None = None
    ) -> Iterator[_RunningServer]:
        env = {
            **os.environ,
            "PATH": os.pathsep.join(
                [str(bin_dir), str(Path(sys.executable).parent), os.environ.get("PATH", "")]
            ),
            "HOME": str(home),
            "TUNNEL_ORIGIN_CERT": "",
            "FAKE_CLOUDFLARED_STATE_DIR": str(state_dir),
            "FAKE_CLOUDFLARED_SLUG": _SLUG,
            "TUNNEL_DEMO_IDENTITIES": str(identities),
            **(extra_env or {}),
        }
        process = DrainedProcess(
            [
                sys.executable,
                str(_TUNNEL_DEMO_SERVER),
                "--port",
                "0",
                "--remote-access",
                "--auth",
                "--owner-subject",
                _OWNER_SUB,
                "--config-dir",
                str(tmp_path / "none"),
                "--db",
                str(tmp_path / "state.db"),
                "--artalized-root",
                str(_REPO_ROOT),
                *tunnel_args,
            ],
            cwd=_SERVER_DIR,
            env=env,
        )
        started.append(process)
        server = _RunningServer(process=process, port=0, state_dir=state_dir)
        try:
            banner = server.read_until("Artalized server running on")
            server.port = int(re.search(r":(\d+)\s*$", banner.strip()).group(1))
            yield server
        finally:
            process.stop()

    yield start
    for process in started:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)


def _authenticate(ws, token: str) -> dict:
    ws.send(json.dumps({"type": "auth", "id_token": token}))
    return json.loads(ws.recv(timeout=10))


def _request(ws, message: dict) -> dict:
    ws.send(json.dumps(message))
    return json.loads(ws.recv(timeout=10))


def _server_info(server: _RunningServer) -> dict:
    with connect(server.ws_url) as ws:
        assert _authenticate(ws, _OWNER_TOKEN)["type"] == "auth_ok"
        return _request(ws, {"type": "server.info"})


def _wait_for_info(server: _RunningServer, predicate, timeout: float = _DEADLINE) -> dict:
    deadline = time.monotonic() + timeout
    last: dict = {}
    while time.monotonic() < deadline:
        last = _server_info(server)
        if predicate(last):
            return last
        time.sleep(0.1)
    raise AssertionError(f"server.info never matched; last: {last}")


def test_quick_tunnel_spawns_announces_and_reports_in_server_info(launcher):
    with launcher("--tunnel", "cloudflare", "--tunnel-quick") as server:
        banner = server.read_until("Remote access tunnel: wss://")
        address = banner.split("Remote access tunnel:")[1].strip()
        assert _SLUG in address
        assert server.read_until("enter https://").strip().endswith(address.removeprefix("wss://"))

        argv = json.loads((server.state_dir / "argv.json").read_text())
        assert "--no-autoupdate" in argv
        assert argv[argv.index("--url") + 1] == f"http://127.0.0.1:{server.port}"

        info = _wait_for_info(server, lambda message: message.get("tunnel_status") == "up")
        assert info["tunnel_url"] == address


@pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
def test_shutdown_leaves_no_orphan_cloudflared(launcher, signum):
    with launcher("--tunnel", "cloudflare", "--tunnel-quick") as server:
        server.read_until("Remote access tunnel: wss://")
        pid = server.fake_pid()
        assert not _pid_is_gone(pid)

        server.process.send_signal(signum)
        server.process.wait(timeout=_DEADLINE)

        deadline = time.monotonic() + 10
        while not _pid_is_gone(pid) and time.monotonic() < deadline:
            time.sleep(0.05)
        assert _pid_is_gone(pid), "cloudflared outlived the server"


def test_crashed_cloudflared_is_reported_down_then_restarted(launcher):
    with launcher(
        "--tunnel",
        "cloudflare",
        "--tunnel-quick",
        extra_env={"FAKE_CLOUDFLARED_EXIT_AFTER": "1"},
    ) as server:
        server.read_until("Remote access tunnel: wss://")
        _wait_for_info(server, lambda message: message.get("tunnel_status") == "down")
        _wait_for_info(server, lambda message: message.get("tunnel_status") == "up")
        starts = (server.state_dir / "starts.log").read_text().split()
        assert len(starts) >= 2
        assert server.process.poll() is None


def test_named_tunnel_uses_the_configured_hostname(launcher, tmp_path):
    (tmp_path / "home" / ".cloudflared" / "cert.pem").write_text("cert")
    with launcher(
        "--tunnel",
        "cloudflare",
        "--tunnel-name",
        "demo",
        "--tunnel-hostname",
        "tunnel.example.test",
    ) as server:
        banner = server.read_until("Remote access tunnel: wss://")
        assert "wss://tunnel.example.test" in banner
        argv = json.loads((server.state_dir / "argv.json").read_text())
        assert "run" in argv
        assert argv[-1] == "demo"


def test_tunnelled_connections_are_never_granted_owner_by_loopback_origin(launcher):
    with launcher("--tunnel", "cloudflare", "--tunnel-quick") as server:
        server.read_until("Remote access tunnel: wss://")
        _wait_for_file(server.state_dir / "proxy_port")
        tunnel_url = f"ws://127.0.0.1:{server.proxy_port()}"

        with connect(tunnel_url) as ws:
            refusal = _request(ws, {"type": "auth"})
        assert refusal["type"] == "auth_error"
        assert "id_token" in refusal["error"]

        with connect(tunnel_url) as ws:
            denied = _authenticate(ws, _OTHER_TOKEN)
        assert denied["code"] == "account_not_authorised"
        assert denied["email"] == "other@example.com"

        with connect(tunnel_url) as ws:
            assert _authenticate(ws, _OWNER_TOKEN)["type"] == "auth_ok"
            registered = _request(ws, {"type": "register_pipeline", "workspace": "/ws"})
        assert registered["type"] == "pipeline_registered"
