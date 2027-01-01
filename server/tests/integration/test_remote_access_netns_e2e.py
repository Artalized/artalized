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

"""AC-001 end-to-end verification via a local network-namespace tunnel substitute
(REQ-PLATFORM-045, TC-001).

AC-001 asks for the documented remote-access procedure to be "verified end to end
against a real remote device." A real second physical device and a real
Cloudflare Tunnel/Tailscale session are both unobtainable in an automated agent
session: the former is not available to this test runner, and the latter would
register a hostname or mesh identity on a real third-party service, which this
repository's external-resources rule forbids outright.

This test reproduces the closest honest local substitute instead: two Linux
network namespaces joined by a veth pair stand in for "a second device" (a
genuinely separate network identity, not the same process or the same loopback
interface), and a real asyncio TCP byte-forwarding proxy running in the
server-side namespace reproduces exactly what a tunnel daemon does on the server
side -- accept on an externally-reachable address, forward to the server's
loopback bind -- so the server's own socket peer address is `127.0.0.1`
regardless of where the client actually is. The unmodified server, started
exactly as the documented procedure (`doc/remote-access.md`) requires, then
answers three cases over that real network hop: unauthenticated, authenticated
as a non-owner subject, and authenticated as the configured owner subject.

Nothing created by this test is reachable from outside this machine -- the veth
link only connects the two namespaces to each other, and everything is torn
down in the fixture's `finally` block regardless of test outcome.

The test is opt-in: it runs a server as root through `sudo`, whose output
directories under pytest's base temp pytest cannot remove afterwards, so it is
skipped unless `ARTALIZED_RUN_NETNS_E2E=1` is set. Even then it skips when this
host cannot create network namespaces without a password prompt (no
passwordless `sudo`, not Linux, or the `ip` binary is unavailable) -- see
`_netns_available()`.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest

from artalized_pipeline.drained_process import DrainedProcess
from tests.environment_isolation import isolated_environment_prefix

_SERVER_DIR = Path(__file__).resolve().parents[2]
_REPO_ROOT = _SERVER_DIR.parent
_PYTHON = sys.executable

_SERVER_PORT = 18765
_PROXY_PORT = 18766
_SERVER_NS_ADDR = "10.201.45.1"
_CLIENT_NS_ADDR = "10.201.45.2"
_SUBNET_PREFIX = 30

_OWNER_TOKEN = "req045-owner-token"
_OWNER_SUB = "req045-owner-sub"
_ADDON_TOKEN = "req045-addon-token"
_ADDON_SUB = "req045-addon-sub"

_PROXY_SCRIPT = """\
import asyncio, sys

listen_host, listen_port, target_host, target_port = (
    sys.argv[1], int(sys.argv[2]), sys.argv[3], int(sys.argv[4])
)


async def _pipe(reader, writer):
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            writer.write(data)
            await writer.drain()
    finally:
        writer.close()


async def _handle(client_reader, client_writer):
    server_reader, server_writer = await asyncio.open_connection(target_host, target_port)
    await asyncio.gather(
        _pipe(client_reader, server_writer),
        _pipe(server_reader, client_writer),
    )


async def _main():
    server = await asyncio.start_server(_handle, listen_host, listen_port)
    print("PROXY_READY", flush=True)
    async with server:
        await server.serve_forever()


asyncio.run(_main())
"""

_CLIENT_SCRIPT = """\
import asyncio, json, sys
import websockets


async def _send_recv(ws, message):
    await ws.send(json.dumps(message))
    return json.loads(await ws.recv())


async def _main():
    uri, owner_token, addon_token = sys.argv[1], sys.argv[2], sys.argv[3]
    results = {}

    async with websockets.connect(uri) as ws:
        results["case_a"] = await _send_recv(ws, {"type": "auth"})

    async with websockets.connect(uri) as ws:
        results["case_b_auth"] = await _send_recv(
            ws, {"type": "auth", "id_token": addon_token}
        )
        results["case_b"] = await _send_recv(
            ws, {"type": "register_pipeline", "workspace": "/ws"}
        )

    async with websockets.connect(uri) as ws:
        results["case_c_auth"] = await _send_recv(
            ws, {"type": "auth", "id_token": owner_token}
        )
        results["case_c"] = await _send_recv(
            ws, {"type": "register_pipeline", "workspace": "/ws"}
        )

    print(json.dumps(results), flush=True)


asyncio.run(_main())
"""


def _netns_available() -> bool:
    """True when this host can create network namespaces without a prompt."""
    if sys.platform != "linux":
        return False
    if shutil.which("ip") is None:
        return False
    try:
        result = subprocess.run(["sudo", "-n", "true"], capture_output=True, timeout=5, check=False)
    except (OSError, subprocess.TimeoutExpired):
        return False
    return result.returncode == 0


OPT_IN_ENV_VAR = "ARTALIZED_RUN_NETNS_E2E"

_SKIP_REASON: str | None = None
if os.environ.get(OPT_IN_ENV_VAR) != "1":
    _SKIP_REASON = (
        "opt-in test: it runs a server as root through sudo and leaves root-owned "
        f"directories under the pytest base temp; set {OPT_IN_ENV_VAR}=1 to run it"
    )
elif not _netns_available():
    _SKIP_REASON = (
        "passwordless sudo and Linux network namespaces are required to build "
        "the tunnel substitute (see module docstring); neither is guaranteed "
        "outside a developer machine with NOPASSWD sudo configured"
    )

pytestmark = pytest.mark.skipif(_SKIP_REASON is not None, reason=_SKIP_REASON or "")


def _sudo(*args: str, timeout: float = 15) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["sudo", "-n", *args], capture_output=True, text=True, timeout=timeout, check=False
    )


@dataclass
class _TunnelSubstitute:
    """The live topology: server + forwarding proxy reachable via the tunnel address.

    `ns_client` and `client_script_path` let the caller run the actual
    verification client as a subprocess inside the client namespace -- a
    Python coroutine in the pytest process cannot reach the tunnel address
    directly, since the pytest process itself lives in the host's default
    namespace, not `ns_client`.
    """

    tunnel_url: str
    ns_client: str
    client_script_path: Path


@pytest.fixture
def tunnel_substitute(tmp_path: Path) -> Iterator[_TunnelSubstitute]:
    """Build the two-namespace/veth/proxy topology, yield it, then tear it all down.

    Teardown always runs (`finally`), so a failing assertion never leaves a
    namespace, veth pair, or process behind.
    """
    suffix = uuid.uuid4().hex[:6]
    ns_server = f"rp045s{suffix}"
    ns_client = f"rp045c{suffix}"
    veth_server = f"rp045vs{suffix}"
    veth_client = f"rp045vc{suffix}"

    identities_path = tmp_path / "identities.json"
    identities_path.write_text(
        json.dumps(
            {
                "identities": [
                    {"token": _OWNER_TOKEN, "sub": _OWNER_SUB, "email": "owner@example.com"},
                    {"token": _ADDON_TOKEN, "sub": _ADDON_SUB, "email": "addon@example.com"},
                ]
            }
        )
    )
    proxy_script_path = tmp_path / "proxy.py"
    proxy_script_path.write_text(_PROXY_SCRIPT)
    client_script_path = tmp_path / "client.py"
    client_script_path.write_text(_CLIENT_SCRIPT)
    server_config_dir = tmp_path / "server-config-none"
    isolated_home = tmp_path / "isolated-home"
    isolated_home.mkdir()

    server_proc: DrainedProcess | None = None
    proxy_proc: DrainedProcess | None = None
    try:
        for cmd in (
            ("ip", "netns", "add", ns_server),
            ("ip", "netns", "add", ns_client),
            ("ip", "link", "add", veth_server, "type", "veth", "peer", "name", veth_client),
            ("ip", "link", "set", veth_server, "netns", ns_server),
            ("ip", "link", "set", veth_client, "netns", ns_client),
        ):
            result = _sudo(*cmd)
            assert result.returncode == 0, f"{cmd}: {result.stderr}"
        for ns, veth, addr in (
            (ns_server, veth_server, _SERVER_NS_ADDR),
            (ns_client, veth_client, _CLIENT_NS_ADDR),
        ):
            for cmd in (
                (
                    "ip",
                    "netns",
                    "exec",
                    ns,
                    "ip",
                    "addr",
                    "add",
                    f"{addr}/{_SUBNET_PREFIX}",
                    "dev",
                    veth,
                ),
                ("ip", "netns", "exec", ns, "ip", "link", "set", veth, "up"),
                ("ip", "netns", "exec", ns, "ip", "link", "set", "lo", "up"),
            ):
                result = _sudo(*cmd)
                assert result.returncode == 0, f"{cmd}: {result.stderr}"

        # Real server, unmodified, bound loopback-only exactly as the
        # documented procedure requires -- the same flags TC-004 verifies.
        server_proc = DrainedProcess(
            [
                "sudo",
                "-n",
                "ip",
                "netns",
                "exec",
                ns_server,
                *isolated_environment_prefix(isolated_home),
                _PYTHON,
                "-u",
                "-m",
                "artalized_server",
                "--host",
                "127.0.0.1",
                "--port",
                str(_SERVER_PORT),
                "--remote-access",
                "--auth",
                "--owner-subject",
                _OWNER_SUB,
                "--dev-identities",
                str(identities_path),
                "--config-dir",
                str(server_config_dir),
            ],
            cwd=_REPO_ROOT,
        )
        server_proc.wait_for_line("Artalized server running on", timeout=15)

        # Forwarding proxy in the server namespace: accepts on the
        # veth (externally-reachable-from-the-client-namespace) address and
        # forwards to the server's loopback bind, exactly what a tunnel
        # daemon does on the server side of a real tunnel.
        proxy_proc = DrainedProcess(
            [
                "sudo",
                "-n",
                "ip",
                "netns",
                "exec",
                ns_server,
                _PYTHON,
                "-u",
                str(proxy_script_path),
                _SERVER_NS_ADDR,
                str(_PROXY_PORT),
                "127.0.0.1",
                str(_SERVER_PORT),
            ],
        )
        proxy_proc.wait_for_line("PROXY_READY", timeout=10)

        tunnel_url = f"ws://{_SERVER_NS_ADDR}:{_PROXY_PORT}"
        yield _TunnelSubstitute(
            tunnel_url=tunnel_url,
            ns_client=ns_client,
            client_script_path=client_script_path,
        )
    finally:
        for proc in (server_proc, proxy_proc):
            if proc is not None:
                proc.stop(timeout=5)
        for ns in (ns_server, ns_client):
            _sudo("ip", "netns", "del", ns)


def test_tunnelled_remote_client_reaches_the_server_end_to_end(
    tunnel_substitute: _TunnelSubstitute,
) -> None:
    """AC-001: the documented procedure, exercised over a real network hop.

    Runs the same three cases TC-002 exercises at the unit level, but now over
    the full simulated path: remote client (separate netns) -> network hop
    (veth) -> tunnel proxy (server netns) -> loopback forward -> server. The
    client itself must run as a subprocess inside `ns_client` -- the pytest
    process lives in the host's default namespace, which has no route to the
    tunnel address, exactly as a genuinely separate device would need its own
    route to a published tunnel hostname.
    """
    result = subprocess.run(
        [
            "sudo",
            "-n",
            "ip",
            "netns",
            "exec",
            tunnel_substitute.ns_client,
            _PYTHON,
            str(tunnel_substitute.client_script_path),
            tunnel_substitute.tunnel_url,
            _OWNER_TOKEN,
            _ADDON_TOKEN,
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, f"client subprocess failed: {result.stderr}"
    results = json.loads(result.stdout.strip().splitlines()[-1])

    # Case (a): no id_token -- no implicit trust from arriving on loopback
    # via the forward.
    assert results["case_a"]["type"] == "auth_error"
    assert "id_token" in results["case_a"]["error"]

    # Case (b): authenticated as a non-owner subject -- registration refused.
    assert results["case_b_auth"]["type"] == "auth_ok"
    assert results["case_b"]["type"] == "error"
    assert results["case_b"]["code"] == "not_authorized"

    # Case (c): authenticated as the configured owner subject -- registration
    # succeeds.
    assert results["case_c_auth"]["type"] == "auth_ok"
    assert results["case_c"]["type"] == "pipeline_registered"
    assert "pipeline_id" in results["case_c"]
