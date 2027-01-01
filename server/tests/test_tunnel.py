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

import asyncio
import json
import logging
import os
import sys
from pathlib import Path

import pytest

from artalized_server.tunnel import (
    CloudflaredTunnel,
    TunnelStatus,
    build_cloudflared_argv,
)

_FAKE = Path(__file__).resolve().parents[2] / "demo" / "scripts" / "fake_cloudflared.py"


@pytest.fixture
def fake_binary(tmp_path, monkeypatch):
    state_dir = tmp_path / "state"
    monkeypatch.setenv("FAKE_CLOUDFLARED_STATE_DIR", str(state_dir))
    wrapper = tmp_path / "cloudflared"
    wrapper.write_text(f'#!/bin/sh\nexec {sys.executable} {_FAKE} "$@"\n')
    wrapper.chmod(0o755)
    return wrapper, state_dir


def _alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def test_argv_quick():
    argv = build_cloudflared_argv(Path("/bin/cf"), 9000, name=None, quick=True)
    assert argv == ["/bin/cf", "tunnel", "--no-autoupdate", "--url", "http://127.0.0.1:9000"]


def test_argv_named_with_credentials():
    argv = build_cloudflared_argv(
        Path("/bin/cf"), 9000, name="n", quick=False, credentials_file=Path("/c.json")
    )
    assert argv == [
        "/bin/cf",
        "tunnel",
        "--no-autoupdate",
        "run",
        "--url",
        "http://127.0.0.1:9000",
        "--credentials-file",
        "/c.json",
        "n",
    ]


async def test_quick_ready_and_teardown(fake_binary, monkeypatch):
    binary, state_dir = fake_binary
    monkeypatch.setenv("FAKE_CLOUDFLARED_SLUG", "abc")
    tunnel = CloudflaredTunnel(binary, 9000, name=None, hostname=None, quick=True)
    await tunnel.start()
    state = await tunnel.wait_ready(10)
    assert state.status is TunnelStatus.UP
    assert state.url == "wss://abc.trycloudflare.com"
    argv = json.loads((state_dir / "argv.json").read_text())
    assert argv[:2] == ["tunnel", "--no-autoupdate"]
    assert "http://127.0.0.1:9000" in argv
    pid = int((state_dir / "pid").read_text())
    await tunnel.stop()
    assert tunnel.state().status is TunnelStatus.STOPPED
    assert not _alive(pid)


async def test_named_ready_uses_configured_hostname(fake_binary):
    binary, _ = fake_binary
    tunnel = CloudflaredTunnel(binary, 9000, name="n", hostname="art.example.com", quick=False)
    await tunnel.start()
    state = await tunnel.wait_ready(10)
    assert state.url == "wss://art.example.com"
    await tunnel.stop()


async def test_crash_is_reported_and_restarted(fake_binary, monkeypatch, caplog):
    binary, state_dir = fake_binary
    monkeypatch.setenv("FAKE_CLOUDFLARED_EXIT_AFTER", "0.5")
    caplog.set_level(logging.WARNING, logger="artalized_server.tunnel")
    tunnel = CloudflaredTunnel(
        binary, 9000, name="n", hostname="h.example.com", quick=False, backoff_initial=0.1
    )
    await tunnel.start()
    await tunnel.wait_ready(10)
    saw_down = False
    for _ in range(100):
        if tunnel.state().status is TunnelStatus.DOWN:
            saw_down = True
        starts = (state_dir / "starts.log").read_text().splitlines()
        if saw_down and len(starts) >= 2:
            break
        await asyncio.sleep(0.1)
    await tunnel.stop()
    assert saw_down
    assert len(starts) >= 2
    assert any("exited unexpectedly" in record.getMessage() for record in caplog.records)


async def test_stop_during_backoff_does_not_respawn(fake_binary, monkeypatch):
    binary, state_dir = fake_binary
    monkeypatch.setenv("FAKE_CLOUDFLARED_EXIT_AFTER", "0.3")
    tunnel = CloudflaredTunnel(
        binary,
        9000,
        name="n",
        hostname="h.example.com",
        quick=False,
        backoff_initial=5.0,
        backoff_max=5.0,
    )
    await tunnel.start()
    for _ in range(100):
        if tunnel.state().status is TunnelStatus.DOWN:
            break
        await asyncio.sleep(0.1)
    await tunnel.stop()
    await asyncio.sleep(0.3)
    assert len((state_dir / "starts.log").read_text().splitlines()) == 1
    assert tunnel.state().status is TunnelStatus.STOPPED
