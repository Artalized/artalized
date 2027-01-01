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
"""REQ-BUG-015: a pinned server's published endpoint lifecycle, with real server processes.

A real workspace-pinned server publishes its endpoint into the registered-service record on
start and withdraws it on graceful shutdown -- but only while the record still names its own
pid and port, so a pin published since by another pinned server survives.
"""

from __future__ import annotations

import json
import signal
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

from artalized_pipeline.drained_process import DrainedProcess

_SERVER_DIR = Path(__file__).resolve().parents[2]
_REPO_ROOT = _SERVER_DIR.parent
_PIN_KEYS = ("pinned_workspace", "endpoint_port", "endpoint_pid")


def _workspace(root: Path) -> Path:
    (root / ".git").mkdir(parents=True)
    (root / ".git" / "HEAD").touch()
    return root


@pytest.fixture
def home(isolated_environment_snapshot: dict[str, str]) -> Path:
    home_directory = Path(isolated_environment_snapshot["HOME"])
    record = home_directory / ".artalized" / "registered-service.json"
    record.parent.mkdir(parents=True)
    record.write_text(json.dumps({"port": 8765, "state_db_path": str(home_directory / "svc.db")}))
    return home_directory


def _read_record(home: Path) -> dict:
    return json.loads((home / ".artalized" / "registered-service.json").read_text())


@contextmanager
def _pinned_server(
    workspace: Path, environment: dict[str, str]
) -> Iterator[tuple[DrainedProcess, int]]:
    proc = DrainedProcess(
        [
            sys.executable,
            "-u",
            "-m",
            "artalized_server",
            "--host",
            "127.0.0.1",
            "--no-auth",
            "--port",
            "0",
            "--artalized-root",
            str(_REPO_ROOT),
            "--config-dir",
            str(workspace),
        ],
        cwd=_SERVER_DIR,
        env=environment,
    )
    try:
        line = proc.wait_for_line("Artalized server running on", timeout=30)
        port = int(line.strip().rsplit(":", 1)[-1])
        yield proc, port
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)


def _wait_for_pin(home: Path, pid: int) -> dict:
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        record = _read_record(home)
        if record.get("endpoint_pid") == pid:
            return record
        time.sleep(0.1)
    raise AssertionError(f"pid {pid} never published its pin: {_read_record(home)}")


def _stop_gracefully(proc: DrainedProcess) -> None:
    proc.send_signal(signal.SIGTERM)
    proc.wait(timeout=15)


def test_a_pinned_server_publishes_its_pid_and_withdraws_its_pin_on_sigterm(
    tmp_path: Path, home: Path, isolated_environment_snapshot: dict[str, str]
) -> None:
    workspace = _workspace(tmp_path / "ws")

    with _pinned_server(workspace, isolated_environment_snapshot) as (proc, port):
        record = _wait_for_pin(home, proc.pid)
        assert record["pinned_workspace"] == str(workspace.resolve())
        assert record["endpoint_port"] == port

        _stop_gracefully(proc)

    record = _read_record(home)
    assert not any(key in record for key in _PIN_KEYS)
    assert record["port"] == 8765
    assert record["state_db_path"] == str(home / "svc.db")


def test_stopping_an_older_pinned_server_leaves_the_newer_pin_alone(
    tmp_path: Path, home: Path, isolated_environment_snapshot: dict[str, str]
) -> None:
    workspace_a = _workspace(tmp_path / "ws-a")
    workspace_b = _workspace(tmp_path / "ws-b")

    with _pinned_server(workspace_a, isolated_environment_snapshot) as (proc_a, _port_a):
        _wait_for_pin(home, proc_a.pid)
        with _pinned_server(workspace_b, isolated_environment_snapshot) as (proc_b, port_b):
            _wait_for_pin(home, proc_b.pid)

            _stop_gracefully(proc_a)

            record = _read_record(home)
            assert record["endpoint_pid"] == proc_b.pid
            assert record["endpoint_port"] == port_b
            assert record["pinned_workspace"] == str(workspace_b.resolve())

            _stop_gracefully(proc_b)

    assert not any(key in _read_record(home) for key in _PIN_KEYS)
