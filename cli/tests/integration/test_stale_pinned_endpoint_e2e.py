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

"""REQ-BUG-015: a SIGKILLed pinned server does not strand the CLI, with real processes.

A killed pinned server cannot withdraw its pin, so the registered-service record keeps an
``endpoint_port`` nothing answers on. The CLI must notice that and use the registered
service's own ``port`` instead. Both servers here are real subprocesses of the server's
interpreter; the CLI half is the real discovery and ``load_config`` chain.
"""

import importlib.util
import json
import os
import socket
import sys
import time
import urllib.request
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

from artalized_cli.config import load_config
from artalized_cli.dev_server_discovery import discover_registered_service_url
from artalized_pipeline.drained_process import DrainedProcess

_REPO_ROOT = Path(__file__).resolve().parents[3]
_HARNESS_ENVIRONMENT_VARIABLES = ("ARTALIZED_SANDBOX", "ARTALIZED_PACK_SOURCE", "PYTHONPATH")
_STARTUP_TIMEOUT_SECONDS = 30
_PIN_KEYS = ("pinned_workspace", "endpoint_port", "endpoint_pid")


def _server_python() -> str:
    server_python = _REPO_ROOT / "server" / ".venv" / "bin" / "python"
    if server_python.exists():
        return str(server_python)
    if importlib.util.find_spec("artalized_server") is not None:
        return sys.executable
    pytest.skip("no server interpreter: run `cd server && uv sync` to create server/.venv")


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@contextmanager
def _server_process(
    arguments: list[str], cwd: Path, environment: dict[str, str]
) -> Iterator[tuple[DrainedProcess, int]]:
    """Run ``artalized_server`` and yield it with the port its startup banner reports."""
    proc = DrainedProcess(
        [
            _server_python(),
            "-u",
            "-m",
            "artalized_server",
            "--host",
            "127.0.0.1",
            "--no-auth",
            "--artalized-root",
            str(_REPO_ROOT),
            *arguments,
        ],
        cwd=cwd,
        env=environment,
    )
    try:
        line = proc.wait_for_line("Artalized server running on", timeout=_STARTUP_TIMEOUT_SECONDS)
        port = int(line.strip().rsplit(":", 1)[-1])
        yield proc, port
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)


def _wait_for_pin(record_path: Path, pid: int) -> dict:
    deadline = time.monotonic() + 15
    record: dict = {}
    while time.monotonic() < deadline:
        record = json.loads(record_path.read_text())
        if record.get("endpoint_pid") == pid:
            return record
        time.sleep(0.1)
    raise AssertionError(f"pid {pid} never published its pin: {record}")


def test_a_sigkilled_pinned_server_does_not_strand_the_cli(tmp_path: Path) -> None:
    _server_python()
    environment = {
        name: value
        for name, value in os.environ.items()
        if name not in _HARNESS_ENVIRONMENT_VARIABLES
    }
    home = tmp_path / "home"
    record_path = home / ".artalized" / "registered-service.json"
    record_path.parent.mkdir(parents=True)
    environment["HOME"] = str(home)
    registered_port = _free_port()
    record_path.write_text(
        json.dumps({"port": registered_port, "state_db_path": str(tmp_path / "svc.db")})
    )
    anchorless_directory = tmp_path / "anchorless"
    anchorless_directory.mkdir()
    pinned_workspace = tmp_path / "pinned-ws"
    (pinned_workspace / ".git").mkdir(parents=True)
    (pinned_workspace / ".git" / "HEAD").touch()

    # The registered service starts first: an unpinned start clears any published pin.
    with _server_process([], anchorless_directory, environment) as (_registered, reported_port):
        assert reported_port == registered_port
        with _server_process(
            ["--port", "0", "--config-dir", str(pinned_workspace)],
            anchorless_directory,
            environment,
        ) as (pinned, pinned_port):
            _wait_for_pin(record_path, pinned.pid)
            registered_url = f"ws://127.0.0.1:{registered_port}"

            assert discover_registered_service_url(record_path) == f"ws://127.0.0.1:{pinned_port}"

            pinned.kill()
            pinned.wait(timeout=10)

            record = json.loads(record_path.read_text())
            assert record["endpoint_port"] == pinned_port
            assert record["endpoint_pid"] == pinned.pid
            assert discover_registered_service_url(record_path) == registered_url

            config = load_config(
                tmp_path / "absent.toml",
                start=anchorless_directory,
                registered_service_config_path=record_path,
            )
            assert config.server_url == registered_url
            assert config.workspace_path != str(pinned_workspace.resolve())

            with urllib.request.urlopen(
                f"http://127.0.0.1:{registered_port}/api", timeout=10
            ) as response:
                assert response.status == 200
