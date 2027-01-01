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
"""End-to-end test: a one-shot run through a real server (REQ-CLI-028).

Starts a real ``artalized_server`` process and drives it with the real ``artalized run``
command, so nothing here is a mocked fixture:

* AC-001: ``--input`` values reach the run by name, and an undeclared input is refused with
  no run created.
* AC-002: ``--no-retry`` and ``--timeout`` are recorded on the run, a failing no-retry run
  leaves exactly one run row (the retry limit itself is proven in the runner unit tests, because
  an engine-reported failure is never retried by the server), and a caller timeout shorter than the run's work ends it as a
  timeout rather than at the server's 300-second default.
* AC-003: the run appears in the run list (the list the UI shows) while it executes.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
import websockets

from artalized_pipeline.drained_process import DrainedProcess

_REPO_ROOT = Path(__file__).resolve().parents[3]
_CLI_COMMAND = [
    sys.executable,
    "-c",
    "import sys; from artalized_cli.app import main; sys.exit(main())",
]

_SKIP_REASON: str | None = None
try:
    import artalized_cli  # noqa: F401
except ImportError:  # pragma: no cover - environment without the CLI installed
    _SKIP_REASON = "the artalized CLI is not importable in this environment"

pytestmark = pytest.mark.skipif(_SKIP_REASON is not None, reason=_SKIP_REASON or "")

_ONE_SHOT = ".artalized/pipelines/oneshot.yaml"
_FAILER = ".artalized/pipelines/failer.yaml"
_SLOW = ".artalized/pipelines/slow.yaml"

_ONE_SHOT_YAML = """
pipeline:
  id: oneshot
  user_invocable: true
  inputs:
    tag:
      label: TAG
      source: external
      type: text
    sections_mode:
      label: SECTIONS_MODE
      source: external
      type: text
  nodes:
    begin:
      uuid: 7a1a2b3c-0000-0000-0000-000000000001
      type: start
      run_lane: main
    work:
      uuid: 7a1a2b3c-0000-0000-0000-000000000002
      type: script
      script: |
        sleep 4
        echo done
      input:
        upstream_output: "${nodes.begin.output}"
"""

_FAILER_YAML = """
pipeline:
  id: failer
  user_invocable: true
  nodes:
    begin:
      uuid: 7b1a2b3c-0000-0000-0000-000000000001
      type: start
      run_lane: main
    boom:
      uuid: 7b1a2b3c-0000-0000-0000-000000000002
      type: script
      script: |
        exit 3
      input:
        upstream_output: "${nodes.begin.output}"
"""

_SLOW_YAML = """
pipeline:
  id: slow
  user_invocable: true
  nodes:
    begin:
      uuid: 7c1a2b3c-0000-0000-0000-000000000001
      type: start
      run_lane: main
    wait:
      uuid: 7c1a2b3c-0000-0000-0000-000000000002
      type: script
      script: |
        sleep 120
      input:
        upstream_output: "${nodes.begin.output}"
"""


class _Server:
    def __init__(self, workspace: Path, proc: DrainedProcess, port: int) -> None:
        self.workspace = workspace
        self.proc = proc
        self.port = port
        self.db_path = workspace / ".artalized" / "state.db"

    def query(self, sql: str, parameters: tuple = ()) -> list[tuple]:
        connection = sqlite3.connect(str(self.db_path))
        try:
            return connection.execute(sql, parameters).fetchall()
        finally:
            connection.close()

    def call(self, message: dict) -> dict:
        async def _round_trip() -> dict:
            async with websockets.connect(f"ws://127.0.0.1:{self.port}") as ws:
                await ws.send(json.dumps(message))
                return json.loads(await ws.recv())

        return asyncio.run(_round_trip())

    def cli(self, *arguments: str, timeout: float = 60) -> subprocess.CompletedProcess:
        return subprocess.run(
            [*_CLI_COMMAND, *arguments],
            cwd=self.workspace,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )

    def project_id(self) -> str:
        return self.query("SELECT id FROM projects WHERE name != 'home' ORDER BY name LIMIT 1")[0][
            0
        ]

    def pipeline_id(self, config: str) -> str:
        return self.query("SELECT id FROM pipelines WHERE pipeline_config = ?", (config,))[0][0]

    def run_rows(self, config: str) -> list[tuple]:
        return self.query(
            "SELECT r.status, r.max_retries, r.timeout_seconds, r.failure_reason, "
            "r.trigger_metadata FROM runs r JOIN pipelines p ON p.id = r.pipeline_id "
            "WHERE p.pipeline_config = ? ORDER BY r.run_number",
            (config,),
        )


def _poll(predicate, timeout: float, description: str):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.2)
    raise AssertionError(f"timed out waiting for: {description}")


def _seed(workspace: Path) -> None:
    from artalized_server.projects import ProjectRegistry
    from artalized_server.registry import PipelineRegistry
    from artalized_server.run_monitor import RunMonitorStore
    from artalized_server.store import SQLiteStateStore

    db_path = workspace / ".artalized" / "state.db"
    RunMonitorStore(db_path=db_path)
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        ProjectRegistry(store).register("One Shot", str(workspace))
        registry = PipelineRegistry(store)
        for config in (_ONE_SHOT, _FAILER, _SLOW):
            registry.register(str(workspace), config)
    finally:
        store.close()


@pytest.fixture
def server(tmp_path: Path) -> Iterator[_Server]:
    workspace = tmp_path / "workspace"
    (workspace / ".artalized" / "pipelines").mkdir(parents=True)
    for config, text in ((_ONE_SHOT, _ONE_SHOT_YAML), (_FAILER, _FAILER_YAML), (_SLOW, _SLOW_YAML)):
        (workspace / config).write_text(text, encoding="utf-8")
    subprocess.run(["git", "init"], cwd=workspace, capture_output=True, check=True)
    _seed(workspace)
    proc = DrainedProcess(
        [
            sys.executable,
            "-u",
            "-m",
            "artalized_server",
            "--host",
            "127.0.0.1",
            "--no-auth",
            "--db",
            str(workspace / ".artalized" / "state.db"),
            "--config-dir",
            str(workspace),
        ],
        cwd=_REPO_ROOT,
    )
    try:
        line = proc.wait_for_line("Artalized server running on", timeout=30)
        port = int(line.strip().rsplit(":", 1)[-1])
        yield _Server(workspace, proc, port)
    finally:
        proc.stop()


def test_named_inputs_reach_the_run_and_an_undeclared_input_creates_no_run(
    server: _Server,
) -> None:
    refused = server.cli("run", "oneshot", "--detach", "--input", "tag=X", "--input", "colour=red")

    assert refused.returncode != 0
    assert "colour" in refused.stderr
    assert "tag" in refused.stderr and "sections_mode" in refused.stderr
    assert server.run_rows(_ONE_SHOT) == []

    started = server.cli(
        "run",
        "oneshot",
        "--detach",
        "--input",
        "tag=REQ-X-001",
        "--input",
        "sections_mode=parallel",
    )

    assert started.returncode == 0, started.stderr
    ((_, _, _, _, trigger_metadata),) = server.run_rows(_ONE_SHOT)
    assert json.loads(trigger_metadata) == {"tag": "REQ-X-001", "sections_mode": "parallel"}


def test_a_one_shot_run_is_in_the_run_list_while_it_executes_with_both_controls(
    server: _Server,
) -> None:
    started = server.cli(
        "run",
        "oneshot",
        "--detach",
        "--no-retry",
        "--timeout",
        "600",
        "--input",
        "tag=REQ-X-001",
        "--input",
        "sections_mode=parallel",
    )
    assert started.returncode == 0, started.stderr

    def _listed_while_running() -> dict | None:
        listing = server.call(
            {
                "type": "runs.list",
                "pipeline_id": server.pipeline_id(_ONE_SHOT),
                "project_id": server.project_id(),
            }
        )
        runs = listing.get("runs", [])
        return runs[0] if runs and runs[0]["status"] == "running" else None

    run = _poll(_listed_while_running, 10, "the run listed as running")

    assert run["max_retries"] == 0
    assert run["timeout_seconds"] == 600
    _poll(lambda: server.run_rows(_ONE_SHOT)[0][0] == "completed", 30, "the run to complete")


def test_a_failed_no_retry_run_leaves_exactly_one_run_row(server: _Server) -> None:
    outcome = server.cli("run", "failer", "--no-retry", "--timeout", "120", timeout=120)

    assert outcome.returncode != 0
    # The default backoff before a retry is seconds; wait past it so a second row would show.
    time.sleep(8)
    rows = server.run_rows(_FAILER)
    assert len(rows) == 1
    status, max_retries, timeout_seconds, _, _ = rows[0]
    assert (status, max_retries, timeout_seconds) == ("failed", 0, 120)


def test_the_callers_timeout_ends_a_run_long_before_the_server_default(server: _Server) -> None:
    started = time.monotonic()

    outcome = server.cli("run", "slow", "--no-retry", "--timeout", "3", timeout=120)

    assert outcome.returncode != 0
    assert time.monotonic() - started < 100
    ((status, _, timeout_seconds, failure_reason, _),) = server.run_rows(_SLOW)
    assert status == "failed"
    assert timeout_seconds == 3
    assert "timed out" in failure_reason.lower()
