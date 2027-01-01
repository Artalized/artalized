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

"""REQ-PIPELINE-121 AC-005: the engine ends an agent process that idles after its result.

An assistant stub that prints its terminal `result` event and then idles stands in for
the claude CLI process that stays alive after writing its final message.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sqlite3
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.output_schema import OutputField
from artalized_pipeline.runner import (
    AGENT_STALL_GRACE_ENV_VAR,
    DEFAULT_AGENT_STALL_GRACE_SECONDS,
    NodeExecutionError,
    _missing_required_outputs,
    _stream_agent_json,
    agent_stall_grace_seconds,
)
from artalized_pipeline.sandbox import SandboxPolicy
from artalized_pipeline.state import SQLiteStateStore
from tests._helpers import is_running as _is_running

_STALL_GRACE_SECONDS = "0.5"
# Ending the process before the default grace period has even elapsed shows the configured one was
# used. A tighter bound measures the load of the machine: 19.9 s was observed on a saturated one.
_ENGINE_ENDS_PROCESS_WITHIN_SECONDS = DEFAULT_AGENT_STALL_GRACE_SECONDS


def _idling_assistant(tmp_path: Path) -> list[str]:
    """An assistant stub that emits its result, then idles."""
    result = json.dumps({"type": "result", "result": "all done", "is_error": False})
    script = tmp_path / "idling_assistant.sh"
    script.write_text(
        f"printf '%s\\n' '{result}'\nsleep 300\n",
        encoding="utf-8",
    )
    return ["/bin/sh", str(script)]


def _assistant_that_leaves_a_command_running(tmp_path: Path, pid_file: Path) -> list[str]:
    """An assistant stub with a background command in its own session, ending on a login error."""
    result = json.dumps(
        {"type": "result", "result": "Not logged in - Please run /login", "is_error": True}
    )
    script = tmp_path / "leaving_assistant.sh"
    script.write_text(
        f"setsid sleep 300 >/dev/null 2>&1 &\necho $! > '{pid_file}'\n"
        f"printf '%s\\n' '{result}'\nsleep 300\n",
        encoding="utf-8",
    )
    return ["/bin/sh", str(script)]


def _node_run(tmp_path: Path) -> tuple[Path, str, str]:
    store = IdentityStore(tmp_path / "state.db")
    branch = store.create_branch("pipe-A", "main")
    run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
    store.transition_run(run["id"], RunStatus.RUNNING)
    node_run = store.create_node_run(run["id"], node_id="n1")
    return store._db_path, node_run["id"], run["id"]


def _stream(tmp_path: Path, missing_outputs: list[str], command: list[str] | None = None):
    db_path, node_run_id, run_id = _node_run(tmp_path)
    return asyncio.run(
        _stream_agent_json(
            command or _idling_assistant(tmp_path),
            policy=SandboxPolicy.for_execution(
                tmp_path, home_dir=tmp_path / "home", env={"PATH": "/usr/bin:/bin"}
            ),
            run_id=run_id,
            node_run_id=node_run_id,
            node_id="n1",
            registry=None,
            chunk_sink=None,
            workspace_root=tmp_path,
            db_path=db_path,
            missing_outputs_probe=lambda: missing_outputs,
        )
    )


@pytest.fixture(autouse=True)
def short_stall_grace(monkeypatch):
    monkeypatch.setenv(AGENT_STALL_GRACE_ENV_VAR, _STALL_GRACE_SECONDS)


def test_a_stalled_process_whose_outputs_were_all_written_completes_the_node(tmp_path):
    started = time.monotonic()

    returncode, _stdout, _stderr, _session, final_result, _usage = _stream(tmp_path, [])

    # The stub idles for 300 seconds: returning at all means the engine ended it.
    assert time.monotonic() - started < _ENGINE_ENDS_PROCESS_WITHIN_SECONDS
    assert returncode == 0
    assert final_result == "all done"


def test_a_stalled_process_with_a_missing_output_fails_the_node_naming_the_stall(tmp_path):
    started = time.monotonic()
    with pytest.raises(NodeExecutionError) as excinfo:
        _stream(tmp_path, ["summary"])
    # The stub idles for 300 seconds: returning at all means the engine ended it.
    assert time.monotonic() - started < _ENGINE_ENDS_PROCESS_WITHIN_SECONDS

    message = str(excinfo.value)
    assert "stalled" in message
    assert "summary" in message


def test_an_unconfined_stalled_agent_takes_its_background_commands_with_it(tmp_path, monkeypatch):
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    pid_file = tmp_path / "background.pid"

    with pytest.raises(NodeExecutionError) as excinfo:
        _stream(tmp_path, ["summary"], _assistant_that_leaves_a_command_running(tmp_path, pid_file))

    background_pid = int(pid_file.read_text())
    survived = _is_running(background_pid)
    if survived:
        os.kill(background_pid, signal.SIGKILL)
    assert not survived
    # The failure names what the agent reported, not only that it stalled.
    assert "Not logged in" in str(excinfo.value)


def _stall_terminated_at(tmp_path: Path, node_run_id: str) -> str | None:
    conn = sqlite3.connect(str(tmp_path / "state.db"))
    try:
        return conn.execute(
            "SELECT stall_terminated_at FROM node_runs WHERE id = ?", (node_run_id,)
        ).fetchone()[0]
    finally:
        conn.close()


def test_the_node_execution_record_shows_when_the_engine_ended_the_stalled_process(tmp_path):
    _stream(tmp_path, [])

    conn = sqlite3.connect(str(tmp_path / "state.db"))
    node_run_id = conn.execute("SELECT id FROM node_runs").fetchone()[0]
    conn.close()
    assert _stall_terminated_at(tmp_path, node_run_id) is not None


class TestStallGraceConfiguration:
    def test_the_default_is_sixty_seconds(self, monkeypatch):
        monkeypatch.delenv(AGENT_STALL_GRACE_ENV_VAR)

        assert agent_stall_grace_seconds() == DEFAULT_AGENT_STALL_GRACE_SECONDS == 60.0

    def test_the_environment_variable_sets_the_period(self, monkeypatch):
        monkeypatch.setenv(AGENT_STALL_GRACE_ENV_VAR, "12.5")

        assert agent_stall_grace_seconds() == 12.5

    def test_zero_disables_the_watchdog(self, monkeypatch):
        monkeypatch.setenv(AGENT_STALL_GRACE_ENV_VAR, "0")

        assert agent_stall_grace_seconds() is None

    def test_an_unparseable_value_falls_back_to_the_default(self, monkeypatch):
        monkeypatch.setenv(AGENT_STALL_GRACE_ENV_VAR, "soon")

        assert agent_stall_grace_seconds() == DEFAULT_AGENT_STALL_GRACE_SECONDS


class TestMissingRequiredOutputs:
    def _node(self):
        return SimpleNamespace(
            output_delivery=None,
            contract=None,
            output_schema={
                "summary": OutputField(type="string", required=True),
                "notes": OutputField(type="string", required=False),
            },
        )

    def test_reports_a_required_output_the_agent_has_not_written(self, tmp_path):
        db_path = tmp_path / "state.db"
        SQLiteStateStore(db_path)

        missing = _missing_required_outputs(
            self._node(), tmp_path, db_path, "run-1", "nodes.n1.output"
        )

        assert missing == ["summary"]

    def test_reports_nothing_once_every_required_output_is_written(self, tmp_path):
        db_path = tmp_path / "state.db"
        SQLiteStateStore(db_path).set_variables(
            "run-1", "nodes.n1.output", [("summary", "done", "string")]
        )

        missing = _missing_required_outputs(
            self._node(), tmp_path, db_path, "run-1", "nodes.n1.output"
        )

        assert missing == []


class TestLimitsAreDocumented:
    """REQ-PIPELINE-121 AC-006: the limits sit beside the other pipeline limits."""

    _DOC = Path(__file__).resolve().parents[2] / "doc" / "configuration.md"

    def test_the_stall_grace_period_and_its_default_are_in_the_extension_sandbox_limits(self):
        text = self._DOC.read_text(encoding="utf-8")
        sandbox_section = text.split("## Extension sandbox", 1)[1]

        assert f"`{AGENT_STALL_GRACE_ENV_VAR}` | `60`" in sandbox_section
