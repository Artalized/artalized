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

"""REQ-BUG-034: an agent call the engine ends records the usage its agent reported.

A scripted assistant stands in for the claude CLI: it reports usage for two turns on
its output stream and then hangs. The engine ends it (wall clock) or is itself
signalled the way the server signals it (SIGTERM on a cancel or a run timeout), and
the state database must hold one partial ledger row with the summed figures and the
cause, never a null usage.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

from artalized_pipeline import memory_control_group
from artalized_pipeline.ended_agent_calls import (
    engine_signal_cause,
    record_usage_of_live_agent_calls,
)
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.runner import (
    SandboxLimitExceeded,
    _stream_agent_json,
    _usage_recorded_when_the_call_is_ended,
)
from artalized_pipeline.sandbox import SandboxLimits, SandboxPolicy

_TURN_ONE = {"input_tokens": 10, "output_tokens": 20, "cache_creation": 30, "cache_read": 40}
_TURN_TWO = {"input_tokens": 1, "output_tokens": 2, "cache_creation": 3, "cache_read": 4}
_SUMMED_TOKENS = {
    "usage_input_tokens": 11,
    "usage_output_tokens": 22,
    "usage_cache_creation_tokens": 33,
    "usage_cache_read_tokens": 44,
    "usage_thinking_tokens": 0,
}
_ZERO_TOKENS = dict.fromkeys(_SUMMED_TOKENS, 0)
_WORKER_WAITS_FOR_AGENT_SECONDS = 30.0
_WORKER_EXITS_WITHIN_SECONDS = 15.0


def _turn_events(message_id: str, figures: dict[str, int]) -> list[dict]:
    """The events one message produces with partial messages on: start, final delta, snapshot."""
    usage = {
        "input_tokens": figures["input_tokens"],
        "output_tokens": figures["output_tokens"],
        "cache_creation_input_tokens": figures["cache_creation"],
        "cache_read_input_tokens": figures["cache_read"],
    }
    return [
        {
            "type": "stream_event",
            "event": {"type": "message_start", "message": {"id": message_id}},
        },
        {"type": "stream_event", "event": {"type": "message_delta", "usage": usage}},
        {
            "type": "assistant",
            "message": {
                "id": message_id,
                "model": "claude-test",
                "usage": {**usage, "output_tokens": 1},
                "content": [{"type": "text", "text": "working"}],
            },
        },
    ]


def scripted_agent(
    tmp_path: Path, events: list[dict], *, ready_file: Path | None = None
) -> list[str]:
    """An assistant stub that prints ``events`` and then hangs (never prints a result)."""
    lines = [f"printf '%s\\n' '{json.dumps(event)}'" for event in events]
    if ready_file is not None:
        lines += ["sleep 1", f"touch '{ready_file}'"]
    lines.append("sleep 300")
    script = tmp_path / "scripted_agent.sh"
    script.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return ["/bin/sh", str(script)]


def _exiting_agent(tmp_path: Path, events: list[dict], exit_code: int) -> list[str]:
    lines = [f"printf '%s\\n' '{json.dumps(event)}'" for event in events]
    lines.append(f"exit {exit_code}")
    script = tmp_path / "exiting_agent.sh"
    script.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return ["/bin/sh", str(script)]


def _two_reported_turns() -> list[dict]:
    return [*_turn_events("msg_1", _TURN_ONE), *_turn_events("msg_2", _TURN_TWO)]


def _node_run(tmp_path: Path) -> tuple[IdentityStore, str, str]:
    store = IdentityStore(tmp_path / "state.db")
    branch = store.create_branch("pipe-A", "main")
    run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
    store.transition_run(run["id"], RunStatus.RUNNING)
    node_run = store.create_node_run(run["id"], node_id="execute_task")
    return store, run["id"], node_run["id"]


def _policy(
    tmp_path: Path, *, wall_clock_seconds: float = 3600.0, memory_bytes: int | None = None
) -> SandboxPolicy:
    return SandboxPolicy.for_execution(
        tmp_path,
        home_dir=tmp_path / "home",
        env={"PATH": "/usr/bin:/bin"},
        limits=SandboxLimits(wall_clock_seconds=wall_clock_seconds, memory_bytes=memory_bytes),
    )


def _end_by_wall_clock(tmp_path: Path, cmd: list[str]) -> tuple[IdentityStore, str, str]:
    store, run_id, node_run_id = _node_run(tmp_path)
    with pytest.raises(SandboxLimitExceeded):
        asyncio.run(
            _stream_agent_json(
                cmd,
                policy=_policy(tmp_path, wall_clock_seconds=3.0),
                run_id=run_id,
                node_run_id=node_run_id,
                node_id="execute_task",
                registry=None,
                chunk_sink=None,
                workspace_root=tmp_path,
                db_path=store._db_path,
            )
        )
    return store, run_id, node_run_id


def _only_ledger_row(store: IdentityStore, run_id: str) -> dict:
    rows = store.list_invocation_usage(run_id)
    assert len(rows) == 1, f"expected exactly one ledger row, found {len(rows)}"
    return rows[0]


def _assert_partial_row(row: dict, cause: str, tokens: dict[str, int]) -> None:
    assert row["usage_partial"] == 1
    assert row["partial_cause"] == cause
    assert row["usage_reported"] == 1
    for column, value in tokens.items():
        assert row[column] == value, column
    assert row["reported_cost"] is None


def _assert_node_run_holds(store: IdentityStore, run_id: str, tokens: dict[str, int]) -> None:
    node_run = store.list_node_runs(run_id)[0]
    for column, value in tokens.items():
        assert node_run[column] == value, column


class TestWallClockEnd:
    def test_the_node_run_holds_the_sum_of_the_two_reported_turns_marked_partial(self, tmp_path):
        store, run_id, node_run_id = _end_by_wall_clock(
            tmp_path, scripted_agent(tmp_path, _two_reported_turns())
        )

        _assert_partial_row(_only_ledger_row(store, run_id), "wall_clock", _SUMMED_TOKENS)
        _assert_node_run_holds(store, run_id, _SUMMED_TOKENS)

    def test_an_agent_ended_before_it_reported_anything_records_zero_with_its_cause(self, tmp_path):
        store, run_id, _node_run_id = _end_by_wall_clock(tmp_path, scripted_agent(tmp_path, []))

        _assert_partial_row(_only_ledger_row(store, run_id), "wall_clock", _ZERO_TOKENS)
        _assert_node_run_holds(store, run_id, _ZERO_TOKENS)


class TestExitWithoutTerminalResult:
    def _run(
        self, tmp_path: Path, cmd: list[str], memory_bytes: int | None = None
    ) -> tuple[IdentityStore, str]:
        store, run_id, node_run_id = _node_run(tmp_path)
        asyncio.run(
            _stream_agent_json(
                cmd,
                policy=_policy(tmp_path, memory_bytes=memory_bytes),
                run_id=run_id,
                node_run_id=node_run_id,
                node_id="execute_task",
                registry=None,
                chunk_sink=None,
                workspace_root=tmp_path,
                db_path=store._db_path,
            )
        )
        return store, run_id

    def test_a_breach_of_the_address_space_cap_is_named_when_no_group_could_be_created(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setattr(
            memory_control_group, "step_group_parent", lambda pid="self": tmp_path / "absent"
        )
        script = tmp_path / "exhausted_agent.sh"
        script.write_text("echo Cannot allocate memory >&2; exit 1\n", encoding="utf-8")

        store, run_id = self._run(tmp_path, ["/bin/sh", str(script)], memory_bytes=4 << 30)

        assert _only_ledger_row(store, run_id)["partial_cause"] == "memory"

    def test_a_process_killed_by_a_signal_without_its_result_is_a_partial_worker_death(
        self, tmp_path
    ):
        sigkill_exit = 128 + signal.SIGKILL
        store, run_id = self._run(
            tmp_path, _exiting_agent(tmp_path, _two_reported_turns(), sigkill_exit)
        )

        _assert_partial_row(_only_ledger_row(store, run_id), "worker_death", _SUMMED_TOKENS)

    def test_an_ordinary_failing_exit_is_the_calls_own_failure_and_not_partial(self, tmp_path):
        store, run_id = self._run(tmp_path, _exiting_agent(tmp_path, _two_reported_turns(), 1))

        row = _only_ledger_row(store, run_id)
        assert row["usage_partial"] == 0
        assert row["partial_cause"] is None
        assert row["outcome_status"] == "error"

    def test_a_cpu_limit_kill_is_a_partial_cpu_end(self, tmp_path):
        sigxcpu_exit = 128 + signal.SIGXCPU
        store, run_id = self._run(
            tmp_path, _exiting_agent(tmp_path, _two_reported_turns(), sigxcpu_exit)
        )

        _assert_partial_row(_only_ledger_row(store, run_id), "cpu", _SUMMED_TOKENS)

    def test_a_call_that_ends_by_itself_with_its_result_is_not_partial(self, tmp_path):
        result = {"type": "result", "result": "done", "is_error": False}
        store, run_id = self._run(
            tmp_path, _exiting_agent(tmp_path, [*_two_reported_turns(), result], 0)
        )

        row = _only_ledger_row(store, run_id)
        assert row["usage_partial"] == 0
        assert row["partial_cause"] is None
        # Nothing the agent did not report is invented: no result usage block, no cost.
        assert row["reported_cost"] is None


class TestTheCauseOfASigtermToTheEngine:
    def test_a_cancelled_run_is_a_cancel_even_when_a_timeout_was_recorded_earlier(self, tmp_path):
        store, run_id, _node_run_id = _node_run(tmp_path)
        store.record_run_termination_cause(run_id, "run_timeout")
        store.transition_run(run_id, RunStatus.CANCELLED)

        assert engine_signal_cause(store, run_id) == "cancel"

    def test_a_recorded_timeout_on_a_running_run_is_a_run_timeout(self, tmp_path):
        store, run_id, _node_run_id = _node_run(tmp_path)
        store.record_run_termination_cause(run_id, "run_timeout")

        assert engine_signal_cause(store, run_id) == "run_timeout"

    def test_a_signal_nobody_explained_is_engine_terminated(self, tmp_path):
        store, run_id, _node_run_id = _node_run(tmp_path)

        assert engine_signal_cause(store, run_id) == "engine_terminated"


class TestInvocationPathsWithoutATurnLedger:
    """The mock agent and the blocking logic calls report no usage."""

    def _call(self, tmp_path: Path):
        store, run_id, node_run_id = _node_run(tmp_path)
        return (
            store,
            run_id,
            _usage_recorded_when_the_call_is_ended(
                store._db_path, run_id, "execute_task", node_run_id
            ),
        )

    def test_a_sandbox_limit_that_ends_the_call_records_zero_with_the_limit(self, tmp_path):
        store, run_id, ended_call = self._call(tmp_path)

        with pytest.raises(SandboxLimitExceeded):
            with ended_call:
                raise SandboxLimitExceeded("wall_clock", "ended")

        _assert_partial_row(_only_ledger_row(store, run_id), "wall_clock", _ZERO_TOKENS)
        _assert_node_run_holds(store, run_id, _ZERO_TOKENS)

    def test_a_signal_to_the_engine_while_the_call_runs_records_zero_with_its_cause(self, tmp_path):
        store, run_id, ended_call = self._call(tmp_path)

        with ended_call:
            record_usage_of_live_agent_calls("cancel")

        _assert_partial_row(_only_ledger_row(store, run_id), "cancel", _ZERO_TOKENS)

    def test_a_call_that_finishes_leaves_no_partial_row_and_forgets_its_recorder(self, tmp_path):
        store, run_id, ended_call = self._call(tmp_path)

        with ended_call:
            pass
        record_usage_of_live_agent_calls("cancel")

        assert store.list_invocation_usage(run_id) == []


_ENGINE_WORKER = textwrap.dedent(
    """
    import asyncio
    import sys
    from pathlib import Path

    from artalized_pipeline.cli import engine_exit_hook
    from artalized_pipeline.identity import IdentityStore
    from artalized_pipeline.runner import _stream_agent_json
    from artalized_pipeline.sandbox import (
        SandboxLimits,
        SandboxPolicy,
        end_extension_processes_on_sigterm,
    )

    workspace, db_path, run_id, node_run_id, agent_script = sys.argv[1:6]
    workspace_root = Path(workspace)
    store = IdentityStore(Path(db_path))
    unfinished_run = {
        "identity_store": store,
        "run_id": run_id,
        "workspace_root": workspace_root,
        "execution_root": workspace_root,
    }
    end_extension_processes_on_sigterm(before_exit=engine_exit_hook(unfinished_run))
    asyncio.run(
        _stream_agent_json(
            ["/bin/sh", agent_script],
            policy=SandboxPolicy.for_execution(
                workspace_root,
                home_dir=workspace_root / "home",
                env={"PATH": "/usr/bin:/bin"},
                limits=SandboxLimits(wall_clock_seconds=3600.0),
            ),
            run_id=run_id,
            node_run_id=node_run_id,
            node_id="execute_task",
            registry=None,
            chunk_sink=None,
            workspace_root=workspace_root,
            db_path=Path(db_path),
        )
    )
    """
)


def _sigterm_the_engine_worker(
    tmp_path: Path, events: list[dict], *, before_signal=None
) -> tuple[IdentityStore, str]:
    """Run a real engine worker process on a hanging agent and SIGTERM it as the server does."""
    store, run_id, node_run_id = _node_run(tmp_path)
    ready_file = tmp_path / "agent_reported_usage"
    agent = scripted_agent(tmp_path, events, ready_file=ready_file)
    worker_script = tmp_path / "engine_worker.py"
    worker_script.write_text(_ENGINE_WORKER, encoding="utf-8")
    worker = subprocess.Popen(
        [
            sys.executable,
            str(worker_script),
            str(tmp_path),
            str(store._db_path),
            run_id,
            node_run_id,
            agent[1],
        ],
        env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
    )
    try:
        deadline = time.monotonic() + _WORKER_WAITS_FOR_AGENT_SECONDS
        while not ready_file.exists():
            assert worker.poll() is None, "the engine worker exited before its agent reported"
            assert time.monotonic() < deadline, "the agent never reported its usage"
            time.sleep(0.1)
        if before_signal is not None:
            before_signal(store, run_id)
        worker.send_signal(signal.SIGTERM)
        worker.wait(timeout=_WORKER_EXITS_WITHIN_SECONDS)
    finally:
        if worker.poll() is None:
            worker.kill()
            worker.wait()
    return store, run_id


class TestSigtermEndOfTheEngineWorker:
    def test_a_cancel_records_the_two_reported_turns_with_cause_cancel(self, tmp_path):
        def cancel_the_run(store: IdentityStore, run_id: str) -> None:
            store.transition_run(run_id, RunStatus.CANCELLED)

        store, run_id = _sigterm_the_engine_worker(
            tmp_path, _two_reported_turns(), before_signal=cancel_the_run
        )

        _assert_partial_row(_only_ledger_row(store, run_id), "cancel", _SUMMED_TOKENS)
        _assert_node_run_holds(store, run_id, _SUMMED_TOKENS)

    def test_a_run_timeout_records_the_two_reported_turns_with_cause_run_timeout(self, tmp_path):
        def time_the_run_out(store: IdentityStore, run_id: str) -> None:
            store.record_run_termination_cause(run_id, "run_timeout")

        store, run_id = _sigterm_the_engine_worker(
            tmp_path, _two_reported_turns(), before_signal=time_the_run_out
        )

        _assert_partial_row(_only_ledger_row(store, run_id), "run_timeout", _SUMMED_TOKENS)
        _assert_node_run_holds(store, run_id, _SUMMED_TOKENS)

    def test_a_signal_that_is_neither_records_cause_engine_terminated(self, tmp_path):
        store, run_id = _sigterm_the_engine_worker(tmp_path, _two_reported_turns())

        _assert_partial_row(_only_ledger_row(store, run_id), "engine_terminated", _SUMMED_TOKENS)

    def test_an_agent_ended_before_it_reported_records_zero_with_its_cause(self, tmp_path):
        def cancel_the_run(store: IdentityStore, run_id: str) -> None:
            store.transition_run(run_id, RunStatus.CANCELLED)

        store, run_id = _sigterm_the_engine_worker(tmp_path, [], before_signal=cancel_the_run)

        _assert_partial_row(_only_ledger_row(store, run_id), "cancel", _ZERO_TOKENS)
        _assert_node_run_holds(store, run_id, _ZERO_TOKENS)
