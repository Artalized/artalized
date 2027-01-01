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
import sqlite3
import subprocess
import sys
import threading
import time

import pytest

from artalized_server.pipeline_fn import PipelineSubprocessError
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import (
    _MAX_FAILURE_MESSAGE_LEN,
    _TERMINATE_GRACE_SECONDS,
    _TIMEOUT_POLL_INTERVAL,
    PipelineConfigError,
    PipelineRunner,
    RunProcessRegistry,
    _failure_kind_for_message,
    _sanitize_failure_message,
)
from artalized_server.state import PipelineStatus
from artalized_server.store import SQLiteStateStore

# Generous ceiling for the bug-002 cancel/terminate assertions; a healthy
# terminate resolves in well under a second.
_TERMINATE_WAIT = 10


@pytest.fixture
def registry(tmp_path):
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    yield PipelineRegistry(store)
    store.close()


def _noop_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
    """Pipeline function that succeeds immediately."""


def _config_error_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
    raise PipelineConfigError("bad YAML")


def _transient_error_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
    raise RuntimeError("network timeout")


def _slow_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
    time.sleep(2)


async def test_successful_run_completes_pipeline(registry):
    record = registry.register("/ws", "pipeline.yaml")
    runner = PipelineRunner(registry, pipeline_fn=_noop_fn)

    await runner.run(record.id)

    result = registry.get(record.id)
    assert result.status == PipelineStatus.COMPLETED


async def test_config_error_fails_without_retry(registry):
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    runner = PipelineRunner(registry, pipeline_fn=_config_error_fn)

    await runner.run(record.id)

    result = registry.get(record.id)
    assert result.status == PipelineStatus.FAILED
    assert result.retry_count == 0
    assert "Config error" in result.last_error


def _config_error_with_secret_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
    """bug-006: a malformed binding config can echo back a secret-shaped
    fragment (e.g. an API key read from the environment) into the
    `PipelineConfigError` message."""
    raise PipelineConfigError("malformed binding: api_key=sk-verysecretvalue1234")


async def test_config_error_pipeline_last_error_is_redacted(registry):
    """bug-006: the `PipelineConfigError` handler did not call
    `_sanitize_failure_message`, so a secret-shaped fragment embedded in the
    config error reached `pipelines.last_error` (the config-error UI banner)
    unredacted."""
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    runner = PipelineRunner(registry, pipeline_fn=_config_error_with_secret_fn)

    await runner.run(record.id)

    result = registry.get(record.id)
    assert result.status == PipelineStatus.FAILED
    assert "sk-verysecretvalue1234" not in result.last_error
    assert "<redacted>" in result.last_error


async def test_config_error_run_failure_reason_is_redacted(registry, writer):
    """bug-006 companion: the same secret-shaped fragment must also be
    redacted in the per-run `failure_reason` stamped via `run_writer`."""
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=_config_error_with_secret_fn, run_writer=writer)

    await runner.run(record.id, run_id=run["id"])

    after = writer.get_run_raw(run["id"])
    assert after["status"] == "failed"
    assert "sk-verysecretvalue1234" not in after["failure_reason"]
    assert "<redacted>" in after["failure_reason"]


async def test_transient_failure_retries_up_to_max(registry):
    record = registry.register("/ws", "pipeline.yaml", max_retries=2)
    runner = PipelineRunner(registry, pipeline_fn=_transient_error_fn)

    import artalized_server.runner as runner_mod

    original_base = runner_mod._BACKOFF_BASE
    runner_mod._BACKOFF_BASE = 0
    try:
        await runner.run(record.id)
    finally:
        runner_mod._BACKOFF_BASE = original_base

    result = registry.get(record.id)
    assert result.status == PipelineStatus.FAILED
    assert result.retry_count == 2
    assert "Max retries" in result.last_error


async def test_transient_failure_increments_retry_counter(registry):
    record = registry.register("/ws", "pipeline.yaml", max_retries=1)
    runner = PipelineRunner(registry, pipeline_fn=_transient_error_fn)

    import artalized_server.runner as runner_mod

    original_base = runner_mod._BACKOFF_BASE
    runner_mod._BACKOFF_BASE = 0
    try:
        await runner.run(record.id)
    finally:
        runner_mod._BACKOFF_BASE = original_base

    result = registry.get(record.id)
    assert result.retry_count == 1


async def test_running_state_reflects_server_pid(registry):
    """In-process execution uses the server's own PID for the running state."""

    called = False

    def capturing_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
        nonlocal called
        called = True

    record = registry.register("/ws", "pipeline.yaml")
    runner = PipelineRunner(registry, pipeline_fn=capturing_fn)
    await runner.run(record.id)

    assert called
    result = registry.get(record.id)
    assert result.status == PipelineStatus.COMPLETED


async def test_timeout_triggers_retry(registry):
    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    runner = PipelineRunner(registry, pipeline_fn=_slow_fn, timeout_seconds=0.1)

    await runner.run(record.id)

    result = registry.get(record.id)
    assert result.status == PipelineStatus.FAILED
    assert "timed out" in result.last_error.lower() or "Max retries" in result.last_error


async def test_no_pipeline_fn_is_silent_noop(registry):
    """When constructed without a `pipeline_fn`, `run` must leave the
    pipeline status untouched rather than burning retries and parking the
    row at FAILED with a misleading "No pipeline function configured"
    error. This matches the demo server build, which never wires a real
    execution backend into `__main__.py`.
    """
    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    runner = PipelineRunner(registry, pipeline_fn=None)

    await runner.run(record.id)

    result = registry.get(record.id)
    # Status remains whatever the registry recorded at registration time
    # (REGISTERED); no retries, no failure marker.
    assert result.status == PipelineStatus.REGISTERED
    assert result.retry_count == 0
    assert result.last_error is None


# ---------------------------------------------------------------------------
# REQ-SERVER-016: per-attempt run-row lifecycle and retry-creates-new-row
# ---------------------------------------------------------------------------


@pytest.fixture
def writer(tmp_path):
    return RunMonitorStore(tmp_path / "state.db")


def _seed_running_run(writer, pipeline_id, branch_name="main"):
    """Create a runs row pinned in `pending` so the runner can transition it."""
    branch = writer.get_or_create_branch(pipeline_id, branch_name)
    snap_id = writer.save_dag_snapshot(pipeline_id, [], [])
    run = writer.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snap_id,
    )
    return run


def _seed_failed_node_run(db_path, run_id, node_id, failure_reason, short_id=None):
    """Directly insert a terminal, failed `node_runs` row.

    Node runs are written by the pipeline engine in production
    (`pipeline/artalized_pipeline/identity.py`), never by the server's own
    `RunMonitorStore` -- these tests only need a failed row already present
    in the shared SQLite file for `get_failed_node_summary` to select.
    """
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO node_runs "
        "(id, run_id, node_id, short_id, status, start_timestamp, "
        "end_timestamp, failure_reason) "
        "VALUES (?, ?, ?, ?, 'failed', '2026-01-01T00:00:01Z', "
        "'2026-01-01T00:00:02Z', ?)",
        (f"nr-{node_id}", run_id, node_id, short_id, failure_reason),
    )
    conn.commit()
    conn.close()


async def test_successful_run_transitions_runs_row_to_completed(registry, writer):
    """AC-003 happy path: the per-attempt runs row reaches `completed`."""
    record = registry.register("/ws", "pipeline.yaml")
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=_noop_fn, run_writer=writer)

    await runner.run(record.id, run_id=run["id"])

    after = writer.get_run_raw(run["id"])
    assert after["status"] == "completed"
    assert after["end_timestamp"] is not None
    assert after["failure_reason"] is None


async def test_failed_run_transitions_runs_row_to_failed_with_reason(registry, writer):
    """AC-003 + AC-008: terminal failures carry a failure_reason string."""
    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=_transient_error_fn, run_writer=writer)

    await runner.run(record.id, run_id=run["id"])

    after = writer.get_run_raw(run["id"])
    assert after["status"] == "failed"
    assert after["failure_reason"] is not None
    assert "network timeout" in after["failure_reason"]


async def test_retry_creates_new_runs_row_with_parent_link(registry, writer):
    """AC-003: a retry attempt produces a new runs row whose parent links back."""
    record = registry.register("/ws", "pipeline.yaml", max_retries=2)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=_transient_error_fn, run_writer=writer)

    import artalized_server.runner as runner_mod

    original_base = runner_mod._BACKOFF_BASE
    runner_mod._BACKOFF_BASE = 0
    try:
        await runner.run(record.id, run_id=run["id"])
    finally:
        runner_mod._BACKOFF_BASE = original_base

    # The original runs row stays terminal.
    original = writer.get_run_raw(run["id"])
    assert original["status"] == "failed"

    # New runs rows exist for each retry attempt (parent chain).
    import sqlite3

    with sqlite3.connect(writer._db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT id, parent_run_id, status, run_number FROM runs "
            "WHERE pipeline_id = ? ORDER BY run_number ASC",
            (record.id,),
        ).fetchall()
    assert len(rows) == 3  # original + 2 retries
    assert rows[0]["run_number"] == 1
    assert rows[1]["run_number"] == 2
    assert rows[2]["run_number"] == 3
    assert rows[0]["parent_run_id"] is None
    assert rows[1]["parent_run_id"] == rows[0]["id"]
    assert rows[2]["parent_run_id"] == rows[1]["id"]
    # Every attempt failed (max_retries exhausted).
    for row in rows:
        assert row["status"] == "failed"


async def test_retry_row_keeps_the_spend_cap_and_drops_a_historic_audit_option(registry, writer):
    """REQ-PIPELINE-152 AC-003, AC-005: the cap follows the retry, the removed audit does not."""
    record = registry.register("/ws", "pipeline.yaml", max_retries=1)
    branch = writer.get_or_create_branch(record.id, "main")
    snapshot_id = writer.save_dag_snapshot(record.id, [], [])
    first = writer.create_run(record.id, branch["id"], "api", snapshot_id)
    with sqlite3.connect(writer._db_path) as conn:
        conn.execute(
            "UPDATE runs SET spend_cap_tokens = 700, audit_option = ? WHERE id = ?",
            ('{"scopes": ["intent"], "agent_sample": 3}', first["id"]),
        )
    runner = PipelineRunner(registry, pipeline_fn=_transient_error_fn, run_writer=writer)

    import artalized_server.runner as runner_mod

    original_base = runner_mod._BACKOFF_BASE
    runner_mod._BACKOFF_BASE = 0
    try:
        await runner.run(record.id, run_id=first["id"])
    finally:
        runner_mod._BACKOFF_BASE = original_base

    with sqlite3.connect(writer._db_path) as conn:
        retries = conn.execute(
            "SELECT spend_cap_tokens, audit_option FROM runs WHERE parent_run_id = ?",
            (first["id"],),
        ).fetchall()
    assert retries == [(700, None)]


async def test_retry_row_copies_the_profile_and_every_attempt_runs_on_it(registry, writer):
    """REQ-BUG-030 AC-003: a retry row stores the source row's profile, and the runner hands
    the row's profile to the worker on every attempt, even when the caller passed none."""
    record = registry.register("/ws", "pipeline.yaml", max_retries=1)
    branch = writer.get_or_create_branch(record.id, "main")
    snapshot_id = writer.save_dag_snapshot(record.id, [], [])
    first = writer.create_run(record.id, branch["id"], "api", snapshot_id, binding_profile="mock")
    seen: list[str | None] = []

    def _recording_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
        seen.append(kwargs.get("binding_profile"))
        raise RuntimeError("network timeout")

    runner = PipelineRunner(registry, pipeline_fn=_recording_fn, run_writer=writer)

    import artalized_server.runner as runner_mod

    original_base = runner_mod._BACKOFF_BASE
    runner_mod._BACKOFF_BASE = 0
    try:
        await runner.run(record.id, run_id=first["id"])
    finally:
        runner_mod._BACKOFF_BASE = original_base

    with sqlite3.connect(writer._db_path) as conn:
        retry_ids = [
            row[0]
            for row in conn.execute("SELECT id FROM runs WHERE parent_run_id = ?", (first["id"],))
        ]
    assert writer.get_run_raw(retry_ids[0])["binding_profile"] == "mock"
    assert seen == ["mock", "mock"]


async def test_the_stored_row_profile_wins_over_the_callers_argument(registry, writer):
    """REQ-BUG-030 D-2: the runner contract is row-wins, so a chain never runs on two profiles."""
    record = registry.register("/ws", "pipeline.yaml")
    branch = writer.get_or_create_branch(record.id, "main")
    snapshot_id = writer.save_dag_snapshot(record.id, [], [])
    run = writer.create_run(record.id, branch["id"], "api", snapshot_id, binding_profile="mock")
    seen: list[str | None] = []

    def _recording_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
        seen.append(kwargs.get("binding_profile"))

    runner = PipelineRunner(registry, pipeline_fn=_recording_fn, run_writer=writer)

    await runner.run(record.id, run_id=run["id"], binding_profile="default")

    assert seen == ["mock"]


async def test_terminal_listener_is_told_once_when_a_run_completes(registry, writer):
    """REQ-PIPELINE-107 AC-003: the audit starts from the run's final terminal state."""
    record = registry.register("/ws", "pipeline.yaml")
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=_noop_fn, run_writer=writer)
    announced: list[str] = []
    runner.add_run_terminal_listener(announced.append)

    await runner.run(record.id, run_id=run["id"])

    assert announced == [run["id"]]
    assert writer.get_run_raw(run["id"])["status"] == "completed"


async def test_terminal_listener_hears_only_the_final_attempt_of_a_retry_chain(registry, writer):
    record = registry.register("/ws", "pipeline.yaml", max_retries=2)
    first = _seed_running_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=_transient_error_fn, run_writer=writer)
    announced: list[str] = []
    runner.add_run_terminal_listener(announced.append)

    import artalized_server.runner as runner_mod

    original_base = runner_mod._BACKOFF_BASE
    runner_mod._BACKOFF_BASE = 0
    try:
        await runner.run(record.id, run_id=first["id"])
    finally:
        runner_mod._BACKOFF_BASE = original_base

    with sqlite3.connect(writer._db_path) as conn:
        last_attempt = conn.execute(
            "SELECT id FROM runs WHERE pipeline_id = ? ORDER BY run_number DESC LIMIT 1",
            (record.id,),
        ).fetchone()[0]
    assert announced == [last_attempt]
    assert last_attempt != first["id"]


async def test_terminal_listener_is_told_when_the_run_fails_on_a_config_error(registry, writer):
    record = registry.register("/ws", "pipeline.yaml")
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=_config_error_fn, run_writer=writer)
    announced: list[str] = []
    runner.add_run_terminal_listener(announced.append)

    await runner.run(record.id, run_id=run["id"])

    assert announced == [run["id"]]


async def test_a_failing_terminal_listener_never_fails_the_run(registry, writer):
    record = registry.register("/ws", "pipeline.yaml")
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=_noop_fn, run_writer=writer)

    def exploding_listener(run_id: str) -> None:
        raise RuntimeError("listener bug")

    runner.add_run_terminal_listener(exploding_listener)

    await runner.run(record.id, run_id=run["id"])

    assert writer.get_run_raw(run["id"])["status"] == "completed"


async def test_every_terminal_listener_is_told_and_a_failing_one_does_not_stop_the_others(
    registry, writer
):
    record = registry.register("/ws", "pipeline.yaml")
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=_noop_fn, run_writer=writer)
    first: list[str] = []
    second: list[str] = []

    def exploding_listener(run_id: str) -> None:
        raise RuntimeError("listener bug")

    runner.add_run_terminal_listener(first.append)
    runner.add_run_terminal_listener(exploding_listener)
    runner.add_run_terminal_listener(second.append)

    await runner.run(record.id, run_id=run["id"])

    assert first == [run["id"]]
    assert second == [run["id"]]
    assert writer.get_run_raw(run["id"])["status"] == "completed"


async def test_runner_without_run_writer_does_not_touch_runs_table(registry, writer):
    """Backwards compat: a runner without run_writer leaves the runs table alone."""
    record = registry.register("/ws", "pipeline.yaml")
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=_noop_fn)  # no run_writer

    await runner.run(record.id, run_id=run["id"])

    # Run row stays in `pending` because no writer touched it.
    after = writer.get_run_raw(run["id"])
    assert after["status"] == "pending"


# ---------------------------------------------------------------------------
# REQ-SERVER-017: subprocess death detection (AC-003, AC-004)
# ---------------------------------------------------------------------------


def _subprocess_death_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
    """Simulates a subprocess that exits non-zero without writing terminal status."""
    raise RuntimeError("subprocess crashed")


async def test_subprocess_death_stamps_both_rows_failed(registry, writer):
    """AC-003: when subprocess_mode=True and the run row is still non-terminal
    after the exception, both runs.status and pipelines.status are stamped
    'failed' with failure_reason/last_error carrying the real exception
    message (bug-001) -- never the opaque literal 'subprocess_died'.
    No retry is attempted.
    """
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(
        registry,
        pipeline_fn=_subprocess_death_fn,
        run_writer=writer,
        subprocess_mode=True,
    )

    await runner.run(record.id, run_id=run["id"])

    after_run = writer.get_run_raw(run["id"])
    assert after_run["status"] == "failed"
    assert after_run["failure_reason"] == "subprocess crashed"

    after_pipeline = registry.get(record.id)
    assert after_pipeline.status == PipelineStatus.FAILED
    assert after_pipeline.last_error == "subprocess crashed"
    # No retries attempted — retry_count remains at 0.
    assert after_pipeline.retry_count == 0


async def test_subprocess_death_stamps_inflight_node_run_failed(registry, writer):
    """REQ-UI-058 bug-013: the dead engine process never wrote a terminal
    status for the node it was executing when it died. Without stamping the
    in-flight node_run, it stays 'running' forever with no failure_reason,
    so the monitor pane's fallback chain has nothing to render.
    """
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    run_id = run["id"]
    _seed_node_run(writer, run_id, "nr-inflight-1", "running")
    runner = PipelineRunner(
        registry,
        pipeline_fn=_subprocess_death_fn,
        run_writer=writer,
        subprocess_mode=True,
    )

    await runner.run(record.id, run_id=run_id)

    states = writer.list_run_node_run_states(run_id)
    assert len(states) == 1
    assert states[0]["status"] == "failed"

    import sqlite3

    with sqlite3.connect(writer._db_path) as conn:
        row = conn.execute(
            "SELECT failure_reason, end_timestamp FROM node_runs WHERE id = ?",
            ("nr-inflight-1",),
        ).fetchone()
    # bug-001: the real exception message propagates, never the opaque
    # literal 'subprocess_died'.
    assert row[0] == "subprocess crashed"
    assert row[1] is not None


async def test_subprocess_death_leaves_completed_node_run_untouched(registry, writer):
    """REQ-UI-058 bug-013: first-terminal-write-wins -- a node_run that
    already completed just before the subprocess died must not be
    overwritten with 'failed' (mirrors `transition_run`'s guard on the runs
    row).
    """
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    run_id = run["id"]
    _seed_node_run(writer, run_id, "nr-done-1", "completed")
    runner = PipelineRunner(
        registry,
        pipeline_fn=_subprocess_death_fn,
        run_writer=writer,
        subprocess_mode=True,
    )

    await runner.run(record.id, run_id=run_id)

    states = writer.list_run_node_run_states(run_id)
    assert len(states) == 1
    assert states[0]["status"] == "completed"


def _empty_message_death_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
    """Simulates a subprocess death exception carrying no message at all."""
    raise RuntimeError()


async def test_subprocess_death_with_no_captured_reason_falls_back_to_literal(registry, writer):
    """arch-002 (REQ-PIPELINE-056 AC-002): `subprocess_died` remains the
    reserved fallback literal for a genuine subprocess crash that produced no
    captured reason at all (an exception with an empty message) -- distinct
    from the general case where the real exception message propagates
    (bug-001).
    """
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(
        registry,
        pipeline_fn=_empty_message_death_fn,
        run_writer=writer,
        subprocess_mode=True,
    )

    await runner.run(record.id, run_id=run["id"])

    after_run = writer.get_run_raw(run["id"])
    assert after_run["status"] == "failed"
    assert after_run["failure_reason"] == "subprocess_died"

    after_pipeline = registry.get(record.id)
    assert after_pipeline.last_error == "subprocess_died"


def _real_subprocess_error_no_stderr_death_fn(
    pipeline_id, workspace_path, pipeline_config, **kwargs
):
    """Simulates the REAL production subprocess-death exception with no
    captured stderr (arch-003). Unlike `_empty_message_death_fn`'s bare
    `RuntimeError()`, `PipelineSubprocessError.__str__()` always embeds
    "artalized run subprocess exited <N>: " even when `stderr` is empty, so
    `str(exc)` is never empty for this exception type.
    """
    raise PipelineSubprocessError(1, "")


async def test_real_subprocess_error_with_no_stderr_falls_back_to_literal(registry, writer):
    """arch-003 (REQ-PIPELINE-056 AC-005): a genuine subprocess crash with no
    captured output falls back to 'subprocess_died', exercised via the REAL
    `PipelineSubprocessError` type (not a bare `RuntimeError()`) whose
    formatted message is never empty. The "no captured reason" signal must
    come from the exception's `stderr` attribute, not its top-level message.
    """
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(
        registry,
        pipeline_fn=_real_subprocess_error_no_stderr_death_fn,
        run_writer=writer,
        subprocess_mode=True,
    )

    await runner.run(record.id, run_id=run["id"])

    after_run = writer.get_run_raw(run["id"])
    assert after_run["status"] == "failed"
    assert after_run["failure_reason"] == "subprocess_died"
    # REQ-PIPELINE-056 AC-003: the classification mirrors the reservation the
    # message encodes.
    assert after_run["failure_kind"] == "subprocess_died"

    after_pipeline = registry.get(record.id)
    assert after_pipeline.last_error == "subprocess_died"


def _real_subprocess_error_with_stderr_death_fn(
    pipeline_id, workspace_path, pipeline_config, **kwargs
):
    """Simulates the REAL production subprocess-death exception WITH captured
    stderr, to prove the arch-003 fix doesn't regress bug-001 (real reasons
    must still propagate) for the real exception type.
    """
    raise PipelineSubprocessError(1, "boom: disk full")


async def test_real_subprocess_error_with_stderr_propagates_real_reason(registry, writer):
    """bug-001 (real exception type): a `PipelineSubprocessError` carrying
    actual captured stderr still propagates that real reason -- never the
    opaque literal 'subprocess_died' -- confirming arch-003's stderr-based
    detection doesn't over-trigger the fallback.
    """
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(
        registry,
        pipeline_fn=_real_subprocess_error_with_stderr_death_fn,
        run_writer=writer,
        subprocess_mode=True,
    )

    await runner.run(record.id, run_id=run["id"])

    after_run = writer.get_run_raw(run["id"])
    assert after_run["status"] == "failed"
    assert after_run["failure_reason"] == "boom: disk full"
    # REQ-PIPELINE-056 AC-003: a real captured reason classifies as a node
    # failure, not as the reserved crash literal.
    assert after_run["failure_kind"] == "node_failure"


async def test_subprocess_death_prefers_the_failed_node_runs_row_over_raw_stderr(
    registry, writer, tmp_path
):
    """The run's failure_reason is composed from the run's own failed
    `node_runs` row (via `failure_reason.select_failed_node`) when one exists,
    rather than the raw captured stderr text -- so the run and the node agree
    on the wording even when the propagated exception reformats it. The
    `node_failure` classification (never `subprocess_died`) is unchanged."""
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    _seed_failed_node_run(
        tmp_path / "state.db",
        run["id"],
        "optimize",
        "PRECONDITION FAILED: Nothing to optimize.",
        short_id="optimize",
    )

    def _dies_after_node_failure_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
        raise PipelineSubprocessError(1, "boom: exit 1")

    runner = PipelineRunner(
        registry,
        pipeline_fn=_dies_after_node_failure_fn,
        run_writer=writer,
        subprocess_mode=True,
    )

    await runner.run(record.id, run_id=run["id"])

    after_run = writer.get_run_raw(run["id"])
    assert after_run["status"] == "failed"
    assert after_run["failure_reason"] == (
        "node 'optimize' failed: PRECONDITION FAILED: Nothing to optimize."
    )
    assert after_run["failure_kind"] == "node_failure"


async def test_subprocess_died_with_no_captured_reason_is_never_node_attributed(
    registry, writer, tmp_path
):
    """The reserved `subprocess_died` literal is for a crash with NO captured
    reason at all -- even when a stale `node_runs` row from an earlier
    (differently-scoped) failure exists, a crash that itself captured nothing
    must not borrow that row's text and misreport what actually happened."""
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    _seed_failed_node_run(
        tmp_path / "state.db",
        run["id"],
        "optimize",
        "unrelated stale reason",
        short_id="optimize",
    )

    def _dies_with_no_stderr_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
        raise PipelineSubprocessError(1, "")

    runner = PipelineRunner(
        registry,
        pipeline_fn=_dies_with_no_stderr_fn,
        run_writer=writer,
        subprocess_mode=True,
    )

    await runner.run(record.id, run_id=run["id"])

    after_run = writer.get_run_raw(run["id"])
    assert after_run["failure_reason"] == "subprocess_died"
    assert after_run["failure_kind"] == "subprocess_died"


async def test_config_error_is_classified_as_configuration_error(registry, writer):
    """REQ-PIPELINE-056 AC-003: a malformed binding config is a configuration
    failure, not a runtime node failure, and the classification says so without
    a consumer having to string-match the `config_error:` prefix."""

    def _config_error_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
        raise PipelineConfigError("binding profile 'mock' is malformed")

    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(
        registry,
        pipeline_fn=_config_error_fn,
        run_writer=writer,
        subprocess_mode=True,
    )

    await runner.run(record.id, run_id=run["id"])

    after_run = writer.get_run_raw(run["id"])
    assert after_run["status"] == "failed"
    assert after_run["failure_kind"] == "configuration_error"
    assert "malformed" in after_run["failure_reason"]


def test_failure_kind_for_message_reserves_the_crash_literal():
    assert _failure_kind_for_message("subprocess_died") == "subprocess_died"
    assert _failure_kind_for_message("boom: disk full") == "node_failure"
    # A message that merely mentions the literal is still a real reason.
    assert _failure_kind_for_message("node 'a' reported subprocess_died upstream") == "node_failure"


async def test_timeout_is_classified_as_timeout_not_node_failure(registry, writer):
    """arch-001: the runner killed the run for exceeding its time budget — no
    node reported a failure — so recording `node_failure` asserted something
    untrue and would pollute any consumer filtering for failed scripts."""

    def _slow_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
        _seed_node_run(writer, run_id, "nr-busy-1", "running")
        time.sleep(2.0)

    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    run = _seed_running_run(writer, record.id)
    run_id = run["id"]
    runner = PipelineRunner(
        registry,
        pipeline_fn=_slow_fn,
        timeout_seconds=0.2,
        run_writer=writer,
    )

    await runner.run(record.id, run_id=run_id)

    after_run = writer.get_run_raw(run_id)
    assert after_run["status"] == "failed"
    assert after_run["failure_reason"] == "Execution timed out"
    assert after_run["failure_kind"] == "timeout"


# ---------------------------------------------------------------------------
# bug-004: secret redaction must cover SCREAMING_SNAKE_CASE env-var-shaped
# identifiers and the actual credential value after Authorization scheme
# words, not just the bare keyword / scheme word.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "message, redacted_value",
    [
        ("DB_PASSWORD=hunter2", "hunter2"),
        ("GITHUB_TOKEN=ghp_abcdef123", "ghp_abcdef123"),
        ("SECRET_KEY=xyz", "xyz"),
        ("api_key=sk-original-case", "sk-original-case"),
    ],
)
def test_sanitize_redacts_screaming_snake_case_env_var_identifiers(message, redacted_value):
    """bug-004: `\\b` does not break on `_`, so the pre-fix pattern only
    matched a bare standalone keyword and let SCREAMING_SNAKE_CASE
    compound identifiers (the standard env-var shape) through untouched.
    """
    result = _sanitize_failure_message(message)
    assert redacted_value not in result
    assert "<redacted>" in result


def test_sanitize_redacts_bearer_token_value_not_just_scheme_word():
    """bug-004: the pre-fix pattern only redacted the `Bearer` scheme word,
    leaving the actual token value exposed. The redacted output must not
    contain the token value.
    """
    result = _sanitize_failure_message("Authorization: Bearer sk-abcdef1234567890")
    assert "sk-abcdef1234567890" not in result
    assert "<redacted>" in result


def test_sanitize_redacts_basic_auth_credential_value():
    """bug-004: `Authorization: Basic <credentials>` must also redact the
    actual credential value, mirroring the Bearer-scheme fix."""
    result = _sanitize_failure_message("Authorization: Basic dXNlcjpwYXNz")
    assert "dXNlcjpwYXNz" not in result
    assert "<redacted>" in result


# ---------------------------------------------------------------------------
# bug-005: the Bearer/Basic-only scheme allowlist left every other
# Authorization scheme's credential material exposed. The fix redacts the
# entire remainder of the `Authorization:` header value, regardless of
# scheme, instead of enumerating scheme literals.
# ---------------------------------------------------------------------------


def test_sanitize_redacts_digest_auth_credential_value():
    """bug-005: `Authorization: Digest ...` must redact the full comma-
    separated credential material (username/realm/nonce/response), not just
    the `Digest` scheme word."""
    result = _sanitize_failure_message(
        "Authorization: Digest username=foo, realm=bar, nonce=abc123, response=def456"
    )
    assert "foo" not in result
    assert "abc123" not in result
    assert "def456" not in result
    assert "<redacted>" in result


def test_sanitize_redacts_ntlm_auth_credential_value():
    """bug-005: `Authorization: NTLM <blob>` must redact the credential
    blob, not just the `NTLM` scheme word."""
    result = _sanitize_failure_message("Authorization: NTLM TlRMTVNTUAAB")
    assert "TlRMTVNTUAAB" not in result
    assert "<redacted>" in result


def test_sanitize_redacts_aws_sigv4_auth_credential_value():
    """bug-005: AWS SigV4's `AWS4-HMAC-SHA256 Credential=..., Signature=...`
    scheme must have its signature material redacted, not left exposed
    behind an unrecognized scheme word."""
    result = _sanitize_failure_message(
        "Authorization: AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20260703/"
        "eu-west-1/s3/aws4_request, SignedHeaders=host, "
        "Signature=abcdef0123456789"
    )
    assert "AKIAEXAMPLE" not in result
    assert "abcdef0123456789" not in result
    assert "<redacted>" in result


def test_sanitize_over_redacts_compound_identifier_by_accepted_design():
    """arch-004: the suffix wildcard that lets `AWS_SECRET_ACCESS_KEY`-style
    compounds match as a whole also matches a keyword that is merely a
    prefix/infix of an unrelated, non-secret field (e.g. `token_limit`).
    This is a deliberate, documented tradeoff (see `_SECRET_PATTERN`
    comment) -- over-redaction is the safe direction, so it is locked in
    here as accepted behavior rather than treated as a bug."""
    result = _sanitize_failure_message("token_limit=100 exceeded for this request")
    assert "100" not in result
    assert "<redacted>" in result


def test_sanitize_leaves_non_secret_text_untouched():
    """Sanity check: ordinary text with no secret-shaped fragments is
    returned unmodified (no false-positive redaction)."""
    message = "normal text with no secrets here"
    assert _sanitize_failure_message(message) == message


def _huge_stderr_death_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
    """Simulates a subprocess death whose message embeds an oversized,
    secret-shaped stderr dump (bug-002)."""
    huge_stderr = "x" * (_MAX_FAILURE_MESSAGE_LEN * 2)
    raise RuntimeError(f"crash dump: api_key=sk-verysecretvalue1234 {huge_stderr}")


async def test_subprocess_death_message_is_truncated_and_redacted(registry, writer):
    """bug-002: an unbounded/unsanitized subprocess stderr embedded in the
    exception message must be capped in length and have secret-shaped
    `key=value` fragments redacted before landing in the operator-facing
    `failure_reason` / `last_error` fields.
    """
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(
        registry,
        pipeline_fn=_huge_stderr_death_fn,
        run_writer=writer,
        subprocess_mode=True,
    )

    await runner.run(record.id, run_id=run["id"])

    after_run = writer.get_run_raw(run["id"])
    assert after_run["status"] == "failed"
    assert len(after_run["failure_reason"]) <= _MAX_FAILURE_MESSAGE_LEN
    assert after_run["failure_reason"].endswith("[truncated]")
    assert "sk-verysecretvalue1234" not in after_run["failure_reason"]
    assert "<redacted>" in after_run["failure_reason"]

    after_pipeline = registry.get(record.id)
    assert len(after_pipeline.last_error) <= _MAX_FAILURE_MESSAGE_LEN
    assert "sk-verysecretvalue1234" not in after_pipeline.last_error


async def test_subprocess_death_skipped_when_run_already_terminal(registry, writer):
    """AC-003: when the run row is already terminal (engine wrote its own status),
    subprocess_died is NOT applied — the existing retry / failure logic runs instead.
    """

    def engine_writes_own_failure(pipeline_id, workspace_path, pipeline_config, **kwargs):
        run_id = kwargs.get("run_id")
        if run_id is not None:
            writer.transition_run(run_id, "failed", failure_reason="engine_error")
        raise RuntimeError("engine error propagated")

    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(
        registry,
        pipeline_fn=engine_writes_own_failure,
        run_writer=writer,
        subprocess_mode=True,
    )

    await runner.run(record.id, run_id=run["id"])

    # The run row is terminal — subprocess_died was NOT applied (the registry
    # last_error would be "subprocess_died" if it had been).
    after_run = writer.get_run_raw(run["id"])
    assert after_run["status"] == "failed"
    assert after_run["failure_reason"] != "subprocess_died"

    after_pipeline = registry.get(record.id)
    assert after_pipeline.last_error != "subprocess_died"


async def test_subprocess_mode_false_preserves_retry_behavior(registry, writer):
    """AC-003 (negative): subprocess_mode=False leaves the normal retry path
    intact even when the run row is non-terminal after an exception.
    """
    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(
        registry,
        pipeline_fn=_transient_error_fn,
        run_writer=writer,
        subprocess_mode=False,
    )

    await runner.run(record.id, run_id=run["id"])

    after_run = writer.get_run_raw(run["id"])
    assert after_run["status"] == "failed"
    assert after_run["failure_reason"] != "subprocess_died"

    after_pipeline = registry.get(record.id)
    assert after_pipeline.status == PipelineStatus.FAILED
    assert "Max retries" in after_pipeline.last_error


async def test_subprocess_death_run_state_in_db_for_broadcast(registry, writer):
    """AC-004: after subprocess death, runs.status is 'failed' in the DB so
    the existing _run_state_poll_loop picks it up and broadcasts run_state_changed
    on its next cycle without any additional wiring in the runner.
    """
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(
        registry,
        pipeline_fn=_subprocess_death_fn,
        run_writer=writer,
        subprocess_mode=True,
    )

    await runner.run(record.id, run_id=run["id"])

    # The poll loop reads list_pipeline_run_states to detect state changes.
    states = writer.list_pipeline_run_states(record.id)
    assert len(states) == 1
    assert states[0]["status"] == "failed"
    # bug-001: the real exception message propagates, never the opaque
    # literal 'subprocess_died'.
    assert states[0]["failure_reason"] == "subprocess crashed"


# ---------------------------------------------------------------------------
# REQ-SERVER-025: unresolvable executable classified distinct from subprocess_died
# ---------------------------------------------------------------------------


async def test_executable_resolution_error_fails_without_retry(registry, writer):
    """AC-002/AC-004: an unresolvable artalized CLI (ExecutableResolutionError,
    a PipelineConfigError) fails the run with an actionable, distinct
    failure_reason and no retry — even under subprocess_mode where a vanished
    process would otherwise be stamped 'subprocess_died'.
    """
    from artalized_server.pipeline_fn import ExecutableResolutionError

    def _unresolvable_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
        raise ExecutableResolutionError(
            "artalized", ["$ARTALIZED_CLI (unset)", "PATH lookup of 'artalized'"]
        )

    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(
        registry,
        pipeline_fn=_unresolvable_fn,
        run_writer=writer,
        subprocess_mode=True,
    )

    await runner.run(record.id, run_id=run["id"])

    after_run = writer.get_run_raw(run["id"])
    assert after_run["status"] == "failed"
    # Distinct from subprocess_died, and carries the actionable message.
    assert after_run["failure_reason"] != "subprocess_died"
    assert "could not be resolved" in after_run["failure_reason"]
    assert "Remediation" in after_run["failure_reason"]

    after_pipeline = registry.get(record.id)
    assert after_pipeline.status == PipelineStatus.FAILED
    # No retries attempted — config errors are terminal.
    assert after_pipeline.retry_count == 0


# ---------------------------------------------------------------------------
# bug-002: runs.cancel must terminate the spawned pipeline subprocess so no
# orphaned engine process keeps polling and minting pending HITL items.
# ---------------------------------------------------------------------------


def _spawn_long_lived_python() -> subprocess.Popen:
    """Spawn a child that sleeps long enough to outlive an un-cancelled test."""
    return subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])


def test_process_registry_terminate_kills_live_process_and_clears_entry():
    proc_registry = RunProcessRegistry()
    process = _spawn_long_lived_python()
    proc_registry.register("run-x", process)

    terminated = proc_registry.terminate("run-x")

    assert terminated is True
    # The child is dead — nothing left dangling.
    assert process.wait(timeout=_TERMINATE_WAIT) is not None
    assert process.poll() is not None
    # A second cancel for the same run is a benign no-op (already gone).
    proc_registry.unregister("run-x")
    assert proc_registry.terminate("run-x") is False


def test_process_registry_terminate_unknown_run_is_false():
    proc_registry = RunProcessRegistry()
    assert proc_registry.terminate("never-registered") is False


def test_process_registry_terminate_already_exited_returns_promptly():
    """arch-001: a child that has already exited and been reaped must be seen as
    dead immediately. terminate() must return without spinning the full
    _TERMINATE_GRACE_SECONDS deadline (no recycled-pid false-positive)."""
    proc_registry = RunProcessRegistry()
    process = subprocess.Popen([sys.executable, "-c", ""])
    # Reap the child via the owning Popen so returncode is set, mirroring the
    # worker's communicate() having already collected the status.
    process.wait(timeout=_TERMINATE_WAIT)
    assert process.poll() is not None
    proc_registry.register("run-exited", process)

    started = time.monotonic()
    terminated = proc_registry.terminate("run-exited")
    elapsed = time.monotonic() - started

    assert terminated is True
    # Returns essentially instantly — must not busy-wait the 5s grace period.
    assert elapsed < _TERMINATE_GRACE_SECONDS / 2
    # The dead process is correctly reported gone, and the entry is cleared.
    assert process.poll() is not None
    assert proc_registry.terminate("run-exited") is False


async def test_cancel_run_terminates_spawned_subprocess(registry, writer):
    """End-to-end: a run executing a real long-lived subprocess is terminated by
    cancel_run, so the child exits instead of dangling (bug-002).
    """
    spawned: dict[str, subprocess.Popen] = {}
    spawned_ready = threading.Event()

    def _spawning_fn(
        pipeline_id, workspace_path, pipeline_config, *, process_registry=None, **kwargs
    ):
        run_id = kwargs.get("run_id")
        assert process_registry is not None, "subprocess_mode must inject the registry"
        process = _spawn_long_lived_python()
        spawned["process"] = process
        process_registry.register(run_id, process)
        spawned_ready.set()
        try:
            process.communicate()
        finally:
            process_registry.unregister(run_id)

    record = registry.register("/ws", "pipeline.yaml")
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(
        registry,
        pipeline_fn=_spawning_fn,
        run_writer=writer,
        subprocess_mode=True,
        timeout_seconds=30,
    )

    run_task = asyncio.ensure_future(runner.run(record.id, run_id=run["id"]))
    # Wait until the child is actually spawned and registered before cancelling.
    assert await asyncio.to_thread(spawned_ready.wait, _TERMINATE_WAIT)

    cancelled = await asyncio.to_thread(runner.cancel_run, run["id"])
    assert cancelled is True

    await asyncio.wait_for(run_task, timeout=_TERMINATE_WAIT)

    process = spawned["process"]
    # The spawned engine process is gone — nothing left polling.
    assert process.poll() is not None
    # And the registry no longer tracks it (unregistered on exit).
    assert runner.cancel_run(run["id"]) is False


# ---------------------------------------------------------------------------
# bug-003: runs.cancel races the runner worker's subprocess-death write. A
# deliberately-cancelled subprocess-mode run must settle terminal `cancelled`,
# never `failed` with a subprocess-death reason, regardless of which write
# reaches the DB first. This exercises the REAL subprocess-mode failure-write
# path (the runner `except Exception` + subprocess_mode branch), unlike the
# api tests that stub cancel_run and use an in-process pipeline_fn.
# ---------------------------------------------------------------------------


def _kill_propagating_fn_factory(spawned, spawned_ready):
    """Build a subprocess-mode pipeline_fn that mirrors the production wrapper.

    It spawns a real long-lived child, registers it, blocks on
    ``process.communicate()``, and — crucially — re-raises the non-zero exit as
    an exception once the child is terminated. That propagation is what drives
    the runner into its subprocess-death `failed` write (bug-001: stamped with
    the real exception message, e.g. "subprocess died: rc=-15" — never the
    opaque literal 'subprocess_died'), which is the write that races the
    cancel handler's `cancelled` write.
    """

    def _fn(pipeline_id, workspace_path, pipeline_config, *, process_registry=None, **kwargs):
        run_id = kwargs.get("run_id")
        assert process_registry is not None, "subprocess_mode must inject the registry"
        process = _spawn_long_lived_python()
        spawned["process"] = process
        process_registry.register(run_id, process)
        spawned_ready.set()
        try:
            _stdout, _stderr = process.communicate()
        finally:
            process_registry.unregister(run_id)
        if process.returncode != 0:
            # Terminated child exits non-zero; the production pipeline_fn raises
            # PipelineSubprocessError here, driving the runner's subprocess-death
            # branch. Any Exception triggers the same path.
            raise RuntimeError(f"subprocess died: rc={process.returncode}")

    return _fn


async def test_cancel_wins_over_racing_subprocess_death_write(registry, writer):
    """bug-003 regression: a cancelled subprocess-mode run stays `cancelled`.

    Reproduces the cross-thread race: the cancel handler kills the child and
    writes `cancelled`, while the runner worker thread observes the child's
    non-zero exit and attempts a subprocess-death `failed` write. With the
    first-terminal-write-wins guard on `transition_run`, the run must end
    terminal `cancelled` and never carry a subprocess-death failure_reason.
    """
    spawned: dict[str, subprocess.Popen] = {}
    spawned_ready = threading.Event()
    pipeline_fn = _kill_propagating_fn_factory(spawned, spawned_ready)

    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(
        registry,
        pipeline_fn=pipeline_fn,
        run_writer=writer,
        subprocess_mode=True,
        timeout_seconds=30,
    )

    run_task = asyncio.ensure_future(runner.run(record.id, run_id=run["id"]))
    assert await asyncio.to_thread(spawned_ready.wait, _TERMINATE_WAIT)

    # Mirror the fixed api cancel handler ordering (bug-003): record `cancelled`
    # FIRST, then kill the child. Killing it drives the runner worker thread's
    # competing subprocess-death `failed` write, which now races against an
    # already-terminal row. The guard must make that worker write the no-op
    # loser so the run stays `cancelled`.
    assert await asyncio.to_thread(writer.transition_run, run["id"], "cancelled") is True
    assert await asyncio.to_thread(runner.cancel_run, run["id"]) is True

    # Let the runner worker fully unwind (its subprocess-death write runs here,
    # on its own thread, after the child exits non-zero).
    await asyncio.wait_for(run_task, timeout=_TERMINATE_WAIT)

    after = writer.get_run_raw(run["id"])
    assert after["status"] == "cancelled", (
        f"cancelled run was clobbered to {after['status']!r} (reason={after['failure_reason']!r})"
    )
    assert after["failure_reason"] is None


async def test_subprocess_death_write_wins_when_cancel_loses_the_race(registry, writer):
    """bug-003 boundary: if the death write lands first it stays `failed`.

    The guard is symmetric — it protects whichever terminal write commits
    first. When the runner's subprocess-death write wins, a late cancel write
    is the no-op loser and the run correctly stays terminal `failed`.
    """
    spawned: dict[str, subprocess.Popen] = {}
    spawned_ready = threading.Event()
    pipeline_fn = _kill_propagating_fn_factory(spawned, spawned_ready)

    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(
        registry,
        pipeline_fn=pipeline_fn,
        run_writer=writer,
        subprocess_mode=True,
        timeout_seconds=30,
    )

    run_task = asyncio.ensure_future(runner.run(record.id, run_id=run["id"]))
    assert await asyncio.to_thread(spawned_ready.wait, _TERMINATE_WAIT)

    # Kill the child but let the runner worker complete its death write FIRST.
    assert await asyncio.to_thread(runner.cancel_run, run["id"]) is True
    await asyncio.wait_for(run_task, timeout=_TERMINATE_WAIT)

    # bug-001: the real exception message propagates (e.g. "subprocess died:
    # rc=-15" for a SIGTERM'd child, or "rc=-9" if escalated to SIGKILL) —
    # never the opaque literal 'subprocess_died'.
    intermediate = writer.get_run_raw(run["id"])
    assert intermediate["status"] == "failed"
    assert intermediate["failure_reason"].startswith("subprocess died: rc=")

    # A late cancel write loses — the terminal row is immutable.
    assert await asyncio.to_thread(writer.transition_run, run["id"], "cancelled") is False
    final = writer.get_run_raw(run["id"])
    assert final["status"] == "failed"
    assert final["failure_reason"] == intermediate["failure_reason"]


# ---------------------------------------------------------------------------
# REQ-PIPELINE-121 AC-003/AC-004: a run that reaches its compute limit ends its
# worker and fails the node executions it left running.
# ---------------------------------------------------------------------------


async def _run_until_timeout(registry, writer, *, with_run_row: bool = True):
    """Run a pipeline whose worker outlives a 0.2 second compute limit.

    Returns the spawned worker process and the run id.
    """
    spawned: dict[str, subprocess.Popen] = {}

    def _outliving_fn(
        pipeline_id, workspace_path, pipeline_config, *, process_registry=None, **kwargs
    ):
        run_id = kwargs.get("run_id")
        process = _spawn_long_lived_python()
        spawned["process"] = process
        process_registry.register(run_id, process)
        _seed_node_run(writer, run_id, "nr-outlives-limit", "running")
        try:
            process.communicate()
        finally:
            process_registry.unregister(run_id)

    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(
        registry,
        pipeline_fn=_outliving_fn,
        timeout_seconds=0.2,
        run_writer=writer,
        subprocess_mode=True,
    )
    await runner.run(record.id, run_id=run["id"])
    return spawned["process"], run["id"]


async def test_a_run_that_reaches_its_compute_limit_ends_its_worker_process(registry, writer):
    process, run_id = await _run_until_timeout(registry, writer)

    # `PipelineRunner.run` has returned: within the termination grace period the
    # worker must already be gone, not abandoned and still running.
    assert process.poll() is not None
    assert writer.get_run_raw(run_id)["failure_kind"] == "timeout"


async def test_node_executions_running_at_the_compute_limit_are_failed_with_the_timeout_reason(
    registry, writer
):
    _process, run_id = await _run_until_timeout(registry, writer)

    node_run = writer.get_node_run("nr-outlives-limit")
    assert node_run["status"] == "failed"
    assert node_run["failure_reason"] == "Execution timed out"


async def test_a_run_timeout_records_its_cause_for_the_worker_before_the_signal(registry, writer):
    """REQ-BUG-034: the worker is signalled the same way for a cancel and a timeout.

    The timeout is the one end the run row does not already name, so the server records it
    on the run; the worker reads it to say why the usage of its running agent calls is partial.
    """
    _process, run_id = await _run_until_timeout(registry, writer)

    connection = sqlite3.connect(writer.db_path)
    try:
        recorded = connection.execute(
            "SELECT termination_cause FROM runs WHERE id = ?", (run_id,)
        ).fetchone()[0]
    finally:
        connection.close()
    assert recorded == "run_timeout"


# ---------------------------------------------------------------------------
# bug-009: HITL-paused runs must not be killed by the execution timeout
# ---------------------------------------------------------------------------


def _seed_node_run(writer, run_id, node_run_id, status):
    """Insert a node_run row in the given status for HITL-timeout tests."""
    import sqlite3

    with sqlite3.connect(writer._db_path) as conn:
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, short_id, status, "
            "start_timestamp) VALUES (?, ?, ?, ?, ?, ?)",
            (node_run_id, run_id, "gate", "gate", status, "2026-06-30T00:00:00Z"),
        )
        conn.commit()


async def test_hitl_blocked_run_is_not_timed_out(registry, writer):
    """bug-009: while a node is `hitl_needed` the execution-timeout clock is
    suspended, so a human's think-time past the timeout does NOT fail the run
    as 'Execution timed out'. The run completes once the gate is answered.
    """
    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    run = _seed_running_run(writer, record.id)
    run_id = run["id"]
    node_run_id = "nr-gate-1"
    # Seed the gate BEFORE the runner starts so the clock is suspended from the
    # very first poll. Seeding inside the pipeline fn raced the 0.2s timeout on
    # a loaded machine: the fn's worker thread could be scheduled after the
    # budget had already accrued, flaking the run into "Execution timed out".
    _seed_node_run(writer, run_id, node_run_id, "hitl_needed")

    def _hitl_blocking_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
        # Simulate the engine holding at an interactive gate well past the
        # timeout before the human responds. The clock must be suspended this
        # whole time.
        #
        # The block must outlast a *whole* poll interval, not merely equal one.
        # The timeout loop polls every 1.0s and only then asks whether the run
        # is HITL-blocked, so a 1.0s block put the human's response and the
        # first poll on the same instant: whichever won decided the outcome,
        # and the answer flipped with machine load. Blocking past the interval
        # makes the poll observe `hitl_needed` deterministically.
        time.sleep(_TIMEOUT_POLL_INTERVAL + 0.5)
        # Human responds — node leaves hitl_needed and the run finishes.
        writer.update_node_run_status(node_run_id, "completed")

    # Timeout (0.2s) is far shorter than the HITL block: without the fix
    # the run would be failed "Execution timed out" at 0.2s.
    runner = PipelineRunner(
        registry,
        pipeline_fn=_hitl_blocking_fn,
        timeout_seconds=0.2,
        run_writer=writer,
    )

    await runner.run(record.id, run_id=run_id)

    after = writer.get_run_raw(run_id)
    assert after["status"] == "completed", (
        "a run blocked on a HITL gate past the timeout must not be killed as "
        "'Execution timed out' (bug-009)"
    )
    assert registry.get(record.id).status == PipelineStatus.COMPLETED


async def test_paused_run_is_not_timed_out(registry, writer):
    """REQ-SERVER-037 task-03: a `runs.pause`d run's compute clock is
    suspended too, the same way a HITL gate suspends it (bug-009). A
    supervisor's pause SIGSTOPs the running node processes, so the run is
    not consuming compute either, and must not trip 'Execution timed out'
    while it waits to be resumed.
    """
    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    run = _seed_running_run(writer, record.id)
    run_id = run["id"]

    def _paused_blocking_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
        # `run()` writes `running` at the top of its own loop before this
        # callable is invoked (matching a real pause, which always arrives
        # after a run is already underway, never before `run()` starts) --
        # so the pause is applied here, from inside the "engine", not before
        # calling `runner.run()`.
        writer.transition_run(run_id, "paused")
        # Simulate the frozen (SIGSTOPped) node process holding well past the
        # timeout before the supervisor resumes the run.
        time.sleep(_TIMEOUT_POLL_INTERVAL + 0.5)
        writer.transition_run(run_id, "running")

    runner = PipelineRunner(
        registry,
        pipeline_fn=_paused_blocking_fn,
        timeout_seconds=0.2,
        run_writer=writer,
    )

    await runner.run(record.id, run_id=run_id)

    after = writer.get_run_raw(run_id)
    assert after["status"] == "completed", (
        "a paused run held past the timeout must not be killed as "
        "'Execution timed out' (REQ-SERVER-037 task-03)"
    )


async def test_non_hitl_slow_run_still_times_out(registry, writer):
    """Negative control for bug-009: a run that is genuinely computing (no node
    in hitl_needed) past the timeout is still failed 'Execution timed out' —
    the clock advances normally when nobody is waiting on a human.
    """
    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    run = _seed_running_run(writer, record.id)
    run_id = run["id"]

    def _slow_compute_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
        # A running (not hitl_needed) node held well past the timeout.
        _seed_node_run(writer, run_id, "nr-busy-1", "running")
        time.sleep(2.0)

    runner = PipelineRunner(
        registry,
        pipeline_fn=_slow_compute_fn,
        timeout_seconds=0.2,
        run_writer=writer,
    )

    await runner.run(record.id, run_id=run_id)

    after = writer.get_run_raw(run_id)
    assert after["status"] == "failed"
    assert "timed out" in (after["failure_reason"] or "").lower()


async def test_a_run_without_a_limit_is_not_timed_out(registry, writer):
    """A run has no overall compute limit unless one is given."""
    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    run_id = _seed_running_run(writer, record.id)["id"]

    def _busy_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
        time.sleep(_TIMEOUT_POLL_INTERVAL + 0.5)

    runner = PipelineRunner(registry, pipeline_fn=_busy_fn, run_writer=writer)

    await runner.run(record.id, run_id=run_id)

    assert writer.get_run_raw(run_id)["status"] == "completed"


# ---------------------------------------------------------------------------
# REQ-CLI-018: the runner forwards the persisted exec_cwd to the engine
# ---------------------------------------------------------------------------


async def test_runner_forwards_exec_cwd_from_invocation_context(registry, writer):
    """A terminal run's persisted exec_cwd reaches the engine callable."""
    from artalized_server.invocation_context import InvocationContext

    record = registry.register("/ws", "pipeline.yaml")
    branch = writer.get_or_create_branch(record.id, "main")
    snap = writer.save_dag_snapshot(record.id, [], [])
    ctx = InvocationContext(
        cwd="/w/.worktrees/feat",
        branch="feat",
        worktree="/w/.worktrees/feat",
        repo_root="/w",
        exec_cwd="/w/.worktrees/feat",
    )
    run = writer.create_run(
        pipeline_id=record.id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snap,
        invocation_context=ctx.to_json(),
    )

    captured: dict = {}

    def capturing_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
        captured.update(kwargs)

    runner = PipelineRunner(registry, pipeline_fn=capturing_fn, run_writer=writer)
    await runner.run(record.id, run_id=run["id"])

    assert captured.get("exec_cwd") == "/w/.worktrees/feat"


async def test_runner_omits_exec_cwd_without_invocation_context(registry, writer):
    """A run with no invocation context does not pass exec_cwd (unchanged path)."""
    record = registry.register("/ws", "pipeline.yaml")
    run = _seed_running_run(writer, record.id)

    captured: dict = {}

    def capturing_fn(pipeline_id, workspace_path, pipeline_config, **kwargs):
        captured.update(kwargs)

    runner = PipelineRunner(registry, pipeline_fn=capturing_fn, run_writer=writer)
    await runner.run(record.id, run_id=run["id"])

    assert "exec_cwd" not in captured


# ---------------------------------------------------------------------------
# REQ-CLI-028 AC-002: run-level retry limit and compute timeout
# ---------------------------------------------------------------------------


def _count_runs(writer, pipeline_id):
    with sqlite3.connect(writer._db_path) as conn:
        return conn.execute(
            "SELECT COUNT(*) FROM runs WHERE pipeline_id = ?", (pipeline_id,)
        ).fetchone()[0]


async def test_run_level_no_retry_leaves_one_run_row_despite_pipeline_retry_limit(registry, writer):
    """A pipeline registered with retries still produces no second row when the run says 0."""
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=_transient_error_fn, run_writer=writer)

    import artalized_server.runner as runner_mod

    original_base = runner_mod._BACKOFF_BASE
    runner_mod._BACKOFF_BASE = 0
    try:
        await runner.run(record.id, run_id=run["id"], max_retries=0)
    finally:
        runner_mod._BACKOFF_BASE = original_base

    assert _count_runs(writer, record.id) == 1
    assert writer.get_run_raw(run["id"])["status"] == "failed"
    assert registry.get(record.id).status == PipelineStatus.FAILED


async def test_run_level_retry_limit_replaces_the_pipeline_limit_and_is_inherited(registry, writer):
    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    branch = writer.get_or_create_branch(record.id, "main")
    run = writer.create_run(
        pipeline_id=record.id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=writer.save_dag_snapshot(record.id, [], []),
        max_retries=1,
        timeout_seconds=77,
    )
    runner = PipelineRunner(registry, pipeline_fn=_transient_error_fn, run_writer=writer)

    import artalized_server.runner as runner_mod

    original_base = runner_mod._BACKOFF_BASE
    runner_mod._BACKOFF_BASE = 0
    try:
        await runner.run(record.id, run_id=run["id"], max_retries=1, timeout_seconds=77)
    finally:
        runner_mod._BACKOFF_BASE = original_base

    assert _count_runs(writer, record.id) == 2
    with sqlite3.connect(writer._db_path) as conn:
        conn.row_factory = sqlite3.Row
        retry_row = conn.execute(
            "SELECT max_retries, timeout_seconds FROM runs "
            "WHERE pipeline_id = ? AND parent_run_id IS NOT NULL",
            (record.id,),
        ).fetchone()
    assert retry_row["max_retries"] == 1
    assert retry_row["timeout_seconds"] == 77


async def test_run_level_timeout_replaces_the_runner_default(registry, writer):
    """The run's own limit ends it, though the runner's default would have let it finish."""
    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=_slow_fn, run_writer=writer, timeout_seconds=300)

    import artalized_server.runner as runner_mod

    original_poll = runner_mod._TIMEOUT_POLL_INTERVAL
    runner_mod._TIMEOUT_POLL_INTERVAL = 0.1
    try:
        await runner.run(record.id, run_id=run["id"], max_retries=0, timeout_seconds=0.2)
    finally:
        runner_mod._TIMEOUT_POLL_INTERVAL = original_poll

    after = writer.get_run_raw(run["id"])
    assert after["status"] == "failed"
    assert "timed out" in after["failure_reason"].lower()


async def test_run_level_timeout_longer_than_the_work_lets_it_complete(registry, writer):
    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=_slow_fn, run_writer=writer, timeout_seconds=0.1)

    await runner.run(record.id, run_id=run["id"], timeout_seconds=30)

    assert writer.get_run_raw(run["id"])["status"] == "completed"


async def test_run_level_retry_limit_counts_this_runs_attempts_not_earlier_failures(
    registry, writer
):
    """The pipeline record's cumulative retry_count must not eat a limit chosen for this run."""
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    registry.increment_retry(record.id, "an earlier run failed")
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=_transient_error_fn, run_writer=writer)

    import artalized_server.runner as runner_mod

    original_base = runner_mod._BACKOFF_BASE
    runner_mod._BACKOFF_BASE = 0
    try:
        await runner.run(record.id, run_id=run["id"], max_retries=1)
    finally:
        runner_mod._BACKOFF_BASE = original_base

    assert _count_runs(writer, record.id) == 2


async def test_run_level_no_retry_failure_says_retries_were_disabled(registry, writer):
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run = _seed_running_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=_transient_error_fn, run_writer=writer)

    await runner.run(record.id, run_id=run["id"], max_retries=0)

    assert "Retries disabled for this run" in registry.get(record.id).last_error


async def test_run_level_timeout_applies_without_a_run_writer(registry):
    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    runner = PipelineRunner(registry, pipeline_fn=_slow_fn, timeout_seconds=300)

    await runner.run(record.id, timeout_seconds=0.2)

    result = registry.get(record.id)
    assert result.status == PipelineStatus.FAILED
    assert "timed out" in result.last_error.lower()
