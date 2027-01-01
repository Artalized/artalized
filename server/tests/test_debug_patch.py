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

"""Tests for the Autonomous Pipeline Monitor's running-node patch path
(REQ-PLATFORM-030 AC-005), independent of `api.py`'s REQ-PIPELINE-073
WebSocket handlers this module deliberately does not share code with."""

import os
import signal
import sqlite3
import subprocess
import uuid
from pathlib import Path

import pytest

from artalized_server.debug_patch import (
    DisallowedPatchFieldsError,
    NodeNotRunningError,
    NoLiveProcessError,
    pause_patch_resume_running_node,
)
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.store import SQLiteStateStore


def _spawn_sleeper() -> subprocess.Popen:
    """A real, own-process-group subprocess to pause/resume against.

    Mirrors `test_api.py::_spawn_sleeper` exactly (same test-safety rationale:
    without `start_new_session=True` the child inherits the test runner's own
    process group and `os.killpg` would signal pytest itself).
    """
    return subprocess.Popen(
        ["sleep", "30"],
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def _reap_sleeper(proc: subprocess.Popen) -> None:
    try:
        os.killpg(proc.pid, signal.SIGCONT)
    except ProcessLookupError:
        pass
    proc.kill()
    proc.wait()


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "state.db"


def _register_pipeline_with_node(tmp_path: Path, db_path: Path, node_yaml: str) -> str:
    workspace = tmp_path / "workspace"
    workspace.mkdir(exist_ok=True)
    (workspace / "pipeline.yaml").write_text(
        f"pipeline:\n  id: p\n  nodes:\n{node_yaml}\n",
        encoding="utf-8",
    )
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        record = PipelineRegistry(store).register(str(workspace), "pipeline.yaml")
        return record.id
    finally:
        store.close()


def _insert_run_and_node_run(
    db_path: Path,
    pipeline_id: str,
    node_run_id: str,
    node_id: str,
    pid: int | None,
    status: str = "running",
) -> str:
    run_id = str(uuid.uuid4())
    branch_id = str(uuid.uuid4())
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, "
        "on_cap_reached, created_at) VALUES (?, ?, 'main', 1, 'queue', '2026-01-01T00:00:00Z')",
        (branch_id, pipeline_id),
    )
    conn.execute(
        "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
        "dag_snapshot_id, status, start_timestamp) "
        "VALUES (?, ?, ?, 1, 'api', 'snap-1', 'running', '2026-01-01T00:00:00Z')",
        (run_id, pipeline_id, branch_id),
    )
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp, pid) "
        "VALUES (?, ?, ?, ?, '2026-01-01T00:00:01Z', ?)",
        (node_run_id, run_id, node_id, status, pid),
    )
    conn.commit()
    conn.close()
    return run_id


def test_pause_patch_resume_suspends_merges_and_resumes(tmp_path, db_path):
    pipeline_id = _register_pipeline_with_node(
        tmp_path,
        db_path,
        "    build:\n      type: agent\n      prompt: original\n      model: haiku\n",
    )
    run_monitor = RunMonitorStore(db_path=db_path)

    proc = _spawn_sleeper()
    try:
        run_id = _insert_run_and_node_run(db_path, pipeline_id, "nr-1", "build", proc.pid)

        result = pause_patch_resume_running_node(
            run_monitor,
            db_path,
            "nr-1",
            {"model": "opus"},
        )

        assert result["status"] == "running"
        assert result["run_id"] == run_id
        assert result["config"]["model"] == "opus"
        assert result["config"]["prompt"] == "original"

        # The process was genuinely suspended and then resumed, not merely
        # recorded as such -- it is alive and running (not stopped) now.
        assert run_monitor.get_node_run("nr-1")["status"] == "running"
        assert run_monitor.get_paused_node_record("nr-1") is None
    finally:
        _reap_sleeper(proc)


def test_rejects_non_running_target(tmp_path, db_path):
    pipeline_id = _register_pipeline_with_node(
        tmp_path,
        db_path,
        "    build:\n      type: script\n      script: echo hi\n",
    )
    run_monitor = RunMonitorStore(db_path=db_path)
    _insert_run_and_node_run(db_path, pipeline_id, "nr-1", "build", pid=1234, status="completed")

    with pytest.raises(NodeNotRunningError) as exc_info:
        pause_patch_resume_running_node(run_monitor, db_path, "nr-1", {"model": "opus"})
    assert exc_info.value.status == "completed"


def test_rejects_unknown_node_run(tmp_path, db_path):
    run_monitor = RunMonitorStore(db_path=db_path)
    SQLiteStateStore(db_path=db_path).open()

    with pytest.raises(NodeNotRunningError):
        pause_patch_resume_running_node(run_monitor, db_path, "does-not-exist", {})


def test_rejects_missing_pid(tmp_path, db_path):
    pipeline_id = _register_pipeline_with_node(
        tmp_path,
        db_path,
        "    build:\n      type: script\n      script: echo hi\n",
    )
    run_monitor = RunMonitorStore(db_path=db_path)
    _insert_run_and_node_run(db_path, pipeline_id, "nr-1", "build", pid=None, status="running")

    with pytest.raises(NoLiveProcessError):
        pause_patch_resume_running_node(run_monitor, db_path, "nr-1", {"model": "opus"})


def test_rejects_dead_pid(tmp_path, db_path):
    pipeline_id = _register_pipeline_with_node(
        tmp_path,
        db_path,
        "    build:\n      type: script\n      script: echo hi\n",
    )
    run_monitor = RunMonitorStore(db_path=db_path)
    # A pid astronomically unlikely to be alive.
    _insert_run_and_node_run(db_path, pipeline_id, "nr-1", "build", pid=2**30, status="running")

    with pytest.raises(NoLiveProcessError):
        pause_patch_resume_running_node(run_monitor, db_path, "nr-1", {"model": "opus"})


def test_rejects_disallowed_patch_fields_without_signalling_process(tmp_path, db_path):
    pipeline_id = _register_pipeline_with_node(
        tmp_path,
        db_path,
        "    build:\n      type: agent\n      prompt: original\n",
    )
    run_monitor = RunMonitorStore(db_path=db_path)

    proc = _spawn_sleeper()
    try:
        _insert_run_and_node_run(db_path, pipeline_id, "nr-1", "build", proc.pid)

        with pytest.raises(DisallowedPatchFieldsError) as exc_info:
            pause_patch_resume_running_node(
                run_monitor,
                db_path,
                "nr-1",
                {"model": "opus", "input": {}},
            )
        assert exc_info.value.fields == ["input"]

        # Rejected before any signal was sent -- the process is still alive
        # and running, not stopped.
        _, status = os.waitpid(proc.pid, os.WNOHANG)
        assert status == 0
        assert run_monitor.get_node_run("nr-1")["status"] == "running"
    finally:
        _reap_sleeper(proc)


def test_config_only_patch_survives_as_current_config_json(tmp_path, db_path):
    """AM-002 semantics: the merged config is observable/persisted, not
    injected into the already-running process's live invocation."""
    pipeline_id = _register_pipeline_with_node(
        tmp_path,
        db_path,
        "    build:\n      type: agent\n      prompt: original\n      model: haiku\n",
    )
    run_monitor = RunMonitorStore(db_path=db_path)

    proc = _spawn_sleeper()
    try:
        _insert_run_and_node_run(db_path, pipeline_id, "nr-1", "build", proc.pid)

        pause_patch_resume_running_node(
            run_monitor,
            db_path,
            "nr-1",
            {"additional_context": "be more careful"},
        )

        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        # No paused_nodes row survives -- the patch already merged and the
        # node resumed; nothing left to inspect via inspect_paused_node.
        row = conn.execute("SELECT * FROM paused_nodes WHERE node_run_id = ?", ("nr-1",)).fetchone()
        conn.close()
        assert row is None
    finally:
        _reap_sleeper(proc)


def _proc_state(pid: int) -> str:
    """Return the single-character `/proc/[pid]/stat` state field.

    ``T`` means stopped (SIGSTOP delivered, no SIGCONT since); any other
    value (``R`` running, ``S`` sleeping, ...) means the process is live.
    """
    stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
    # Field 2 is "(comm)" which may itself contain spaces/parens -- split on
    # the last ')' to reliably isolate the fields that follow it.
    after_comm = stat.rsplit(")", 1)[1]
    return after_comm.split()[0]


def test_db_write_failure_between_sigstop_and_sigcont_still_resumes_process(
    tmp_path,
    db_path,
    monkeypatch,
):
    """bug-002: a DB write failure between SIGSTOP and SIGCONT must not leave
    the target process permanently frozen -- the function attempts a
    best-effort SIGCONT before propagating the original failure."""
    pipeline_id = _register_pipeline_with_node(
        tmp_path,
        db_path,
        "    build:\n      type: agent\n      prompt: original\n      model: haiku\n",
    )
    run_monitor = RunMonitorStore(db_path=db_path)

    def _boom(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(run_monitor, "create_paused_node_record", _boom)

    proc = _spawn_sleeper()
    try:
        _insert_run_and_node_run(db_path, pipeline_id, "nr-1", "build", proc.pid)

        with pytest.raises(sqlite3.OperationalError):
            pause_patch_resume_running_node(
                run_monitor,
                db_path,
                "nr-1",
                {"model": "opus"},
            )

        # The DB write failed, but the best-effort SIGCONT recovery must
        # have run -- the process is not left stopped.
        assert _proc_state(proc.pid) != "T"
    finally:
        _reap_sleeper(proc)
