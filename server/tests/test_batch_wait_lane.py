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

"""A run waiting on a Message Batches job holds no slot and survives a restart (REQ-PIPELINE-131).

The engine writes `runs.status = 'waiting'` itself; these tests cover the server side of that
state: the runner does not complete or retry such a run, the lane does not count it, a restart
leaves it alone, its node runs report the wait and its clock is suspended.
"""

import sqlite3
import uuid

import pytest

from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore


@pytest.fixture
def writer(tmp_path):
    return RunMonitorStore(tmp_path / "state.db")


@pytest.fixture
def registry(tmp_path):
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    yield PipelineRegistry(store)
    store.close()


def _seed_run(writer, pipeline_id="pipe-A", status="running"):
    branch = writer.get_or_create_branch(pipeline_id, "main")
    snapshot_id = writer.save_dag_snapshot(pipeline_id, [], [])
    run = writer.create_run(pipeline_id, branch["id"], "api", snapshot_id)
    writer.transition_run(run["id"], status)
    return run["id"]


def _seed_waiting_node_run(
    writer, run_id, node_run_id="nr-batch", submitted_at="2026-12-14T10:00:00Z"
):
    """A `waiting_for_batch` node run linked to an `in_progress` batch job."""
    job_id = f"job-{node_run_id}"
    with sqlite3.connect(writer.db_path) as conn:
        conn.execute(
            "INSERT INTO batch_jobs (id, run_id, node_id, batch_id, request_count, "
            "submitted_at, status) VALUES (?, ?, 'summarize', 'msgbatch_1', 3, ?, 'in_progress')",
            (job_id, run_id, submitted_at),
        )
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, short_id, status, start_timestamp, "
            "batch_job_id) VALUES (?, ?, 'summarize', 'summarize', 'waiting_for_batch', "
            "'2026-12-14T09:59:00Z', ?)",
            (node_run_id, run_id, job_id),
        )


async def test_a_run_whose_engine_exits_waiting_is_neither_completed_nor_retried(registry, writer):
    record = registry.register("/ws", "pipeline.yaml", max_retries=3)
    run_id = _seed_run(writer, record.id, status="pending")
    calls: list[str] = []
    announced: list[str] = []

    def parking_engine(pipeline_id, workspace_path, pipeline_config, **kwargs):
        calls.append(pipeline_id)
        writer.transition_run(run_id, "waiting")

    runner = PipelineRunner(registry, pipeline_fn=parking_engine, run_writer=writer)
    runner.add_run_terminal_listener(announced.append)

    await runner.run(record.id, run_id=run_id)

    assert writer.get_run_raw(run_id)["status"] == "waiting"
    assert writer.get_run_raw(run_id)["end_timestamp"] is None
    assert len(calls) == 1
    assert announced == []


def _activate(writer, workspace, **kwargs):
    return writer.activate_for_trigger(
        pipeline_id="pipe-A",
        workspace_path=str(workspace),
        pipeline_config="p.yaml",
        trigger_source="api",
        **kwargs,
    )


def test_a_lane_at_its_cap_admits_a_run_while_the_first_waits_but_not_while_it_runs(
    writer, tmp_path
):
    (tmp_path / "p.yaml").write_text(
        "pipeline:\n  id: p\n  nodes:\n    start:\n      type: start\n"
        "      max_concurrent_runs: 1\n      on_cap_reached: drop\n"
    )

    first_run_id = _activate(writer, tmp_path)
    assert _activate(writer, tmp_path) is None  # the lane is full while the first runs

    writer.transition_run(first_run_id, "waiting")

    assert _activate(writer, tmp_path) is not None


def test_a_restart_keeps_a_waiting_run_and_its_waiting_node_runs(writer):
    waiting_run_id = _seed_run(writer, status="waiting")
    running_run_id = _seed_run(writer, pipeline_id="pipe-B")
    _seed_waiting_node_run(writer, waiting_run_id)

    summary = writer.recover_orphaned_runs()

    assert summary["runs"] == 1
    assert writer.get_run_raw(running_run_id)["status"] == "failed"
    assert writer.get_run_raw(waiting_run_id)["status"] == "waiting"
    assert writer.get_node_run("nr-batch")["status"] == "waiting_for_batch"


def test_a_waiting_node_run_is_reported_with_the_submission_time_of_its_job(writer, tmp_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    with sqlite3.connect(writer.db_path) as conn:
        conn.executescript(
            "CREATE TABLE IF NOT EXISTS pipelines (id TEXT PRIMARY KEY, workspace_path TEXT NOT NULL, "
            "pipeline_config TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'registered', "
            "retry_count INTEGER NOT NULL DEFAULT 0, max_retries INTEGER NOT NULL DEFAULT 3, "
            "last_error TEXT, pid INTEGER, scheduled_at TEXT, created_at TEXT NOT NULL, "
            "updated_at TEXT NOT NULL);"
            "CREATE TABLE IF NOT EXISTS projects (id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, "
            "workspace_path TEXT NOT NULL UNIQUE, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);"
        )
        conn.execute(
            "INSERT INTO pipelines VALUES (?, '/ws', 'p.yaml', 'registered', 0, 3, NULL, NULL, "
            "NULL, '2026-01-01Z', '2026-01-01Z')",
            (pipeline_id,),
        )
        conn.execute(
            "INSERT INTO projects VALUES (?, 'project', '/ws', '2026-01-01Z', '2026-01-01Z')",
            (project_id,),
        )
    run_id = _seed_run(writer, pipeline_id=pipeline_id, status="waiting")
    _seed_waiting_node_run(writer, run_id, submitted_at="2026-12-14T10:00:00Z")

    node_run = writer.get_run_with_node_runs(run_id, project_id)["node_runs"][0]
    live_state = writer.list_run_node_run_states(run_id)[0]

    assert node_run["status"] == "waiting_for_batch"
    assert node_run["batch_submitted_at"] == "2026-12-14T10:00:00Z"
    assert live_state["batch_submitted_at"] == "2026-12-14T10:00:00Z"


async def test_the_clock_is_suspended_while_a_node_waits_for_a_batch(registry, writer):
    record = registry.register("/ws", "pipeline.yaml", max_retries=0)
    run_id = _seed_run(writer, record.id)
    runner = PipelineRunner(registry, pipeline_fn=lambda *a, **k: None, run_writer=writer)
    assert await runner._run_is_clock_suspended(run_id) is False

    _seed_waiting_node_run(writer, run_id)

    assert await runner._run_is_clock_suspended(run_id) is True
