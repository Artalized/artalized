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

"""REQ-PIPELINE-131: batch jobs, the `waiting` run status and `waiting_for_batch` node status persist."""

import sqlite3
from pathlib import Path

import tests._helpers as h
from artalized_pipeline.identity import IdentityStore, NodeRunStatus, RunStatus


def _running_run_and_node_run(store: IdentityStore) -> tuple[dict, dict]:
    branch = store.get_or_create_branch("pipe-131", "main")
    run = store.create_run(
        pipeline_id="pipe-131",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-131",
    )
    store.transition_run(run["id"], RunStatus.RUNNING)
    node_run = store.create_node_run(run["id"], "batch_step")
    return run, node_run


def test_migration_admits_waiting_statuses_and_keeps_every_row(tmp_path: Path) -> None:
    db_path = tmp_path / "identity.db"
    IdentityStore(db_path)
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = OFF")
    # Rebuild both tables with the constraints that predate REQ-PIPELINE-131 and without
    # the batch job column, keeping one row in each.
    for table, widened_tail, legacy_tail in (
        ("runs", ", 'waiting')", ")"),
        ("node_runs", ", 'waiting_for_batch')", ")"),
    ):
        table_sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()[0]
        legacy_sql = table_sql.replace(widened_tail, legacy_tail)
        if table == "node_runs":
            legacy_sql = legacy_sql.replace(",\n        batch_job_id                TEXT", "")
        assert legacy_sql != table_sql
        conn.execute(f"DROP TABLE {table}")
        conn.execute(legacy_sql)
    conn.execute("DROP TABLE batch_jobs")
    conn.execute(
        "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
        "dag_snapshot_id, status, start_timestamp) "
        "VALUES ('run-1', 'pipe', 'b-1', 1, 'api', 'snap', 'running', '2026-01-01T00:00:00Z')"
    )
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp, served_model) "
        "VALUES ('nr-1', 'run-1', 'step', 'completed', '2026-01-01T00:00:00Z', 'model-x')"
    )
    conn.commit()
    conn.close()

    IdentityStore(db_path)

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    assert conn.execute("SELECT status FROM runs WHERE id = 'run-1'").fetchone()[0] == "running"
    node_run_row = conn.execute("SELECT * FROM node_runs WHERE id = 'nr-1'").fetchone()
    assert node_run_row["served_model"] == "model-x"
    assert "batch_job_id" in node_run_row.keys()
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute("UPDATE runs SET status = 'waiting' WHERE id = 'run-1'")
    conn.execute("UPDATE node_runs SET status = 'waiting_for_batch' WHERE id = 'nr-1'")
    conn.close()


def test_batch_job_round_trip_create_link_mark_ended(tmp_path: Path) -> None:
    store = h.make_identity_store(tmp_path)
    run, node_run = _running_run_and_node_run(store)
    assert store.run_has_batch_jobs(run["id"]) is False

    job = store.create_batch_job(run["id"], "batch_step", "msgbatch_01", request_count=3)
    store.link_node_run_to_batch_job(node_run["id"], job["id"])
    store.transition_run(run["id"], RunStatus.WAITING)
    store.transition_node_run(node_run["id"], NodeRunStatus.WAITING_FOR_BATCH)

    assert store.run_has_batch_jobs(run["id"]) is True
    assert store.get_batch_job(job["id"])["status"] == "in_progress"
    assert [open_job["id"] for open_job in store.list_open_batch_jobs()] == [job["id"]]
    assert store.get_node_run(node_run["id"])["batch_job_id"] == job["id"]
    waiting = store.find_waiting_batch_node_run(run["id"], "batch_step")
    assert waiting is not None and waiting["id"] == node_run["id"]

    assert store.mark_batch_job_ended(job["id"]) is True
    assert store.mark_batch_job_ended(job["id"]) is False
    ended = store.get_batch_job(job["id"])
    assert ended["status"] == "ended" and ended["ended_at"] is not None
    assert store.list_open_batch_jobs() == []
    assert [listed["id"] for listed in store.list_batch_jobs(run["id"])] == [job["id"]]
