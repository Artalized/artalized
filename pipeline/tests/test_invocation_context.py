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

"""Tests for the invocation-context contract mirror + runs-column persistence."""

import sqlite3

from artalized_pipeline.identity import IdentityStore, OnCapReached, TriggerSource
from artalized_pipeline.invocation_context import SCHEMA_VERSION, InvocationContext


def test_model_roundtrip_and_defaults() -> None:
    ctx = InvocationContext(
        cwd="/w/.worktrees/feat",
        branch="feat",
        worktree="/w/.worktrees/feat",
        repo_root="/w",
        exec_cwd="/w/.worktrees/feat",
    )
    assert InvocationContext.from_json(ctx.to_json()) == ctx
    assert InvocationContext(cwd="/w").schema_version == SCHEMA_VERSION
    assert InvocationContext.from_json(None) is None


def test_identity_store_persists_invocation_context(tmp_path) -> None:
    store = IdentityStore(tmp_path / "state.db")
    branch = store.get_or_create_branch("pipe-1", "main", 4, OnCapReached.QUEUE)
    ctx = InvocationContext(
        cwd="/w/.worktrees/feat",
        branch="feat",
        worktree="/w/.worktrees/feat",
        repo_root="/w",
        exec_cwd="/w/.worktrees/feat",
    )
    run = store.create_run(
        pipeline_id="pipe-1",
        branch_id=branch["id"],
        trigger_source=TriggerSource.API,
        dag_snapshot_id="snap-1",
        invocation_context=ctx.to_json(),
    )
    assert run["invocation_context"] == ctx.to_json()
    fetched = store.get_run(run["id"])
    assert fetched is not None
    assert InvocationContext.from_json(fetched["invocation_context"]) == ctx


def test_identity_store_null_invocation_context_reads_as_no_context(tmp_path) -> None:
    store = IdentityStore(tmp_path / "state.db")
    branch = store.get_or_create_branch("pipe-1", "main", 4, OnCapReached.QUEUE)
    run = store.create_run(
        pipeline_id="pipe-1",
        branch_id=branch["id"],
        trigger_source=TriggerSource.API,
        dag_snapshot_id="snap-1",
    )
    fetched = store.get_run(run["id"])
    assert fetched["invocation_context"] is None
    assert InvocationContext.from_json(fetched["invocation_context"]) is None


def test_identity_store_migration_adds_column_to_legacy_db(tmp_path) -> None:
    db_path = tmp_path / "legacy.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE branches (
            id TEXT PRIMARY KEY, pipeline_id TEXT NOT NULL, branch_name TEXT NOT NULL,
            max_concurrent_runs INTEGER NOT NULL, on_cap_reached TEXT NOT NULL,
            created_at TEXT NOT NULL, UNIQUE (pipeline_id, branch_name)
        );
        CREATE TABLE runs (
            id TEXT PRIMARY KEY, pipeline_id TEXT NOT NULL, branch_id TEXT NOT NULL,
            run_number INTEGER NOT NULL, trigger_source TEXT NOT NULL,
            trigger_metadata TEXT, dag_snapshot_id TEXT NOT NULL, parent_run_id TEXT,
            status TEXT NOT NULL, start_timestamp TEXT NOT NULL, end_timestamp TEXT,
            UNIQUE (pipeline_id, run_number)
        );
        """
    )
    conn.commit()
    conn.close()

    IdentityStore(db_path)
    conn = sqlite3.connect(db_path)
    columns = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
    conn.close()
    assert "invocation_context" in columns
