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

"""Tests for RunMonitorStore (REQ-SERVER-002)."""

import json
import re
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from artalized_server.run_monitor import (
    _URGENCY_BY_NODE_RUN_STATUS,
    REPAIR_DAG_KEY,
    RunMonitorStore,
    ScopeNotFoundError,
    _now_iso8601,
    _retry_max_attempts,
    _sum_run_usage_from_ledger_rows,
    build_sub_dags,
    canonicalize_timestamp,
    canonicalize_timestamp_text,
    fetch_invocation_usage_rows,
    parse_pipeline_dag,
    read_watchdog_repair_reference,
    usage_object_from_node_run_state,
)

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def db_path(tmp_path):
    return tmp_path / "state.db"


@pytest.fixture
def store(db_path):
    return RunMonitorStore(db_path)


def _insert_pipeline_and_project(db_path: Path, pipeline_id: str, project_id: str) -> None:
    """Seed the server-side pipelines and projects tables so project-scope guards pass."""
    workspace = f"/project/{project_id}"
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS pipelines (
            id TEXT PRIMARY KEY,
            workspace_path TEXT NOT NULL,
            pipeline_config TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'registered',
            retry_count INTEGER NOT NULL DEFAULT 0,
            max_retries INTEGER NOT NULL DEFAULT 3,
            last_error TEXT,
            pid INTEGER,
            scheduled_at TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS projects (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            workspace_path TEXT NOT NULL UNIQUE,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
    """)
    conn.execute(
        "INSERT OR IGNORE INTO pipelines "
        "(id, workspace_path, pipeline_config, status, retry_count, max_retries, created_at, updated_at) "
        "VALUES (?, ?, '.artalized/pipelines/dev.yaml', 'registered', 0, 3, '2026-01-01Z', '2026-01-01Z')",
        (pipeline_id, workspace),
    )
    conn.execute(
        "INSERT OR IGNORE INTO projects (id, name, workspace_path, created_at, updated_at) "
        "VALUES (?, ?, ?, '2026-01-01Z', '2026-01-01Z')",
        (project_id, f"project-{project_id[:8]}", workspace),
    )
    conn.commit()
    conn.close()


def _insert_branch(
    db_path: Path, branch_id: str, pipeline_id: str, branch_name: str = "main"
) -> None:
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT OR IGNORE INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, on_cap_reached, created_at) "
        "VALUES (?, ?, ?, 1, 'queue', '2026-01-01Z')",
        (branch_id, pipeline_id, branch_name),
    )
    conn.commit()
    conn.close()


def _insert_run(
    db_path: Path,
    run_id: str,
    pipeline_id: str,
    branch_id: str,
    run_number: int = 1,
    status: str = "running",
    start_timestamp: str = "2026-01-01T00:00:00Z",
    dag_snapshot_id: str = "snap-1",
) -> None:
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO runs "
        "(id, pipeline_id, branch_id, run_number, trigger_source, dag_snapshot_id, status, start_timestamp) "
        "VALUES (?, ?, ?, ?, 'api', ?, ?, ?)",
        (run_id, pipeline_id, branch_id, run_number, dag_snapshot_id, status, start_timestamp),
    )
    conn.commit()
    conn.close()


def _insert_node_run(
    db_path: Path,
    node_run_id: str,
    run_id: str,
    node_id: str,
    status: str = "running",
    start_timestamp: str = "2026-01-01T00:00:01Z",
    failure_reason: str | None = None,
    short_id: str | None = None,
    output: str | None = None,
    output_detail: str | None = None,
    variable_scope: str | None = None,
    failure_diagnostic: str | None = None,
    usage_input_tokens: int | None = None,
    usage_output_tokens: int | None = None,
    usage_cache_creation_tokens: int | None = None,
    usage_cache_read_tokens: int | None = None,
    usage_thinking_tokens: int | None = None,
    reported_cost: float | None = None,
    served_model: str | None = None,
) -> None:
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO node_runs "
        "(id, run_id, node_id, short_id, status, start_timestamp, failure_reason, "
        "output, output_detail, variable_scope, failure_diagnostic, "
        "usage_input_tokens, usage_output_tokens, usage_cache_creation_tokens, "
        "usage_cache_read_tokens, usage_thinking_tokens, reported_cost, served_model) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            node_run_id,
            run_id,
            node_id,
            short_id,
            status,
            start_timestamp,
            failure_reason,
            output,
            output_detail,
            variable_scope,
            failure_diagnostic,
            usage_input_tokens,
            usage_output_tokens,
            usage_cache_creation_tokens,
            usage_cache_read_tokens,
            usage_thinking_tokens,
            reported_cost,
            served_model,
        ),
    )
    conn.commit()
    conn.close()


# ---------------------------------------------------------------------------
# DAG snapshot tests
# ---------------------------------------------------------------------------


def test_save_and_get_dag_snapshot(store):
    nodes = [{"id": "build", "type": "workflow"}, {"id": "test", "type": "script"}]
    edges = [{"source": "build", "target": "test"}]

    snapshot_id = store.save_dag_snapshot("pipeline-1", nodes, edges)

    assert snapshot_id is not None
    result = store.get_dag_snapshot(snapshot_id)
    assert result["id"] == snapshot_id
    assert result["pipeline_id"] == "pipeline-1"
    assert result["nodes"] == nodes
    assert result["edges"] == edges
    assert "created_at" in result


def test_get_dag_snapshot_unknown_returns_none(store):
    assert store.get_dag_snapshot("nonexistent") is None


def test_latest_snapshot_for_pipeline_returns_most_recent(store):
    store.save_dag_snapshot("pipe-x", [{"id": "a", "type": "workflow"}], [])
    snap2 = store.save_dag_snapshot("pipe-x", [{"id": "b", "type": "workflow"}], [])

    latest = store.latest_snapshot_for_pipeline("pipe-x")
    assert latest["id"] == snap2


def test_latest_snapshot_for_pipeline_unknown_returns_none(store):
    assert store.latest_snapshot_for_pipeline("ghost") is None


# ---------------------------------------------------------------------------
# list_runs tests (AC-001, AC-006)
# ---------------------------------------------------------------------------


def test_list_runs_empty(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)

    runs, has_more = store.list_runs(pipeline_id, project_id)
    assert runs == []
    assert has_more is False


def test_list_runs_returns_runs_in_desc_timestamp_order(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])

    _insert_run(
        db_path,
        "run-1",
        pipeline_id,
        branch_id,
        run_number=1,
        start_timestamp="2026-01-01T00:00:00Z",
        dag_snapshot_id=snap_id,
    )
    _insert_run(
        db_path,
        "run-2",
        pipeline_id,
        branch_id,
        run_number=2,
        start_timestamp="2026-01-02T00:00:00Z",
        dag_snapshot_id=snap_id,
    )

    runs, has_more = store.list_runs(pipeline_id, project_id)
    assert [r["id"] for r in runs] == ["run-2", "run-1"]
    assert has_more is False


def test_list_runs_filter_by_branch_name(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_a = str(uuid.uuid4())
    branch_b = str(uuid.uuid4())
    _insert_branch(db_path, branch_a, pipeline_id, "feature")
    _insert_branch(db_path, branch_b, pipeline_id, "main")
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])

    _insert_run(db_path, "r-feature", pipeline_id, branch_a, run_number=1, dag_snapshot_id=snap_id)
    _insert_run(db_path, "r-main", pipeline_id, branch_b, run_number=2, dag_snapshot_id=snap_id)

    runs, _ = store.list_runs(pipeline_id, project_id, branch_name="feature")
    assert [r["id"] for r in runs] == ["r-feature"]


def test_list_runs_filter_by_status(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])

    _insert_run(
        db_path,
        "r-running",
        pipeline_id,
        branch_id,
        run_number=1,
        status="running",
        dag_snapshot_id=snap_id,
    )
    _insert_run(
        db_path,
        "r-completed",
        pipeline_id,
        branch_id,
        run_number=2,
        status="completed",
        dag_snapshot_id=snap_id,
    )

    runs, _ = store.list_runs(pipeline_id, project_id, status="completed")
    assert [r["id"] for r in runs] == ["r-completed"]


def test_list_runs_filter_by_time_range(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])

    _insert_run(
        db_path,
        "r-jan",
        pipeline_id,
        branch_id,
        run_number=1,
        start_timestamp="2026-01-15T00:00:00Z",
        dag_snapshot_id=snap_id,
    )
    _insert_run(
        db_path,
        "r-feb",
        pipeline_id,
        branch_id,
        run_number=2,
        start_timestamp="2026-02-15T00:00:00Z",
        dag_snapshot_id=snap_id,
    )
    _insert_run(
        db_path,
        "r-mar",
        pipeline_id,
        branch_id,
        run_number=3,
        start_timestamp="2026-03-15T00:00:00Z",
        dag_snapshot_id=snap_id,
    )

    runs, _ = store.list_runs(
        pipeline_id,
        project_id,
        since="2026-01-15T00:00:00Z",
        until="2026-02-15T00:00:00Z",
    )
    assert {r["id"] for r in runs} == {"r-jan", "r-feb"}


def test_list_runs_whole_second_boundary_inclusive(store, db_path):
    """bug-003: a run stored at an exact whole second (the way `_now_iso8601`
    now renders it, `...:00.000000Z`) is included by inclusive `since`/`until`
    bounds at that same instant, and a run half a second later is excluded by
    the upper bound. Bounds are normalized through the shared canonicalizer,
    exactly as the API layer does -- proving the store + canonicalizer contract
    yields temporally-correct inclusive filtering at the whole-second boundary."""
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])

    _insert_run(
        db_path,
        "r-boundary",
        pipeline_id,
        branch_id,
        run_number=1,
        start_timestamp=canonicalize_timestamp_text("2026-06-01T05:00:00Z"),
        dag_snapshot_id=snap_id,
    )
    _insert_run(
        db_path,
        "r-after",
        pipeline_id,
        branch_id,
        run_number=2,
        start_timestamp="2026-06-01T05:00:00.500000Z",
        dag_snapshot_id=snap_id,
    )

    runs, _ = store.list_runs(
        pipeline_id,
        project_id,
        since=canonicalize_timestamp_text("2026-06-01T05:00:00Z"),
        until=canonicalize_timestamp_text("2026-06-01T05:00:00Z"),
    )
    assert {r["id"] for r in runs} == {"r-boundary"}


# ---------------------------------------------------------------------------
# Canonical stored-timestamp contract (bug-003 / arch-002)
# ---------------------------------------------------------------------------


def test_canonicalize_timestamp_renders_fixed_width_microseconds():
    """A whole-second instant renders with an explicit `.000000` microseconds
    field so lexicographic text order equals chronological order (bug-003)."""
    whole = datetime(2026, 6, 1, 5, 0, 0, tzinfo=timezone.utc)
    sub = datetime(2026, 6, 1, 5, 0, 0, 1, tzinfo=timezone.utc)

    assert canonicalize_timestamp(whole) == "2026-06-01T05:00:00.000000Z"
    assert canonicalize_timestamp(sub) == "2026-06-01T05:00:00.000001Z"
    # Fixed width guarantees the whole-second value sorts BEFORE the sub-second
    # one -- the ordering property the raw variable-width rendering inverted.
    assert canonicalize_timestamp(whole) < canonicalize_timestamp(sub)


def test_canonicalize_timestamp_normalizes_naive_and_offset_to_utc():
    """Tz-naive input is assumed UTC; a numeric offset is converted to UTC."""
    naive = datetime(2026, 6, 1, 5, 0, 0)
    plus_two = datetime(2026, 6, 1, 7, 0, 0, tzinfo=timezone(timedelta(hours=2)))

    assert canonicalize_timestamp(naive) == "2026-06-01T05:00:00.000000Z"
    assert canonicalize_timestamp(plus_two) == "2026-06-01T05:00:00.000000Z"


def test_canonicalize_timestamp_text_normalizes_bounds():
    """Every valid ISO-8601 bound form collapses to the one canonical rendering;
    a malformed value returns None so the API layer can emit an AC-005 error."""
    canonical = "2026-06-01T05:00:00.000000Z"
    assert canonicalize_timestamp_text("2026-06-01T05:00:00Z") == canonical
    assert canonicalize_timestamp_text("2026-06-01T05:00:00+00:00") == canonical
    assert canonicalize_timestamp_text("2026-06-01T07:00:00+02:00") == canonical
    assert canonicalize_timestamp_text("banana") is None


def test_now_iso8601_emits_fixed_width_microseconds():
    """`_now_iso8601` backs every stored timestamp; it must always render a
    6-digit microseconds field so a run started at an exact whole second cannot
    mis-sort against sub-second runs (bug-003 root cause)."""
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z", _now_iso8601())


def test_list_runs_pagination_has_more(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])

    for i in range(5):
        _insert_run(
            db_path,
            f"run-{i}",
            pipeline_id,
            branch_id,
            run_number=i + 1,
            start_timestamp=f"2026-01-0{i + 1}T00:00:00Z",
            dag_snapshot_id=snap_id,
        )

    runs, has_more = store.list_runs(pipeline_id, project_id, page=0, page_size=3)
    assert len(runs) == 3
    assert has_more is True

    runs2, has_more2 = store.list_runs(pipeline_id, project_id, page=1, page_size=3)
    assert len(runs2) == 2
    assert has_more2 is False


def test_list_runs_project_scope_enforcement(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    _insert_run(db_path, "run-x", pipeline_id, branch_id, dag_snapshot_id=snap_id)

    # Different project_id should return no runs.
    runs, _ = store.list_runs(pipeline_id, "wrong-project-id")
    assert runs == []


# ---------------------------------------------------------------------------
# get_run_with_node_runs tests (AC-002)
# ---------------------------------------------------------------------------


def test_get_run_with_node_runs_found(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-1", run_id, "build", status="completed")
    _insert_node_run(db_path, "nr-2", run_id, "test", status="running")

    result = store.get_run_with_node_runs(run_id, project_id)

    assert result is not None
    assert result["id"] == run_id
    assert len(result["node_runs"]) == 2
    node_run_ids = {nr["id"] for nr in result["node_runs"]}
    assert node_run_ids == {"nr-1", "nr-2"}


def test_get_run_with_node_runs_includes_the_variable_scope(store, db_path):
    # REQ-PIPELINE-030 arch-002: the variable namespace a node's inputs and
    # outputs were written under is part of the public node-run shape. A node
    # inside a subpipeline is recorded under the parent's bare run_id, so the
    # scope is the only way an API consumer can address its variables.
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(
        db_path,
        "nr-parent",
        run_id,
        "sub",
        status="completed",
        variable_scope=run_id,
    )
    _insert_node_run(
        db_path,
        "nr-inner",
        run_id,
        "check",
        status="completed",
        variable_scope=f"{run_id}/sub",
    )
    # A row written before the column existed carries NULL, meaning the bare run id.
    _insert_node_run(db_path, "nr-legacy", run_id, "build", status="completed")

    result = store.get_run_with_node_runs(run_id, project_id)

    by_id = {nr["id"]: nr for nr in result["node_runs"]}
    assert by_id["nr-parent"]["variable_scope"] == run_id
    assert by_id["nr-inner"]["variable_scope"] == f"{run_id}/sub"
    assert by_id["nr-legacy"]["variable_scope"] is None


def test_get_run_with_node_runs_includes_failure_diagnostic(store, db_path):
    # REQ-PIPELINE-072: the composed failed-node diagnostic payload is a
    # column on `node_runs`, mirrored between the pipeline engine and the
    # server per the two-writer convention -- `runs.get` (and, through it,
    # the public API and the UI's failed-node view) must surface it exactly
    # as the engine persisted it, without recomposing anything server-side.
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    diagnostic_json = (
        '{"node_id": "deploy", "node_type": "script", '
        '"declared_inputs": [], "declared_outputs": [], '
        '"granted_capabilities": [], "configuration_finding": false}'
    )
    _insert_node_run(
        db_path,
        "nr-failed",
        run_id,
        "deploy",
        status="failed",
        failure_reason="deploy failed",
        failure_diagnostic=diagnostic_json,
    )
    _insert_node_run(db_path, "nr-ok", run_id, "build", status="completed")

    result = store.get_run_with_node_runs(run_id, project_id)

    by_id = {nr["id"]: nr for nr in result["node_runs"]}
    assert by_id["nr-failed"]["failure_diagnostic"] == diagnostic_json
    assert by_id["nr-ok"]["failure_diagnostic"] is None


def test_get_run_with_node_runs_includes_usage_object_and_served_model(store, db_path):
    # REQ-PIPELINE-076 AC-002: usage is a nested object with every member
    # explicit, plus a top-level served_model, never omitted -- a client
    # never has to distinguish "old row" from "no usage reported".
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(
        db_path,
        "nr-usage",
        run_id,
        "agent",
        status="completed",
        usage_input_tokens=100,
        usage_output_tokens=50,
        usage_cache_creation_tokens=10,
        usage_cache_read_tokens=5,
        usage_thinking_tokens=2,
        reported_cost=0.05,
        served_model="claude-sonnet-5",
    )
    _insert_node_run(db_path, "nr-no-usage", run_id, "build", status="completed")

    result = store.get_run_with_node_runs(run_id, project_id)

    by_id = {nr["id"]: nr for nr in result["node_runs"]}
    with_usage = by_id["nr-usage"]
    assert with_usage["usage"] == {
        "input_tokens": 100,
        "output_tokens": 50,
        "cache_creation_tokens": 10,
        "cache_read_tokens": 5,
        "thinking_tokens": 2,
        "reported_cost": 0.05,
        "cache_lapse": None,
    }
    assert with_usage["served_model"] == "claude-sonnet-5"

    without_usage = by_id["nr-no-usage"]
    assert without_usage["usage"] == {
        "input_tokens": None,
        "output_tokens": None,
        "cache_creation_tokens": None,
        "cache_read_tokens": None,
        "thinking_tokens": None,
        "reported_cost": None,
        "cache_lapse": None,
    }
    assert without_usage["served_model"] is None


def _insert_usage_row(
    db_path: Path,
    *,
    usage_id: str,
    run_id: str,
    node_run_id: str,
    node_id: str,
    attempt_number: int = 1,
    invocation_kind: str = "agent_node",
    outcome_status: str = "success",
    usage_reported: bool = True,
    usage_input_tokens: int | None = None,
    usage_output_tokens: int | None = None,
    usage_cache_creation_tokens: int | None = None,
    usage_cache_read_tokens: int | None = None,
    usage_thinking_tokens: int | None = None,
    reported_cost: float | None = None,
    served_model: str | None = None,
    toplevel_input_tokens: int | None = None,
    toplevel_output_tokens: int | None = None,
    toplevel_cost: float | None = None,
    cache_lapse: tuple[str, float, int] | None = None,
    created_at: str = "2026-01-01T00:00:01Z",
) -> None:
    """Insert one `node_run_usage` ledger row directly (REQ-PIPELINE-082).

    The ledger, not `node_runs.usage_*`, is now the source of truth read by
    `get_run_with_node_runs`/`list_run_node_run_states` -- tests exercising
    the usage-shaping helpers write ledger rows here rather than the old
    `node_runs` cache columns.
    """
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO node_run_usage ("
        "id, run_id, node_run_id, node_id, attempt_number, "
        "invocation_kind, outcome_status, usage_reported, "
        "usage_input_tokens, usage_output_tokens, "
        "usage_cache_creation_tokens, usage_cache_read_tokens, "
        "usage_thinking_tokens, reported_cost, served_model, "
        "toplevel_input_tokens, toplevel_output_tokens, toplevel_cost, "
        "cache_lapse_predecessor, cache_lapse_elapsed_seconds, "
        "cache_lapse_ttl_seconds, created_at"
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            usage_id,
            run_id,
            node_run_id,
            node_id,
            attempt_number,
            invocation_kind,
            outcome_status,
            1 if usage_reported else 0,
            usage_input_tokens,
            usage_output_tokens,
            usage_cache_creation_tokens,
            usage_cache_read_tokens,
            usage_thinking_tokens,
            reported_cost,
            served_model,
            toplevel_input_tokens,
            toplevel_output_tokens,
            toplevel_cost,
            cache_lapse[0] if cache_lapse else None,
            cache_lapse[1] if cache_lapse else None,
            cache_lapse[2] if cache_lapse else None,
            created_at,
        ),
    )
    conn.commit()
    conn.close()


def test_get_run_with_node_runs_usage_total_sums_non_null_figures(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-1", run_id, "agent-1", status="completed")
    _insert_node_run(db_path, "nr-2", run_id, "agent-2", status="completed")
    _insert_node_run(db_path, "nr-3", run_id, "build", status="completed")
    _insert_usage_row(
        db_path,
        usage_id="u-1",
        run_id=run_id,
        node_run_id="nr-1",
        node_id="agent-1",
        usage_input_tokens=100,
        usage_output_tokens=50,
        reported_cost=0.05,
    )
    _insert_usage_row(
        db_path,
        usage_id="u-2",
        run_id=run_id,
        node_run_id="nr-2",
        node_id="agent-2",
        usage_input_tokens=10,
        usage_output_tokens=5,
        reported_cost=0.01,
    )

    result = store.get_run_with_node_runs(run_id, project_id)

    assert result["usage_total"]["input_tokens"] == 110
    assert result["usage_total"]["output_tokens"] == 55
    assert result["usage_total"]["reported_cost"] == pytest.approx(0.06)


def test_get_run_with_node_runs_usage_total_none_when_nothing_reported(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-1", run_id, "build", status="completed")

    result = store.get_run_with_node_runs(run_id, project_id)

    assert result["usage_total"] is None


def test_get_run_with_node_runs_project_scope_mismatch_still_returns_none(store, db_path):
    # Existing guard (AC-002 pre-condition) must stay unbroken by the usage
    # additions above.
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-1", run_id, "build", status="completed")

    result = store.get_run_with_node_runs(run_id, str(uuid.uuid4()))

    assert result is None


def test_get_run_with_node_runs_usage_total_equals_sum_of_ledger_rows(store, db_path):
    """REQ-PIPELINE-082 AC-003: `usage_total` is the ledger's own SUM, and a
    retried node's several attempts each count once, exactly as recorded."""
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-1", run_id, "agent-1", status="completed")
    # Two attempts of the same node run (a schema-invalid-output retry) each
    # append their own row.
    _insert_usage_row(
        db_path,
        usage_id="u-1",
        run_id=run_id,
        node_run_id="nr-1",
        node_id="agent-1",
        attempt_number=1,
        outcome_status="error",
        usage_input_tokens=10,
        usage_output_tokens=5,
    )
    _insert_usage_row(
        db_path,
        usage_id="u-2",
        run_id=run_id,
        node_run_id="nr-1",
        node_id="agent-1",
        attempt_number=2,
        usage_input_tokens=20,
        usage_output_tokens=8,
    )

    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        rows = fetch_invocation_usage_rows(conn, run_id)

    result = store.get_run_with_node_runs(run_id, project_id)

    assert result["usage_total"]["input_tokens"] == 30
    assert result["usage_total"]["output_tokens"] == 13
    assert result["usage_total"] == _sum_run_usage_from_ledger_rows(rows)

    node_run = result["node_runs"][0]
    assert node_run["invocation_count"] == 2
    assert [inv["attempt_number"] for inv in node_run["invocations"]] == [1, 2]
    assert node_run["invocations"][0]["outcome_status"] == "error"
    assert node_run["usage"]["input_tokens"] == 30


def test_get_run_with_node_runs_usage_reported_false_stays_none_not_zero(store, db_path):
    """AC-002: a row with `usage_reported = 0` contributes nothing -- not a
    measured zero -- to either the per-node or the run-level aggregate."""
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-1", run_id, "agent-1", status="completed")
    _insert_usage_row(
        db_path,
        usage_id="u-1",
        run_id=run_id,
        node_run_id="nr-1",
        node_id="agent-1",
        usage_reported=False,
    )

    result = store.get_run_with_node_runs(run_id, project_id)

    node_run = result["node_runs"][0]
    assert node_run["invocation_count"] == 1
    assert node_run["usage"]["input_tokens"] is None
    assert result["usage_total"] is None


def test_runs_get_and_ws_frame_usage_shapes_agree(store, db_path):
    """AC-004 parity: `runs.get`'s per-node `usage` and the
    `node_run_state_changed` frame's `usage` (built from the same ledger
    rows) must be byte-for-byte the same shape."""
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-1", run_id, "agent-1", status="completed")
    _insert_usage_row(
        db_path,
        usage_id="u-1",
        run_id=run_id,
        node_run_id="nr-1",
        node_id="agent-1",
        usage_input_tokens=42,
        usage_output_tokens=7,
        served_model="claude-sonnet-5",
    )

    run_result = store.get_run_with_node_runs(run_id, project_id)
    node_run = run_result["node_runs"][0]

    states = store.list_run_node_run_states(run_id)
    entry = next(s for s in states if s["id"] == "nr-1")
    frame_usage = usage_object_from_node_run_state(entry, entry.get("ledger_rows"))

    assert frame_usage == node_run["usage"]


def _seed_lapse_run(store, db_path, lapse):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-1", run_id, "agent-1", status="completed")
    _insert_usage_row(
        db_path,
        usage_id="u-1",
        run_id=run_id,
        node_run_id="nr-1",
        node_id="agent-1",
        usage_input_tokens=42,
        usage_output_tokens=7,
        cache_lapse=lapse,
    )
    return run_id, project_id


def test_usage_payload_carries_cache_lapse_when_set(store, db_path):
    # REQ-PIPELINE-089 AC-002/AC-003: lapse is named, with elapsed and TTL, and
    # is identical on runs.get and the live frame.
    run_id, project_id = _seed_lapse_run(store, db_path, ("planner", 412.5, 300))

    node_run = store.get_run_with_node_runs(run_id, project_id)["node_runs"][0]
    entry = next(s for s in store.list_run_node_run_states(run_id) if s["id"] == "nr-1")
    frame_usage = usage_object_from_node_run_state(entry, entry.get("ledger_rows"))

    expected = {
        "predecessor": "planner",
        "elapsed_seconds": 412.5,
        "effective_ttl_seconds": 300,
    }
    assert node_run["usage"]["cache_lapse"] == expected
    assert frame_usage == node_run["usage"]


def test_usage_payload_cache_lapse_null_without_lapse(store, db_path):
    run_id, project_id = _seed_lapse_run(store, db_path, None)

    node_run = store.get_run_with_node_runs(run_id, project_id)["node_runs"][0]

    assert node_run["usage"]["cache_lapse"] is None


def test_usage_total_excludes_cache_lapse(store, db_path):
    run_id, project_id = _seed_lapse_run(store, db_path, ("planner", 400.0, 300))

    result = store.get_run_with_node_runs(run_id, project_id)

    assert "cache_lapse" not in result["usage_total"]


def test_get_run_with_node_runs_includes_output_and_detail(store, db_path):
    # REQ-PIPELINE-057 AC-001: per-node output + detail surface through the
    # run/node read path for completed nodes across types.
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(
        db_path,
        "nr-script",
        run_id,
        "build",
        status="completed",
        output="hello\n",
        output_detail='{"kind": "script"}',
    )
    _insert_node_run(
        db_path,
        "nr-agent",
        run_id,
        "draft",
        status="completed",
        output="agent transcript",
        output_detail='{"kind": "agent"}',
    )
    _insert_node_run(
        db_path,
        "nr-logic",
        run_id,
        "route",
        status="completed",
        output="approve",
        output_detail='{"kind": "logic", "selected_channel": "approve", "criteria": "Is it safe?"}',
    )

    result = store.get_run_with_node_runs(run_id, project_id)

    by_id = {nr["id"]: nr for nr in result["node_runs"]}
    assert by_id["nr-script"]["output"] == "hello\n"
    assert by_id["nr-script"]["output_detail"] == '{"kind": "script"}'
    assert by_id["nr-agent"]["output"] == "agent transcript"
    assert by_id["nr-logic"]["output"] == "approve"
    assert "criteria" in by_id["nr-logic"]["output_detail"]


def _insert_output_chunk(
    db_path: Path,
    chunk_id: str,
    node_run_id: str,
    run_id: str,
    seq: int,
    content: str,
    stream: str = "stdout",
    created_at: str = "2026-01-01T00:00:02Z",
) -> None:
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO node_run_output_chunks "
        "(id, node_run_id, run_id, seq, stream, content, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        (chunk_id, node_run_id, run_id, seq, stream, content, created_at),
    )
    conn.commit()
    conn.close()


def test_get_run_with_node_runs_folds_output_chunks(store, db_path):
    # REQ-PIPELINE-058 AC-005: a run opened after completion replays the full
    # persisted incremental agent stream via node_runs[*].output_chunks.
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-agent", run_id, "draft", status="completed")
    _insert_output_chunk(db_path, "c-1", "nr-agent", run_id, 0, "thinking...")
    _insert_output_chunk(db_path, "c-2", "nr-agent", run_id, 1, "tool: read")

    result = store.get_run_with_node_runs(run_id, project_id)

    by_id = {nr["id"]: nr for nr in result["node_runs"]}
    assert by_id["nr-agent"]["output_chunks"] == ["thinking...", "tool: read"]


def test_get_run_with_node_runs_bounds_output_chunks_per_node(store, db_path):
    # bug-013: the run overview must not load a node's entire persisted
    # transcript -- only the most recent
    # `_MAX_OUTPUT_CHUNKS_PER_NODE_IN_RUN_OVERVIEW` chunks, in original seq
    # order, so a long agent run does not dominate the monitor's first-paint
    # payload. Full transcript replay for an inspected node still goes
    # through `list_output_chunks_for_node_run`, which is unbounded.
    from artalized_server.run_monitor import (
        _MAX_OUTPUT_CHUNKS_PER_NODE_IN_RUN_OVERVIEW,
    )

    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-agent", run_id, "draft", status="completed")
    total_chunks = _MAX_OUTPUT_CHUNKS_PER_NODE_IN_RUN_OVERVIEW + 10
    for seq in range(total_chunks):
        _insert_output_chunk(db_path, f"c-{seq}", "nr-agent", run_id, seq, f"chunk {seq}")

    result = store.get_run_with_node_runs(run_id, project_id)

    by_id = {nr["id"]: nr for nr in result["node_runs"]}
    folded = by_id["nr-agent"]["output_chunks"]
    assert len(folded) == _MAX_OUTPUT_CHUNKS_PER_NODE_IN_RUN_OVERVIEW
    # Kept the most recent chunks, in ascending seq order.
    expected_first_kept_seq = total_chunks - _MAX_OUTPUT_CHUNKS_PER_NODE_IN_RUN_OVERVIEW
    assert folded[0] == f"chunk {expected_first_kept_seq}"
    assert folded[-1] == f"chunk {total_chunks - 1}"

    # Full transcript is still reachable via the unbounded per-node endpoint.
    full = store.list_output_chunks_for_node_run("nr-agent")
    assert len(full) == total_chunks


def _seed_run_for_wire(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    return run_id, project_id


def test_get_run_with_node_runs_serves_last_output_at_per_node_run(store, db_path):
    # REQ-CLI-035: newest chunk time per node run, headline chunks included,
    # independent of the per-node chunk cap; null when the node run has no chunk.
    run_id, project_id = _seed_run_for_wire(store, db_path)
    _insert_node_run(db_path, "nr-talk", run_id, "draft", status="running")
    _insert_node_run(db_path, "nr-quiet", run_id, "wait", status="running")
    _insert_output_chunk(
        db_path, "c-1", "nr-talk", run_id, 0, "a", created_at="2026-01-01T00:00:05Z"
    )
    _insert_output_chunk(
        db_path,
        "c-2",
        "nr-talk",
        run_id,
        1,
        "b",
        stream="headline",
        created_at="2026-01-01T00:00:09Z",
    )
    _insert_output_chunk(
        db_path, "c-3", "nr-talk", run_id, 2, "c", created_at="2026-01-01T00:00:07Z"
    )

    result = store.get_run_with_node_runs(run_id, project_id)

    by_id = {nr["id"]: nr for nr in result["node_runs"]}
    assert by_id["nr-talk"]["last_output_at"] == "2026-01-01T00:00:09Z"
    assert "last_output_at" in by_id["nr-quiet"]
    assert by_id["nr-quiet"]["last_output_at"] is None


def test_get_run_with_node_runs_serves_the_recorded_watchdog_state(store, db_path):
    # REQ-CLI-035: the persisted `runs.watchdog_state` JSON is served as an object.
    run_id, project_id = _seed_run_for_wire(store, db_path)
    conn = sqlite3.connect(db_path)
    conn.execute(
        "UPDATE runs SET watchdog_state = ? WHERE id = ?",
        ('{"active": false, "enabled": true, "inactive_reason": "pack_absent"}', run_id),
    )
    conn.commit()
    conn.close()

    result = store.get_run_with_node_runs(run_id, project_id)

    assert result["watchdog"] == {
        "enabled": True,
        "active": False,
        "inactive_reason": "pack_absent",
    }


def test_get_run_with_node_runs_watchdog_is_null_when_never_recorded(store, db_path):
    # REQ-CLI-035: a run recorded before the column existed, or with no watchdog
    # block, serves the key as null rather than omitting it.
    run_id, project_id = _seed_run_for_wire(store, db_path)

    result = store.get_run_with_node_runs(run_id, project_id)

    assert "watchdog" in result
    assert result["watchdog"] is None


def test_get_run_with_node_runs_does_not_fold_chunks_for_running_node(store, db_path):
    # bug-002: a still-`running` node's partial chunks must NOT be folded into
    # output_chunks. Folding them populates nodeOutputs in the UI for a running
    # node, which freezes the detail pane at the partial transcript and drops
    # all subsequent genuinely-live chunks. The running node must rely purely on
    # the live websocket channel; output_chunks stays empty until it is terminal.
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-running", run_id, "draft", status="running")
    _insert_node_run(db_path, "nr-done", run_id, "review", status="completed")
    _insert_output_chunk(db_path, "c-r0", "nr-running", run_id, 0, "partial 0")
    _insert_output_chunk(db_path, "c-r1", "nr-running", run_id, 1, "partial 1")
    _insert_output_chunk(db_path, "c-d0", "nr-done", run_id, 0, "final 0")

    result = store.get_run_with_node_runs(run_id, project_id)

    by_id = {nr["id"]: nr for nr in result["node_runs"]}
    # Running node: chunks withheld so the UI attaches to the live channel.
    assert by_id["nr-running"]["output_chunks"] == []
    # Terminal node: chunks folded for replay (bug-001 path stays intact).
    assert by_id["nr-done"]["output_chunks"] == ["final 0"]


def test_fail_node_runs_for_run_leaves_skipped_untouched(store, db_path):
    # REQ-PIPELINE-021: `skipped` is terminal. Orphan recovery (which fails all
    # non-terminal node_runs of a crashed run) must not resurrect a pruned node
    # as `failed`.
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-running", run_id, "draft", status="running")
    _insert_node_run(db_path, "nr-skipped", run_id, "gated", status="skipped")

    updated = store.fail_node_runs_for_run(run_id, failure_reason="crash")

    # Only the running row is failed; the skipped row is left terminal.
    assert updated == 1
    result = store.get_run_with_node_runs(run_id, project_id)
    by_id = {nr["id"]: nr for nr in result["node_runs"]}
    assert by_id["nr-running"]["status"] == "failed"
    assert by_id["nr-skipped"]["status"] == "skipped"


def test_get_run_with_node_runs_folds_chunks_for_cancelled_node(store, db_path):
    # arch-002: a `cancelled` node-run is terminal (in _TERMINAL_NODE_RUN_STATUSES)
    # and its partial chunks must be folded into output_chunks for replay, exactly
    # like completed/failed. This pins the server fold set: `cancelled` folds. The
    # UI mirrors this by treating DagNodeState.cancelled as terminal so the
    # replayed frames are dropped (single-render), not re-accumulated.
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-cancelled", run_id, "draft", status="cancelled")
    _insert_output_chunk(db_path, "c-c0", "nr-cancelled", run_id, 0, "partial 0")
    _insert_output_chunk(db_path, "c-c1", "nr-cancelled", run_id, 1, "partial 1")

    result = store.get_run_with_node_runs(run_id, project_id)

    by_id = {nr["id"]: nr for nr in result["node_runs"]}
    assert by_id["nr-cancelled"]["output_chunks"] == ["partial 0", "partial 1"]


def test_get_run_with_node_runs_excludes_headline_chunks_from_fold(store, db_path):
    # Headline chunks are per-node progress metadata, not transcript text:
    # the runs.get fold drops the stream discriminator, so folding them would
    # interleave progress one-liners with the agent's reasoning transcript.
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-agent", run_id, "draft", status="completed")
    _insert_output_chunk(
        db_path, "c-h0", "nr-agent", run_id, 0, "Drafting summary", stream="headline"
    )
    _insert_output_chunk(db_path, "c-s0", "nr-agent", run_id, 1, "thinking...")
    _insert_output_chunk(db_path, "c-s1", "nr-agent", run_id, 2, "tool: read")

    result = store.get_run_with_node_runs(run_id, project_id)

    by_id = {nr["id"]: nr for nr in result["node_runs"]}
    assert by_id["nr-agent"]["output_chunks"] == ["thinking...", "tool: read"]


def test_get_run_with_node_runs_carries_run_result(store, db_path):
    # The engine-resolved run result is part of the runs.get run object so
    # clients render the final output without re-deriving the traversal.
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    conn = sqlite3.connect(db_path)
    conn.execute("UPDATE runs SET result = ? WHERE id = ?", ("the summary", run_id))
    conn.commit()
    conn.close()

    result = store.get_run_with_node_runs(run_id, project_id)

    assert result["result"] == "the summary"


def test_list_output_chunks_for_run_replay(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-agent", run_id, "draft", status="completed")
    _insert_output_chunk(db_path, "c-0", "nr-agent", run_id, 0, "x")
    _insert_output_chunk(db_path, "c-1", "nr-agent", run_id, 1, "y")

    chunks = store.list_output_chunks_for_run(run_id)

    assert [c["content"] for c in chunks] == ["x", "y"]


def test_get_run_with_node_runs_unknown_run_returns_none(store, db_path):
    project_id = str(uuid.uuid4())
    assert store.get_run_with_node_runs("nonexistent", project_id) is None


def test_get_run_with_node_runs_wrong_project_returns_none(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)

    assert store.get_run_with_node_runs(run_id, "wrong-project") is None


# ---------------------------------------------------------------------------
# get_dag_with_states tests (AC-003)
# ---------------------------------------------------------------------------


def test_get_dag_with_states_annotates_nodes(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    nodes = [{"id": "build", "type": "workflow"}, {"id": "test", "type": "workflow"}]
    edges = [{"source": "build", "target": "test"}]
    snap_id = store.save_dag_snapshot(pipeline_id, nodes, edges)

    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-build", run_id, "build", status="completed")

    dag = store.get_dag_with_states(run_id, project_id)

    assert dag is not None
    assert dag["run_id"] == run_id
    node_map = {n["id"]: n for n in dag["nodes"]}
    assert node_map["build"]["run_state"] == "completed"
    # "test" node has no node run record — run_state must be None (not omitted).
    assert "run_state" in node_map["test"]
    assert node_map["test"]["run_state"] is None
    assert dag["edges"] == edges


def test_get_dag_with_states_unknown_run_returns_none(store, db_path):
    assert store.get_dag_with_states("no-run", "no-project") is None


def test_get_dag_with_states_includes_failure_reason_for_failed_nodes(store, db_path):
    # REQ-SERVER-016 follow-on: the DAG response carries failure_reason per
    # node so the monitor pane can render the error string for failed
    # nodes instead of the "No output recorded" empty state.
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    nodes = [
        {"id": "build", "type": "workflow"},
        {"id": "deploy", "type": "workflow"},
    ]
    snap_id = store.save_dag_snapshot(pipeline_id, nodes, [])

    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-build", run_id, "build", status="completed")
    _insert_node_run(
        db_path,
        "nr-deploy",
        run_id,
        "deploy",
        status="failed",
        failure_reason="[Errno 2] No such file or directory: 'noop'",
    )

    dag = store.get_dag_with_states(run_id, project_id)

    assert dag is not None
    node_map = {n["id"]: n for n in dag["nodes"]}
    assert node_map["build"]["failure_reason"] is None
    assert node_map["deploy"]["failure_reason"] == "[Errno 2] No such file or directory: 'noop'"


def test_get_dag_with_states_matches_uuid_storage_key_via_short_id(store, db_path):
    """REQ-PIPELINE-029 AC-003: when the engine stores node_runs.node_id as a
    UUID (because the YAML node declared a `uuid:` sibling), the DAG state
    overlay must still annotate the snapshot's short-ID-keyed nodes by
    joining on short_id."""
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    # DAG snapshot is keyed by short ID (what parse_pipeline_dag writes).
    nodes = [
        {"id": "build", "type": "workflow"},
        {"id": "test", "type": "workflow"},
    ]
    edges = [{"source": "build", "target": "test"}]
    snap_id = store.save_dag_snapshot(pipeline_id, nodes, edges)

    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    # Engine writes the UUID storage key as node_id with short_id alongside.
    build_uuid = "11111111-1111-4111-8111-111111111111"
    test_uuid = "22222222-2222-4222-8222-222222222222"
    _insert_node_run(
        db_path,
        "nr-build",
        run_id,
        build_uuid,
        status="completed",
        short_id="build",
    )
    _insert_node_run(
        db_path,
        "nr-test",
        run_id,
        test_uuid,
        status="running",
        short_id="test",
    )

    dag = store.get_dag_with_states(run_id, project_id)

    assert dag is not None
    node_map = {n["id"]: n for n in dag["nodes"]}
    # Both nodes must surface their run state — without short_id-aware lookup,
    # both would render as never-executed because nodes[].id is "build"/"test"
    # while node_runs.node_id is the UUID.
    assert node_map["build"]["run_state"] == "completed"
    assert node_map["test"]["run_state"] == "running"


# ---------------------------------------------------------------------------
# State polling helpers (AC-007)
# ---------------------------------------------------------------------------


def test_list_pipeline_run_states(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    _insert_run(
        db_path,
        "run-a",
        pipeline_id,
        branch_id,
        run_number=1,
        status="running",
        dag_snapshot_id=snap_id,
    )
    _insert_run(
        db_path,
        "run-b",
        pipeline_id,
        branch_id,
        run_number=2,
        status="completed",
        dag_snapshot_id=snap_id,
    )

    states = store.list_pipeline_run_states(pipeline_id)
    state_map = {s["id"]: s["status"] for s in states}
    assert state_map == {"run-a": "running", "run-b": "completed"}
    # REQ-UI-099 bug-003: the run number rides along for the broadcast.
    assert {s["id"]: s["run_number"] for s in states} == {"run-a": 1, "run-b": 2}
    # REQ-UI-023 FB-009: every entry carries failure_reason (NULL when the
    # run has not failed). Subscribers consume this on `run_state_changed`
    # to render a failure banner without re-fetching the run row.
    assert all("failure_reason" in s for s in states)
    assert all(s["failure_reason"] is None for s in states)


def test_list_pipeline_run_states_includes_failure_reason(store, db_path):
    """REQ-UI-023 FB-009: failed runs surface their failure_reason."""
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    _insert_run(
        db_path,
        "run-failed",
        pipeline_id,
        branch_id,
        run_number=1,
        status="failed",
        dag_snapshot_id=snap_id,
    )
    # Stamp a failure_reason directly on the failed row.
    conn = sqlite3.connect(db_path)
    conn.execute(
        "UPDATE runs SET failure_reason = ? WHERE id = ?",
        ("config_error: schema validation failed", "run-failed"),
    )
    conn.commit()
    conn.close()

    states = store.list_pipeline_run_states(pipeline_id)
    assert len(states) == 1
    assert states[0]["status"] == "failed"
    assert states[0]["failure_reason"] == ("config_error: schema validation failed")


def test_list_run_node_run_states(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-1", run_id, "build", status="completed")
    _insert_node_run(db_path, "nr-2", run_id, "test", status="running")

    states = store.list_run_node_run_states(run_id)
    state_map = {s["id"]: s["status"] for s in states}
    assert state_map == {"nr-1": "completed", "nr-2": "running"}


def test_list_project_run_states(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    _insert_run(
        db_path,
        "run-proj-1",
        pipeline_id,
        branch_id,
        run_number=1,
        status="running",
        dag_snapshot_id=snap_id,
    )

    states = store.list_project_run_states(project_id)
    assert len(states) == 1
    assert states[0]["id"] == "run-proj-1"
    assert states[0]["pipeline_id"] == pipeline_id
    assert states[0]["run_number"] == 1
    assert states[0]["status"] == "running"
    # REQ-UI-023 FB-009: failure_reason is exposed even when null so
    # subscribers always have the field available on `run_state_changed`.
    assert states[0]["failure_reason"] is None


def test_list_project_run_states_wrong_project(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    _insert_run(db_path, "run-proj-2", pipeline_id, branch_id, dag_snapshot_id=snap_id)

    states = store.list_project_run_states("wrong-project-id")
    assert states == []


# ---------------------------------------------------------------------------
# Node-run / node-name resolution tests (REQ-UI-014 AC-005)
# ---------------------------------------------------------------------------


def test_list_run_node_run_states_includes_node_id(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    _insert_run(db_path, "run-1", pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-build", "run-1", "build", status="running")
    _insert_node_run(db_path, "nr-test", "run-1", "test", status="pending")

    states = store.list_run_node_run_states("run-1")
    by_id = {s["id"]: s for s in states}
    build = by_id["nr-build"]
    assert build["id"] == "nr-build"
    assert build["node_id"] == "build"
    assert build["short_id"] is None
    assert build["status"] == "running"
    assert build["variable_scope"] is None
    assert build["failure_reason"] is None
    assert build["end_timestamp"] is None
    assert by_id["nr-test"]["node_id"] == "test"
    assert by_id["nr-test"]["short_id"] is None


# ---------------------------------------------------------------------------
# get_failed_node_summary -- single-owner run-failure-reason selection
# ---------------------------------------------------------------------------


def test_get_failed_node_summary_returns_none_with_no_failed_rows(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    _insert_run(db_path, "run-1", pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-build", "run-1", "build", status="completed")

    assert store.get_failed_node_summary("run-1") is None


def test_get_failed_node_summary_prefers_short_id_and_earliest_failure(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    _insert_run(db_path, "run-1", pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(
        db_path,
        "nr-first",
        "run-1",
        "0193-uuid-key",
        status="failed",
        start_timestamp="2026-01-01T00:00:01Z",
        failure_reason="root cause",
        short_id="optimize",
    )
    _insert_node_run(
        db_path,
        "nr-second",
        "run-1",
        "0193-uuid-key-2",
        status="failed",
        start_timestamp="2026-01-01T00:00:02Z",
        failure_reason="downstream fallout",
        short_id="report",
    )

    assert store.get_failed_node_summary("run-1") == ("optimize", "root cause")


def test_get_failed_node_summary_skips_a_blank_reason_row(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    _insert_run(db_path, "run-1", pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(
        db_path,
        "nr-swept",
        "run-1",
        "ghost",
        status="failed",
        start_timestamp="2026-01-01T00:00:01Z",
        failure_reason="",
        short_id="ghost",
    )
    _insert_node_run(
        db_path,
        "nr-real",
        "run-1",
        "real",
        status="failed",
        start_timestamp="2026-01-01T00:00:02Z",
        failure_reason="PRECONDITION FAILED",
        short_id="real",
    )

    assert store.get_failed_node_summary("run-1") == ("real", "PRECONDITION FAILED")


def test_get_node_id_for_node_run_returns_node_id(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    _insert_run(db_path, "run-1", pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-1", "run-1", "build")

    assert store.get_node_id_for_node_run("nr-1") == "build"
    assert store.get_node_id_for_node_run("missing") is None


def test_get_short_id_for_node_run_prefers_short_id_column(store, db_path):
    """REQ-PIPELINE-029: when the engine recorded a short_id alongside the UUID
    storage key, get_short_id_for_node_run returns the short ID."""
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    _insert_run(db_path, "run-1", pipeline_id, branch_id, dag_snapshot_id=snap_id)
    storage_uuid = "11111111-1111-4111-8111-111111111111"
    _insert_node_run(db_path, "nr-build", "run-1", storage_uuid, short_id="build")

    assert store.get_short_id_for_node_run("nr-build") == "build"


def test_get_short_id_for_node_run_falls_back_to_node_id(store, db_path):
    """REQ-PIPELINE-029: legacy rows have short_id NULL because node_id IS the
    short ID; get_short_id_for_node_run falls back to node_id."""
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    _insert_run(db_path, "run-1", pipeline_id, branch_id, dag_snapshot_id=snap_id)
    _insert_node_run(db_path, "nr-legacy", "run-1", "build")  # no short_id

    assert store.get_short_id_for_node_run("nr-legacy") == "build"
    assert store.get_short_id_for_node_run("missing") is None


def test_get_node_name_map_for_run_resolves_names_from_snapshot(store, db_path):
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    nodes = [
        {"id": "build", "type": "workflow", "name": "Build the thing"},
        {"id": "test", "type": "script", "name": "Run tests"},
        {"id": "deploy", "type": "workflow"},  # no name -> falls back to id
    ]
    snap_id = store.save_dag_snapshot(pipeline_id, nodes, [])
    _insert_run(db_path, "run-1", pipeline_id, branch_id, dag_snapshot_id=snap_id)

    name_map = store.get_node_name_map_for_run("run-1")
    assert name_map == {
        "build": "Build the thing",
        "test": "Run tests",
        "deploy": "deploy",
    }


def test_get_node_name_map_for_run_returns_empty_for_missing_run(store):
    assert store.get_node_name_map_for_run("does-not-exist") == {}


# ---------------------------------------------------------------------------
# parse_pipeline_dag tests
# ---------------------------------------------------------------------------


def test_parse_pipeline_dag_extracts_nodes_and_edges(tmp_path):
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: test
  nodes:
    implement:
      type: workflow
      contract: foo
      input:
        requirement: "${pipeline.requirement_file}"
    review:
      type: workflow
      contract: bar
      input:
        implemented: "${nodes.implement.output}"
    test:
      type: script
      contract: baz
      input:
        reviewed: "${nodes.review.output}"
""")
    nodes, edges = parse_pipeline_dag(yaml_file)
    node_ids = [n["id"] for n in nodes]
    assert set(node_ids) == {"implement", "review", "test"}

    edge_tuples = {(e["source"], e["target"]) for e in edges}
    assert edge_tuples == {("implement", "review"), ("review", "test")}


def test_parse_pipeline_dag_extracts_explicit_name(tmp_path):
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: test
  nodes:
    implement:
      type: workflow
      name: Build the thing
    review:
      type: workflow
""")
    nodes, _ = parse_pipeline_dag(yaml_file)
    by_id = {n["id"]: n for n in nodes}
    # Explicit name preserved verbatim.
    assert by_id["implement"]["name"] == "Build the thing"
    # Missing name falls back to the node id so consumers always have a label.
    assert by_id["review"]["name"] == "review"


def test_parse_pipeline_dag_extracts_converge_edges_for_merge_node(tmp_path):
    # A merge node expresses its upstreams via `converge:` (a list of
    # "<node>.<channel>"), not `input:`. Without converge handling the merge
    # node parses with no incoming edges and renders disconnected at level 0
    # in the monitor DAG (bug-001 layout defect).
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: test
  nodes:
    route:
      type: agent_router
    gate:
      type: script
      input:
        approval: "${nodes.route.approval-needed}"
    join:
      type: merge
      converge:
        - route.auto
        - gate.output
    apply:
      type: script
      input:
        joined: "${nodes.join.output}"
""")
    nodes, edges = parse_pipeline_dag(yaml_file)
    edge_tuples = {(e["source"], e["target"]) for e in edges}
    assert ("route", "join") in edge_tuples
    assert ("gate", "join") in edge_tuples
    assert ("join", "apply") in edge_tuples
    # The merge node must have incoming edges (not disconnected).
    incoming_to_join = {e["source"] for e in edges if e["target"] == "join"}
    assert incoming_to_join == {"route", "gate"}


def test_parse_pipeline_dag_entry_node_produces_no_edge(tmp_path):
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: test
  nodes:
    start:
      type: workflow
      contract: foo
""")
    nodes, edges = parse_pipeline_dag(yaml_file)
    assert len(nodes) == 1
    assert edges == []


def test_parse_pipeline_dag_returns_empty_on_missing_file(tmp_path):
    nodes, edges = parse_pipeline_dag(tmp_path / "nonexistent.yaml")
    assert nodes == []
    assert edges == []


def test_parse_pipeline_dag_returns_empty_on_invalid_yaml(tmp_path):
    yaml_file = tmp_path / "bad.yaml"
    yaml_file.write_text(": : : invalid yaml !!!!")
    nodes, edges = parse_pipeline_dag(yaml_file)
    assert nodes == []
    assert edges == []


def test_parse_pipeline_dag_ignores_non_node_input_refs(tmp_path):
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: test
  nodes:
    build:
      type: workflow
      input:
        source: "${nodes.external.source}"
    test:
      type: workflow
      input:
        built: "${nodes.build.output}"
""")
    # "external" is not a node in nodes_map, so no edge for it.
    nodes, edges = parse_pipeline_dag(yaml_file)
    edge_tuples = {(e["source"], e["target"]) for e in edges}
    assert ("build", "test") in edge_tuples
    # external.source references a non-node upstream — no edge produced.
    assert not any(e["source"] == "external" for e in edges)


def test_parse_pipeline_dag_hitl_map_input_produces_edge(tmp_path):
    """HITL nodes express their upstream edge via the REQ-PIPELINE-028 map-form
    `input:` block; the DAG walker must emit the edge without a `type == hitl`
    special case (AC-004)."""
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: hitl-test
  nodes:
    begin:
      type: start
      run_lane: main
    ask:
      type: hitl
      label: "Ask the user"
      script: .artalized/packs/noop/scripts/ask.py
      input:
        upstream_output: "${nodes.begin.output}"
      hitl:
        input_id: user_answer
        label: "What do you think?"
        type: text
""")
    nodes, edges = parse_pipeline_dag(yaml_file)
    node_ids = {n["id"] for n in nodes}
    assert "begin" in node_ids
    assert "ask" in node_ids
    edge_tuples = {(e["source"], e["target"]) for e in edges}
    assert ("begin", "ask") in edge_tuples


def test_parse_pipeline_dag_hitl_label_used_as_name(tmp_path):
    """HITL nodes carry a top-level `label:` field rather than `name:`; the
    extracted node name must use `label` so the monitor renders a human-readable
    title regardless of the HITL input shape."""
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: hitl-label
  nodes:
    begin:
      type: start
      run_lane: main
    ask_destination:
      type: hitl
      label: "Gathering trip destination"
      script: some_script.py
      input:
        upstream_output: "${nodes.begin.output}"
      hitl:
        input_id: dest
        label: "Where?"
        type: text
""")
    nodes, _ = parse_pipeline_dag(yaml_file)
    node_map = {n["id"]: n for n in nodes}
    assert node_map["ask_destination"]["name"] == "Gathering trip destination"


def test_parse_pipeline_dag_label_supersedes_placeholder_name(tmp_path):
    """REQ-UI-058 bug-002: a node carrying BOTH a generic positional placeholder
    ``name:`` ("Script #2", injected by editor/snapshot writers) AND a configured
    ``label:`` must render the label. The placeholder name must not win over the
    author's label — this is the exact shape of the live git-optimize snapshot
    that regressed every card to "Script #N"/"Workflow #N"."""
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: placeholder-name
  nodes:
    begin:
      type: start
      run_lane: main
    check_preconditions:
      type: script
      name: "Script #2"
      label: "Check Preconditions"
      script: check.sh
    agent_analyze_plan:
      type: agent
      name: "Workflow #5"
      label: "Agent Analyze and Plan"
""")
    nodes, _ = parse_pipeline_dag(yaml_file)
    node_map = {n["id"]: n for n in nodes}
    assert node_map["check_preconditions"]["name"] == "Check Preconditions"
    assert node_map["agent_analyze_plan"]["name"] == "Agent Analyze and Plan"


def test_is_placeholder_node_name_recognises_kind_counters():
    """REQ-UI-058 bug-002: the placeholder detector recognises kind-derived
    positional names and rejects real configured labels."""
    from artalized_server.run_monitor import is_placeholder_node_name

    for placeholder in (
        "Script #2",
        "Workflow #5",
        "Logic #10",
        "Agent router #7",
        "Merge #12",
        "Start #1",
        "Fan-out #3",
        None,
        "",
    ):
        assert is_placeholder_node_name(placeholder), placeholder
    for real in ("Check Preconditions", "Agent Analyze and Plan", "Summarize #1 done"):
        assert not is_placeholder_node_name(real), real


def test_parse_pipeline_dag_interactive_field_propagated(tmp_path):
    """REQ-UI-053: the `interactive` flag must be included in each extracted
    node dict so the UI can suppress the draft panel and Accept gating for
    nodes that drive dialogue via human_input and never produce a draft."""
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: interactive-test
  nodes:
    begin:
      type: start
      run_lane: main
    describe:
      type: script
      interactive: true
      label: "Describe your goal"
      input:
        upstream_output: "${nodes.begin.output}"
    concierge:
      type: agent
      interactive: true
      contract: travel-agent
      input:
        upstream_output: "${nodes.begin.output}"
    review:
      type: workflow
      contract: reviewer
      input:
        upstream_output: "${nodes.begin.output}"
""")
    nodes, _ = parse_pipeline_dag(yaml_file)
    node_map = {n["id"]: n for n in nodes}

    # interactive: true nodes must carry the flag.
    assert node_map["describe"]["interactive"] is True, (
        "script node with interactive:true must have interactive=True"
    )
    assert node_map["concierge"]["interactive"] is True, (
        "agent node with interactive:true must have interactive=True"
    )
    # Non-interactive node must default to False.
    assert node_map["review"]["interactive"] is False, (
        "workflow node without interactive must default to interactive=False"
    )
    # Start node has no interactive field — must default to False.
    assert node_map["begin"]["interactive"] is False


# ---------------------------------------------------------------------------
# REQ-SERVER-016 write-path tests: branches, runs, transitions, recovery
# ---------------------------------------------------------------------------


def test_get_or_create_branch_idempotent(store):
    """REQ-SERVER-016 trigger path: branch lookup must be safe to call repeatedly."""
    first = store.get_or_create_branch("pipe-A", "main")
    second = store.get_or_create_branch("pipe-A", "main")
    assert first["id"] == second["id"]
    assert first["pipeline_id"] == "pipe-A"
    assert first["branch_name"] == "main"
    assert first["max_concurrent_runs"] == 1
    assert first["on_cap_reached"] == "queue"


def test_get_or_create_branch_rejects_invalid_cap_policy(store):
    with pytest.raises(ValueError):
        store.get_or_create_branch("pipe-A", "main", on_cap_reached="invalid")


def test_create_run_assigns_run_number_one(store):
    """AC-001: first run on a pipeline gets run_number 1 starting from pending."""
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])
    run = store.create_run(
        pipeline_id="pipe-A",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snap_id,
    )
    assert run["run_number"] == 1
    assert run["status"] == "pending"
    assert run["start_timestamp"].endswith("Z")
    assert run["end_timestamp"] is None
    assert run["failure_reason"] is None


def test_create_run_run_number_is_per_pipeline(store):
    """AC-007: run_number is monotonic per-pipeline, branch is NOT part of the key."""
    branch_main = store.get_or_create_branch("pipe-A", "main")
    branch_other = store.get_or_create_branch("pipe-A", "other")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])

    for _ in range(3):
        store.create_run("pipe-A", branch_main["id"], "api", snap_id)
    on_other = store.create_run("pipe-A", branch_other["id"], "api", snap_id)
    assert on_other["run_number"] == 4

    # Different pipeline: independent counter.
    branch_b = store.get_or_create_branch("pipe-B", "main")
    snap_b = store.save_dag_snapshot("pipe-B", [], [])
    first_on_b = store.create_run("pipe-B", branch_b["id"], "api", snap_b)
    assert first_on_b["run_number"] == 1


def test_create_run_concurrent_assignment_no_gaps(store):
    """AC-007: concurrent triggers against the same pipeline yield 1..N with no duplicates."""
    import threading

    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])
    numbers: list[int] = []
    lock = threading.Lock()

    def activate() -> None:
        run = store.create_run("pipe-A", branch["id"], "api", snap_id)
        with lock:
            numbers.append(run["run_number"])

    threads = [threading.Thread(target=activate) for _ in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert sorted(numbers) == list(range(1, 21))
    assert len(set(numbers)) == 20


def test_transition_run_terminal_stamps_end_timestamp(store):
    """AC-003: terminal transitions auto-stamp end_timestamp when not supplied."""
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])
    run = store.create_run("pipe-A", branch["id"], "api", snap_id)

    assert store.transition_run(run["id"], "running") is True
    after_running = store.get_run_raw(run["id"])
    assert after_running["status"] == "running"
    assert after_running["end_timestamp"] is None  # non-terminal leaves it null

    assert store.transition_run(run["id"], "completed") is True
    after_completed = store.get_run_raw(run["id"])
    assert after_completed["status"] == "completed"
    assert after_completed["end_timestamp"] is not None
    assert after_completed["end_timestamp"].endswith("Z")


def test_transition_run_records_failure_reason(store):
    """AC-008: terminal `failed` transitions can carry a structured failure_reason."""
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])
    run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(run["id"], "running")

    store.transition_run(run["id"], "failed", failure_reason="boom")
    after = store.get_run_raw(run["id"])
    assert after["status"] == "failed"
    assert after["failure_reason"] == "boom"


def test_transition_run_rejects_failure_arguments_on_non_failed_target(store):
    """bug-004: mirror of the guard in IdentityStore.transition_run. Both
    classes write the same `runs` table under the two-writer convention, so an
    invariant enforced by only one of them holds or not depending on which
    process performed the write."""
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])
    run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(run["id"], "running")

    with pytest.raises(ValueError, match="only be set when transitioning"):
        store.transition_run(run["id"], "completed", failure_reason="should not stick")
    with pytest.raises(ValueError, match="only be set when transitioning"):
        store.transition_run(run["id"], "cancelled", failure_kind="node_failure")

    after = store.get_run_raw(run["id"])
    assert after["status"] == "running"
    assert after["failure_reason"] is None
    assert after["failure_kind"] is None


def _record_failing_verdict(db_path: Path, run_id: str, reason: str) -> None:
    """Write what the engine records on a running row for a failing delivery verdict."""
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE runs SET failure_reason = ?, failure_kind = 'verdict_failed' WHERE id = ?",
            (reason, run_id),
        )


def test_completed_request_settles_incomplete_when_the_engine_recorded_a_failing_verdict(
    store, db_path
):
    """REQ-PIPELINE-112: the supervisor's `completed` write needs no knowledge of
    the verdict -- the store settles the run `incomplete`, naming node and reason."""
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])
    run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(run["id"], "running")
    _record_failing_verdict(db_path, run["id"], "decide: open-feedback: 2 findings remain")

    assert store.transition_run(run["id"], "completed") is True
    after = store.get_run_raw(run["id"])

    assert after["status"] == "incomplete"
    assert after["failure_reason"] == "decide: open-feedback: 2 findings remain"
    assert after["failure_kind"] == "verdict_failed"
    assert after["end_timestamp"] is not None


def test_incomplete_is_terminal_and_a_later_write_is_a_no_op(store, db_path):
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])
    run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(run["id"], "running")
    _record_failing_verdict(db_path, run["id"], "decide: gate failed")
    store.transition_run(run["id"], "completed")

    assert store.transition_run(run["id"], "failed", failure_reason="late") is False
    assert store.transition_run(run["id"], "cancelled") is False
    assert store.get_run_raw(run["id"])["status"] == "incomplete"


def test_completed_request_without_a_recorded_verdict_stays_completed(store):
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])
    run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(run["id"], "running")

    store.transition_run(run["id"], "completed")

    after = store.get_run_raw(run["id"])
    assert after["status"] == "completed"
    assert after["failure_reason"] is None


def test_run_state_reports_the_incomplete_reason_to_subscribers(store, db_path):
    """The reason travels on the run-state tuples every client reads."""
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])
    run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(run["id"], "running")
    _record_failing_verdict(db_path, run["id"], "decide: gate failed")
    store.transition_run(run["id"], "completed")

    state = store.get_run_state(run["id"])

    assert state["status"] == "incomplete"
    assert state["failure_reason"] == "decide: gate failed"
    assert state["failure_kind"] == "verdict_failed"


def _record_ending(db_path: Path, run_id: str, status: str, message: str) -> None:
    """Write what the engine records on a running row when a node ends the run."""
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE runs SET end_status = ?, end_message = ? WHERE id = ?",
            (status, message, run_id),
        )
        if status == "halted":
            conn.execute(
                "UPDATE runs SET failure_reason = ?, failure_kind = 'halted' WHERE id = ?",
                (message, run_id),
            )


def test_completed_request_settles_incomplete_when_a_node_halted_the_run(store, db_path):
    """REQ-PIPELINE-126 AC-004: a `halted` ending settles as the terminal `incomplete`
    status, carrying the node's message as the reason."""
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])
    run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(run["id"], "running")
    _record_ending(db_path, run["id"], "halted", "No open requirements -- nothing to plan.")

    assert store.transition_run(run["id"], "completed") is True
    after = store.get_run_raw(run["id"])

    assert after["status"] == "incomplete"
    assert after["failure_kind"] == "halted"
    assert after["failure_reason"] == "No open requirements -- nothing to plan."
    assert after["end_status"] == "halted"


def test_the_run_state_carries_the_status_and_message_a_node_ended_the_run_with(store, db_path):
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])
    run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(run["id"], "running")
    _record_ending(db_path, run["id"], "completed", "Nothing to do.")
    store.transition_run(run["id"], "completed")

    state = store.get_run_state(run["id"])
    listed = store.list_pipeline_run_states("pipe-A")[0]

    assert state["status"] == "completed"
    assert state["end_status"] == "completed"
    assert state["end_message"] == "Nothing to do."
    assert listed["end_message"] == "Nothing to do."
    assert store.get_run_raw(run["id"])["end_message"] == "Nothing to do."


def test_a_run_created_non_interactive_records_the_flag_the_engine_reads_back(store):
    """REQ-PIPELINE-126 AC-003: the trigger's flag lives on the run row."""
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])

    interactive = store.create_run("pipe-A", branch["id"], "api", snap_id)
    headless = store.create_run("pipe-A", branch["id"], "api", snap_id, non_interactive=True)

    assert store.get_run_raw(interactive["id"])["non_interactive"] == 0
    assert store.get_run_raw(headless["id"])["non_interactive"] == 1


def test_transition_run_terminal_status_is_immutable(store):
    """bug-003: once a run is terminal, a later transition is a no-op.

    First-terminal-write-wins. A run cancelled by the operator must not be
    clobbered by a racing `failed`/`subprocess_died` write from the runner
    worker thread (or vice versa). The guarded UPDATE returns False and leaves
    the persisted status and failure_reason untouched.
    """
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])
    run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(run["id"], "running")

    # Operator cancel lands first.
    assert store.transition_run(run["id"], "cancelled") is True

    # The racing subprocess-death write loses — no row updated.
    assert store.transition_run(run["id"], "failed", failure_reason="subprocess_died") is False

    after = store.get_run_raw(run["id"])
    assert after["status"] == "cancelled"
    assert after["failure_reason"] is None


def test_transition_run_first_terminal_write_wins_either_order(store):
    """bug-003: whichever terminal write commits first wins, both directions."""
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])

    # failed lands first -> cancelled is the no-op loser.
    run_a = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(run_a["id"], "running")
    assert store.transition_run(run_a["id"], "failed", failure_reason="subprocess_died") is True
    assert store.transition_run(run_a["id"], "cancelled") is False
    assert store.get_run_raw(run_a["id"])["status"] == "failed"

    # cancelled lands first -> failed is the no-op loser.
    run_b = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(run_b["id"], "running")
    assert store.transition_run(run_b["id"], "cancelled") is True
    assert store.transition_run(run_b["id"], "failed", failure_reason="subprocess_died") is False
    assert store.get_run_raw(run_b["id"])["status"] == "cancelled"


def test_recover_orphaned_runs_sweeps_non_terminal(store, db_path):
    """AC-008: server startup recovery transitions non-terminal rows to failed."""
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])

    pending_run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    running_run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(running_run["id"], "running")
    paused_run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(paused_run["id"], "running")
    store.transition_run(paused_run["id"], "paused")
    completed_run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(completed_run["id"], "running")
    store.transition_run(completed_run["id"], "completed")

    # Seed a non-terminal node_run too.
    _insert_node_run(db_path, "nr-orphan", running_run["id"], "scan")
    # A node_run belonging to the paused run: excluded from the node sweep
    # (REQ-SERVER-037 task-03), same as the run row itself.
    _insert_node_run(db_path, "nr-paused-run", paused_run["id"], "build")

    summary = store.recover_orphaned_runs()
    # `paused_run` (and its node_run) is excluded: REQ-SERVER-037's runs.pause
    # is a deliberate, resumable stop, not an orphaned crash. Only pending and
    # running are swept.
    assert summary["runs"] == 2
    assert summary["node_runs"] == 1

    for run_id in (pending_run["id"], running_run["id"]):
        row = store.get_run_raw(run_id)
        assert row["status"] == "failed"
        assert row["end_timestamp"] is not None
        assert row["failure_reason"] == "server_restart"

    paused_after = store.get_run_raw(paused_run["id"])
    assert paused_after["status"] == "paused"
    assert paused_after["failure_reason"] is None

    paused_node_run_after = store.get_node_run("nr-paused-run")
    assert paused_node_run_after["status"] == "running"

    completed_after = store.get_run_raw(completed_run["id"])
    assert completed_after["status"] == "completed"
    assert completed_after["failure_reason"] is None


def test_recover_orphaned_runs_is_idempotent(store):
    """Recovery is safe to call when nothing is non-terminal."""
    summary = store.recover_orphaned_runs()
    assert summary == {"runs": 0, "node_runs": 0}


def test_recover_orphaned_runs_skips_run_with_live_paused_node_record(store, db_path):
    """REQ-PIPELINE-073 AC-004 bug-001: a debug-paused node's run survives restart.

    `debug.pause_node` leaves the node's own `node_runs.status='paused'` but
    never updates the enclosing `runs.status`, which stays `'running'`.
    Before the fix, calling `recover_orphaned_runs()` (exactly what a real
    server restart does) unconditionally flipped that run to `failed` while
    the paused node -- and its `paused_nodes` record -- remained resumable,
    producing a persisted, self-contradictory run. A run with a live
    `paused_nodes` row must be excluded from the sweep entirely, leaving both
    rows exactly as they were pre-restart.
    """
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])

    paused_run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(paused_run["id"], "running")
    _insert_node_run(db_path, "nr-paused", paused_run["id"], "build", status="paused")
    store.create_paused_node_record(
        node_run_id="nr-paused",
        run_id=paused_run["id"],
        node_id="build",
        pid=99999,
        inputs="{}",
        outputs=None,
        config="{}",
        run_state="{}",
        schema_version=1,
        paused_at="2026-01-01T00:00:02Z",
    )

    # An unrelated orphaned run in the same sweep is still recovered normally.
    orphaned_run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(orphaned_run["id"], "running")

    summary = store.recover_orphaned_runs()
    assert summary["runs"] == 1  # only the unrelated orphan, not paused_run
    assert summary["node_runs"] == 0  # 'paused' is not in the swept set

    paused_after = store.get_run_raw(paused_run["id"])
    assert paused_after["status"] == "running"
    assert paused_after["end_timestamp"] is None
    assert paused_after["failure_reason"] is None

    node_run_after = store.get_node_run("nr-paused")
    assert node_run_after["status"] == "paused"

    orphaned_after = store.get_run_raw(orphaned_run["id"])
    assert orphaned_after["status"] == "failed"

    # The paused node remains resumable after the "restart" sweep.
    assert store.get_paused_node_record("nr-paused") is not None


def test_recover_orphaned_runs_skips_run_paused_via_runs_pause(store, db_path):
    """REQ-SERVER-037 task-03: a `runs.pause`d run survives a restart sweep.

    Unlike the debug-pause case above (excluded via a live `paused_nodes`
    row), a run paused through `runs.pause` carries no `paused_nodes` row at
    all -- its own `runs.status='paused'` is the only marker. Both the run
    row and every node_run underneath it (whatever their individual status:
    `running`, `paused`, `hitl_needed`) must be excluded from the sweep, so
    `_handle_runs_resume` sees them exactly as they were pre-restart and can
    reconcile them itself.
    """
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])

    paused_run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(paused_run["id"], "running")
    store.transition_run(paused_run["id"], "paused")
    _insert_node_run(db_path, "nr-still-running", paused_run["id"], "build", status="running")
    _insert_node_run(db_path, "nr-hitl", paused_run["id"], "review", status="hitl_needed")

    orphaned_run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(orphaned_run["id"], "running")

    summary = store.recover_orphaned_runs()
    assert summary["runs"] == 1  # only the unrelated orphan, not paused_run
    assert summary["node_runs"] == 0  # neither of paused_run's node_runs

    paused_after = store.get_run_raw(paused_run["id"])
    assert paused_after["status"] == "paused"
    assert paused_after["end_timestamp"] is None
    assert paused_after["failure_reason"] is None

    assert store.get_node_run("nr-still-running")["status"] == "running"
    assert store.get_node_run("nr-hitl")["status"] == "hitl_needed"

    orphaned_after = store.get_run_raw(orphaned_run["id"])
    assert orphaned_after["status"] == "failed"


def test_init_schema_adds_failure_reason_to_legacy_db(tmp_path):
    """REQ-SERVER-016: opening a pre-failure_reason DB adds the missing column.

    CREATE TABLE IF NOT EXISTS is a no-op against an existing table; without
    the in-place migration, the startup recovery sweep crashes on legacy
    databases with `OperationalError: no such column: failure_reason`.
    """
    legacy_db = tmp_path / "legacy.db"
    conn = sqlite3.connect(legacy_db)
    conn.executescript(
        """
        CREATE TABLE branches (
            id TEXT PRIMARY KEY,
            pipeline_id TEXT NOT NULL,
            branch_name TEXT NOT NULL,
            max_concurrent_runs INTEGER NOT NULL,
            on_cap_reached TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE TABLE runs (
            id TEXT PRIMARY KEY,
            pipeline_id TEXT NOT NULL,
            branch_id TEXT NOT NULL,
            run_number INTEGER NOT NULL,
            trigger_source TEXT NOT NULL,
            trigger_metadata TEXT,
            dag_snapshot_id TEXT NOT NULL,
            parent_run_id TEXT,
            status TEXT NOT NULL,
            start_timestamp TEXT NOT NULL,
            end_timestamp TEXT
        );
        CREATE TABLE node_runs (
            id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL,
            node_id TEXT NOT NULL,
            status TEXT NOT NULL,
            start_timestamp TEXT NOT NULL,
            end_timestamp TEXT
        );
        """
    )
    conn.commit()
    conn.close()

    RunMonitorStore(legacy_db)

    conn = sqlite3.connect(legacy_db)
    runs_cols = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
    node_run_cols = {row[1] for row in conn.execute("PRAGMA table_info(node_runs)")}
    conn.close()
    assert "failure_reason" in runs_cols
    assert "failure_reason" in node_run_cols
    # REQ-PIPELINE-057: the same legacy DB also gains the output columns.
    assert "output" in node_run_cols
    assert "output_detail" in node_run_cols
    # REQ-PIPELINE-056: and the failure classification column.
    assert "failure_kind" in runs_cols


def test_init_schema_backfills_variable_scope_on_legacy_node_runs(tmp_path):
    """REQ-PIPELINE-030 arch-004: legacy rows are classified, not left NULL.

    `variable_scope` is the boundary-membership discriminator (AC-010). A NULL
    carries no side information, so a subpipeline node run written before the
    column existed would read as a node of the invoking pipeline's own DAG and
    reproduce bug-010 verbatim on any migrated database. The column was
    introduced together with subpipeline scoping, so no pre-existing row can be
    sub-scoped: the migration backfills the bare `run_id` and the predicate
    becomes total for every row a migrated DB carries.
    """
    legacy_db = tmp_path / "legacy-scope.db"
    conn = sqlite3.connect(legacy_db)
    conn.executescript(
        """
        CREATE TABLE runs (
            id TEXT PRIMARY KEY,
            pipeline_id TEXT NOT NULL,
            branch_id TEXT NOT NULL,
            run_number INTEGER NOT NULL,
            trigger_source TEXT NOT NULL,
            trigger_metadata TEXT,
            dag_snapshot_id TEXT NOT NULL,
            parent_run_id TEXT,
            status TEXT NOT NULL,
            start_timestamp TEXT NOT NULL,
            end_timestamp TEXT
        );
        CREATE TABLE node_runs (
            id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL,
            node_id TEXT NOT NULL,
            status TEXT NOT NULL,
            start_timestamp TEXT NOT NULL,
            end_timestamp TEXT
        );
        INSERT INTO node_runs VALUES
            ('nr-old', 'run-old', 'build', 'completed',
             '2026-01-01T00:00:01Z', NULL);
        """
    )
    conn.commit()
    conn.close()

    RunMonitorStore(legacy_db)

    conn = sqlite3.connect(legacy_db)
    scope = conn.execute("SELECT variable_scope FROM node_runs WHERE id = 'nr-old'").fetchone()[0]
    conn.close()
    assert scope == "run-old"


def test_agent_context_sources_column_is_migrated_idempotently(tmp_path):
    """REQ-PIPELINE-124: the engine's `runs.agent_context_sources` exists in the server schema."""
    db = tmp_path / "ctx.db"
    RunMonitorStore(db)
    conn = sqlite3.connect(db)
    conn.execute("ALTER TABLE runs DROP COLUMN agent_context_sources")
    conn.commit()
    conn.close()

    RunMonitorStore(db)
    RunMonitorStore(db)

    conn = sqlite3.connect(db)
    runs_cols = [row[1] for row in conn.execute("PRAGMA table_info(runs)")]
    conn.close()
    assert runs_cols.count("agent_context_sources") == 1


def test_watchdog_state_column_is_migrated_idempotently(tmp_path):
    """REQ-CLI-035: the engine's `runs.watchdog_state` exists in the server schema."""
    db = tmp_path / "watchdog.db"
    RunMonitorStore(db)
    conn = sqlite3.connect(db)
    conn.execute("ALTER TABLE runs DROP COLUMN watchdog_state")
    conn.commit()
    conn.close()

    RunMonitorStore(db)
    RunMonitorStore(db)

    conn = sqlite3.connect(db)
    runs_cols = [row[1] for row in conn.execute("PRAGMA table_info(runs)")]
    conn.close()
    assert runs_cols.count("watchdog_state") == 1


def test_origin_url_column_is_migrated_idempotently(tmp_path):
    """REQ-SECURITY-012: the engine's `runs.origin_url` exists in the server schema."""
    db = tmp_path / "origin.db"
    RunMonitorStore(db)

    RunMonitorStore(db)
    RunMonitorStore(db)

    conn = sqlite3.connect(db)
    runs_cols = [row[1] for row in conn.execute("PRAGMA table_info(runs)")]
    conn.close()
    assert runs_cols.count("origin_url") == 1


def test_init_schema_migration_is_idempotent(tmp_path):
    """Running _init_schema twice against the same DB must not fail."""
    db = tmp_path / "twice.db"
    RunMonitorStore(db)
    RunMonitorStore(db)

    conn = sqlite3.connect(db)
    runs_cols = [row[1] for row in conn.execute("PRAGMA table_info(runs)")]
    node_run_cols = [row[1] for row in conn.execute("PRAGMA table_info(node_runs)")]
    incident_cols = [row[1] for row in conn.execute("PRAGMA table_info(engine_incidents)")]
    conn.close()
    assert runs_cols.count("failure_reason") == 1
    assert runs_cols.count("failure_kind") == 1
    assert node_run_cols.count("output") == 1
    assert node_run_cols.count("output_detail") == 1
    # REQ-PIPELINE-063 AC-003
    assert incident_cols.count("attempts") == 1
    assert incident_cols.count("budget_consumed") == 1


# ---------------------------------------------------------------------------
# REQ-UI-036: per-node config capture for the detail-panel Configuration and
# Source sub-sections.
# ---------------------------------------------------------------------------


def test_parse_pipeline_dag_captures_agent_config(tmp_path):
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: test
  nodes:
    plan:
      type: agent
      contract: planner
      model: sonnet
      input:
        goal: "${pipeline.goal}"
""")
    nodes, _ = parse_pipeline_dag(yaml_file)
    plan = {n["id"]: n for n in nodes}["plan"]
    # Agent contract is surfaced as the resource (Source link) and in config.
    assert plan["resource"] == "planner"
    assert plan["config"]["model"] == "sonnet"
    assert plan["config"]["contract"] == "planner"
    assert plan["config"]["inputs"] == {"goal": "${pipeline.goal}"}
    assert "has_inline_prompt" not in plan["config"]


def test_parse_pipeline_dag_captures_inline_prompt_flag(tmp_path):
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: test
  nodes:
    summarise:
      type: agent
      prompt: "Summarise the upstream output."
""")
    nodes, _ = parse_pipeline_dag(yaml_file)
    summarise = {n["id"]: n for n in nodes}["summarise"]
    assert summarise["config"]["has_inline_prompt"] is True
    assert "contract" not in summarise["config"]
    # REQ-UI-037: the full prompt text rides along for the detail panel's
    # Configuration section.
    assert summarise["config"]["prompt"] == "Summarise the upstream output."


def test_parse_pipeline_dag_captures_prompt_file(tmp_path):
    """REQ-PIPELINE-074: a file-sourced agent names its prompt file as Source."""
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: test
  nodes:
    summarise:
      type: agent
      prompt_file: "reference:prompts/summarise.md"
""")
    nodes, _ = parse_pipeline_dag(yaml_file)
    summarise = {n["id"]: n for n in nodes}["summarise"]
    assert summarise["resource"] == "reference:prompts/summarise.md"
    assert summarise["config"]["prompt_file"] == "reference:prompts/summarise.md"
    assert "has_inline_prompt" not in summarise["config"]
    assert "contract" not in summarise["config"]


def test_parse_pipeline_dag_carries_multiline_prompt_text(tmp_path):
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: test
  nodes:
    draft:
      type: agent
      prompt: |
        First paragraph of instructions.

        Second paragraph referencing ${nodes.begin.output}.
""")
    nodes, _ = parse_pipeline_dag(yaml_file)
    draft = {n["id"]: n for n in nodes}["draft"]
    assert draft["config"]["has_inline_prompt"] is True
    assert draft["config"]["prompt"] == (
        "First paragraph of instructions.\n\nSecond paragraph referencing ${nodes.begin.output}.\n"
    )


def test_parse_pipeline_dag_captures_script_and_watch_config(tmp_path):
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: test
  nodes:
    gate:
      type: watch
      condition:
        type: schedule
        cron: "0 * * * *"
    build:
      type: script
      script: scripts/build.py
      interactive: true
      outputs:
        mode: routing
        map:
          pass: ok
          fail: bad
""")
    nodes, _ = parse_pipeline_dag(yaml_file)
    by_id = {n["id"]: n for n in nodes}
    assert by_id["gate"]["config"]["condition"]["type"] == "schedule"
    assert by_id["build"]["config"]["script"] == "scripts/build.py"
    assert by_id["build"]["config"]["outputs"]["mode"] == "routing"
    assert by_id["build"]["interactive"] is True


# ---------------------------------------------------------------------------
# Incident store access (REQ-SERVER-028)
# ---------------------------------------------------------------------------


def _seed_snapshot(store: RunMonitorStore, pipeline_id: str) -> str:
    return store.save_dag_snapshot(pipeline_id, [{"id": "build", "type": "script"}], [])


def test_record_incident_roundtrip_and_dedupe(store):
    first = store.record_incident(
        run_id="run-1",
        pipeline_id="pipe-1",
        failure_reason="exit 2",
        node_id="build",
        node_type="script",
    )
    assert first["created"] is True
    repeat = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="exit 2", node_id="build"
    )
    assert repeat["created"] is False
    assert repeat["id"] == first["id"]
    assert repeat["occurrence_count"] == 2

    incidents = store.list_incidents(run_id="run-1")
    assert len(incidents) == 1
    assert incidents[0]["node_type"] == "script"


def test_list_incidents_filters_and_resolve(store):
    kept = store.record_incident(
        run_id="run-1", pipeline_id="pipe-a", failure_reason="one", node_id="n1"
    )
    store.record_incident(run_id="run-2", pipeline_id="pipe-b", failure_reason="two", node_id="n2")
    assert store.resolve_incident(kept["id"]) is True
    assert store.resolve_incident(999999) is False

    assert len(store.list_incidents()) == 2
    assert [i["id"] for i in store.list_incidents(resolved=True)] == [kept["id"]]
    assert [i["pipeline_id"] for i in store.list_incidents(pipeline_id="pipe-b")] == ["pipe-b"]
    assert store.get_incident(kept["id"])["resolved"] == 1


def test_list_incidents_pipeline_filter_matches_via_runs_table(store, db_path):
    """An incident stored under the engine-config pipeline id is still found
    when filtering by the run's registered pipeline id."""
    _insert_pipeline_and_project(db_path, "pipe-reg", "proj-1")
    branch = store.get_or_create_branch("pipe-reg", "main")
    run = store.create_run(
        pipeline_id="pipe-reg",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=_seed_snapshot(store, "pipe-reg"),
    )
    store.record_incident(run_id=run["id"], pipeline_id="engine-config-id", failure_reason="boom")

    assert len(store.list_incidents(pipeline_id="pipe-reg")) == 1
    assert len(store.list_incidents(pipeline_id="engine-config-id")) == 1


def test_list_incidents_project_scope_uses_the_runs_pipeline_workspace(store, db_path):
    """REQ-BUG-016: `project_id` keeps only incidents whose run's pipeline lives in
    that project's workspace; a missing run row belongs to no project."""
    _insert_pipeline_and_project(db_path, "pipe-a", "proj-a")
    _insert_pipeline_and_project(db_path, "pipe-b", "proj-b")
    run_ids = {}
    for pipeline_id in ("pipe-a", "pipe-b"):
        branch = store.get_or_create_branch(pipeline_id, "main")
        run_ids[pipeline_id] = store.create_run(
            pipeline_id=pipeline_id,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id=_seed_snapshot(store, pipeline_id),
        )["id"]
        store.record_incident(
            run_id=run_ids[pipeline_id], pipeline_id="engine-config", failure_reason=pipeline_id
        )
    store.record_incident(run_id="gone", pipeline_id="engine-config", failure_reason="orphan")

    in_a = store.list_incidents(project_id="proj-a")
    assert [i["run_id"] for i in in_a] == [run_ids["pipe-a"]]
    assert in_a[0]["run_pipeline_id"] == "pipe-a"
    assert [i["run_id"] for i in store.list_incidents(project_id="proj-b")] == [run_ids["pipe-b"]]
    assert store.list_incidents(project_id="proj-unknown") == []
    unscoped = store.list_incidents()
    assert len(unscoped) == 3
    assert {i["run_id"]: i["run_pipeline_id"] for i in unscoped}["gone"] is None

    in_a_id = in_a[0]["id"]
    assert store.incident_belongs_to_project(in_a_id, "proj-a") is True
    assert store.incident_belongs_to_project(in_a_id, "proj-b") is False
    assert store.incident_belongs_to_project(999999, "proj-a") is False


def test_incident_watermark_helpers(store):
    assert store.max_incident_id() == 0
    first = store.record_incident(run_id="run-1", pipeline_id="pipe-1", failure_reason="one")
    second = store.record_incident(run_id="run-1", pipeline_id="pipe-1", failure_reason="two")
    assert store.max_incident_id() == second["id"]
    after = store.list_incidents_after(first["id"])
    assert [i["id"] for i in after] == [second["id"]]
    # A repeat occurrence creates no new row, so the watermark scan sees nothing.
    store.record_incident(run_id="run-1", pipeline_id="pipe-1", failure_reason="two")
    assert store.list_incidents_after(second["id"]) == []


def test_list_incidents_translates_uuid_storage_key_to_short_id(store, db_path):
    """REQ-UI-078 bug-001: a node declaring an explicit `uuid:` sibling stores its
    incident under the engine's UUID storage key (`engine_incidents.node_id`), but
    every DAG-node-keyed UI signal is keyed by the YAML short id. Reproduces the
    exact scenario `demo/pipelines/agent-watchdog-unrecoverable.yaml`'s `deploy`
    node hits: `list_incidents` must report the short id, not the raw UUID, so the
    wire `node_id` matches `dag_snapshot.nodes[].id` (`get_dag_with_states`) the
    same way it already does for every node without a `uuid:` sibling.

    Before the fix this failed with `node_id == "7b7c5f5a-...-3d4e5f6a7b8c"`.
    """
    uuid_storage_key = "7b7c5f5a-8d9e-0f1a-4b2c-3d4e5f6a7b8c"
    _insert_node_run(
        db_path,
        node_run_id="nr-deploy",
        run_id="run-uuid",
        node_id=uuid_storage_key,
        short_id="deploy",
        status="failed",
    )

    incident = store.record_incident(
        run_id="run-uuid",
        pipeline_id="pipe-watchdog",
        failure_reason="agent watchdog diagnosis: ...; action attempted: ...; outcome: failed",
        node_id=uuid_storage_key,
        node_type="agent",
    )

    from artalized_server.run_monitor import incident_key as compute_incident_key

    # incident_key mirrors the engine's own dedup contract, computed from the
    # raw storage key -- it must NOT drift just because the display-facing
    # node_id below gets translated.
    expected_key = compute_incident_key("run-uuid", uuid_storage_key, incident["failure_signature"])
    assert incident["incident_key"] == expected_key

    listed = store.list_incidents(run_id="run-uuid")
    assert len(listed) == 1
    assert listed[0]["node_id"] == "deploy"
    assert listed[0]["incident_key"] == expected_key

    fetched = store.get_incident(incident["id"])
    assert fetched["node_id"] == "deploy"
    assert fetched["incident_key"] == expected_key

    after = store.list_incidents_after(0)
    assert [i["node_id"] for i in after if i["run_id"] == "run-uuid"] == ["deploy"]


def test_list_incidents_leaves_short_id_nodes_and_run_level_incidents_untouched(store, db_path):
    """A node with no `uuid:` sibling already stores its short id as node_id
    (node_runs.short_id is NULL for it), so the translation must be a no-op --
    this guards against the fix regressing the common case. A run-level
    incident (node_id is None) must also pass through unchanged."""
    _insert_node_run(
        db_path,
        node_run_id="nr-build",
        run_id="run-plain",
        node_id="build",
        short_id=None,
        status="failed",
    )
    store.record_incident(
        run_id="run-plain", pipeline_id="pipe-plain", failure_reason="exit 2", node_id="build"
    )
    store.record_incident(
        run_id="run-plain", pipeline_id="pipe-plain", failure_reason="run-level failure"
    )

    listed = {i["node_id"]: i for i in store.list_incidents(run_id="run-plain")}
    assert listed["build"]["node_id"] == "build"
    assert listed[None]["node_id"] is None


def test_engine_and_server_writers_dedupe_same_incident(db_path):
    """bug-003: the two writers' atomic upserts collapse into one row.

    The engine store and the server store open the same DB file from what
    are, in production, different processes; recording the same
    (run, node, signature) from both must increment one row rather than
    raise IntegrityError or insert a clone.
    """
    import sys

    pipeline_pkg_parent = Path(__file__).resolve().parents[2] / "pipeline"
    sys.path.insert(0, str(pipeline_pkg_parent))
    try:
        from artalized_pipeline.state import SQLiteStateStore as EngineStateStore
    finally:
        sys.path.pop(0)

    engine_store = EngineStateStore(db_path)
    server_store = RunMonitorStore(db_path)

    first = engine_store.record_incident(
        run_id="run-x", pipeline_id="pipe-x", failure_reason="exit 2", node_id="build"
    )
    second = server_store.record_incident(
        run_id="run-x", pipeline_id="pipe-x", failure_reason="exit 2", node_id="build"
    )

    assert first["created"] is True
    assert second["created"] is False
    assert second["id"] == first["id"]
    assert second["occurrence_count"] == 2
    assert len(server_store.list_incidents(run_id="run-x")) == 1


def test_server_reads_engine_written_watchdog_attempts_and_budget(db_path):
    """REQ-PIPELINE-063 AC-003: an incident the engine writes with
    `attempts`/`budget_consumed` set is readable, unchanged, through the
    server's own `list_incidents` -- the two-writer DDL stayed identical and
    the server's generic dict-based row reader needs no per-column update."""
    import sys

    pipeline_pkg_parent = Path(__file__).resolve().parents[2] / "pipeline"
    sys.path.insert(0, str(pipeline_pkg_parent))
    try:
        from artalized_pipeline.state import SQLiteStateStore as EngineStateStore
    finally:
        sys.path.pop(0)

    engine_store = EngineStateStore(db_path)
    server_store = RunMonitorStore(db_path)

    engine_store.record_incident(
        run_id="run-watchdog",
        pipeline_id="pipe-watchdog",
        failure_reason="exit 2",
        node_id="deploy",
        attempts=2,
        budget_consumed=1500,
    )

    incidents = server_store.list_incidents(run_id="run-watchdog")
    assert len(incidents) == 1
    assert incidents[0]["attempts"] == 2
    assert incidents[0]["budget_consumed"] == 1500


def test_engine_and_server_signature_normalizers_agree():
    """Two-writer convention: both writers must derive identical signatures."""
    import sys

    pipeline_pkg_parent = Path(__file__).resolve().parents[2] / "pipeline"
    sys.path.insert(0, str(pipeline_pkg_parent))
    try:
        import artalized_pipeline.state as engine_state
    finally:
        sys.path.pop(0)

    from artalized_server.run_monitor import _normalize_failure_signature

    for reason in ("exit 2", "  exit   2\n", '{"code": "x"}', "multi\nline\treason"):
        assert engine_state.normalize_failure_signature(reason) == _normalize_failure_signature(
            reason
        )


def test_engine_and_server_incident_keys_agree():
    """Two-writer convention: both writers must derive identical incident keys.

    The key is a consumer's idempotency key, so a
    divergence here would escalate one failure twice — once under the engine's
    key and once under the server's.
    """
    import sys

    pipeline_pkg_parent = Path(__file__).resolve().parents[2] / "pipeline"
    sys.path.insert(0, str(pipeline_pkg_parent))
    try:
        import artalized_pipeline.state as engine_state
    finally:
        sys.path.pop(0)

    from artalized_server.run_monitor import incident_key as server_incident_key

    cases = [
        ("run-1", "build", "exit 2"),
        ("run-1", None, "run aborted"),
        ("run-2", "test", '{"code": "x"}'),
    ]
    for run_id, node_id, reason in cases:
        signature = engine_state.normalize_failure_signature(reason)
        assert engine_state.incident_key(run_id, node_id, signature) == server_incident_key(
            run_id, node_id, signature
        )


# ---------------------------------------------------------------------------
# Subpipeline-boundary node-id collisions (REQ-PIPELINE-030 bug-010)
# ---------------------------------------------------------------------------


def _seed_run_with_colliding_scopes(store, db_path, run_id="run-scope"):
    """Seed one run holding a parent node run and a sub-run node run sharing a node id.

    This is the shape a `pipeline` node produces: the subpipeline's nodes are
    recorded under the INVOKING run's id (they belong to the same run) while
    their variables -- and their identity as "not part of the parent's DAG" --
    live in the qualified `<run_id>/<invocation_key>` scope (arch-002). A node
    id present on both sides of the boundary is an expected case; it is exactly
    why the sub-run's variable namespace had to be qualified (bug-003).
    """
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [{"id": "check", "type": "script"}], [])
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    # The parent's own `check` node completed...
    _insert_node_run(
        db_path,
        "nr-parent",
        run_id,
        "check",
        status="completed",
        start_timestamp="2026-01-01T00:00:01Z",
        variable_scope=run_id,
    )
    # ...and a later, unrelated `check` inside the subpipeline failed.
    _insert_node_run(
        db_path,
        "nr-inner",
        run_id,
        "check",
        status="failed",
        start_timestamp="2026-01-01T00:00:09Z",
        failure_reason="inner boom",
        variable_scope=f"{run_id}/sub",
    )
    return project_id


def test_get_dag_with_states_ignores_subpipeline_scoped_node_runs(store, db_path):
    """bug-010: a sub-run node must not overwrite a same-named parent DAG node.

    `get_dag_with_states` builds its state overlay keyed on node id with
    documented last-write-wins ordering. Without consulting the row's
    `variable_scope`, the subpipeline's later `check` row wins and the parent's
    completed node renders as failed, carrying the inner failure reason.
    """
    project_id = _seed_run_with_colliding_scopes(store, db_path)

    dag = store.get_dag_with_states("run-scope", project_id)

    node = next(n for n in dag["nodes"] if n["id"] == "check")
    assert node["run_state"] == "completed"
    assert node["failure_reason"] is None


def test_list_run_node_run_states_exposes_variable_scope(store, db_path):
    """bug-010: the scope is the field that tells a caller which side of the
    boundary a row belongs to, so it must travel with the row."""
    _seed_run_with_colliding_scopes(store, db_path)

    states = {s["id"]: s for s in store.list_run_node_run_states("run-scope")}

    assert states["nr-parent"]["variable_scope"] == "run-scope"
    assert states["nr-inner"]["variable_scope"] == "run-scope/sub"


# ---------------------------------------------------------------------------
# REQ-PIPELINE-073: pause/restart data layer (pid column, get_node_run,
# paused_nodes CRUD)
# ---------------------------------------------------------------------------


def test_node_runs_has_pid_column_on_fresh_db(store, db_path):
    conn = sqlite3.connect(db_path)
    try:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(node_runs)")}
    finally:
        conn.close()
    assert "pid" in columns


def test_paused_nodes_table_created_on_fresh_db(store, db_path):
    conn = sqlite3.connect(db_path)
    try:
        tables = {
            row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        }
    finally:
        conn.close()
    assert "paused_nodes" in tables


def test_pid_migration_adds_column_to_preexisting_db(store, db_path):
    """A DB created before REQ-PIPELINE-073 lacks the pid column; re-opening
    a `RunMonitorStore` against it must add the column without raising."""
    # `store` already initialised the full schema (pid column included);
    # drop the column here to simulate a pre-REQ-PIPELINE-073 DB, mirroring
    # the pipeline-side downgrade-and-reopen pattern in test_identity.py.
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE node_runs_legacy (
            id TEXT PRIMARY KEY, run_id TEXT, node_id TEXT, short_id TEXT,
            status TEXT, start_timestamp TEXT, end_timestamp TEXT,
            failure_reason TEXT, output TEXT, output_detail TEXT,
            variable_scope TEXT, failure_diagnostic TEXT, pack_revision TEXT
        );
        INSERT INTO node_runs_legacy
            SELECT id, run_id, node_id, short_id, status, start_timestamp,
                   end_timestamp, failure_reason, output, output_detail,
                   variable_scope, failure_diagnostic, pack_revision
            FROM node_runs;
        DROP TABLE node_runs;
        ALTER TABLE node_runs_legacy RENAME TO node_runs;
        """
    )
    conn.commit()
    conn.close()

    RunMonitorStore(db_path)

    conn = sqlite3.connect(db_path)
    try:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(node_runs)")}
    finally:
        conn.close()
    assert "pid" in columns


def test_get_node_run_returns_full_row(store, db_path):
    pipeline_id, project_id, branch_id = str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    _insert_branch(db_path, branch_id, pipeline_id)
    _insert_run(db_path, "run-1", pipeline_id, branch_id)
    _insert_node_run(db_path, "nr-1", "run-1", "build")

    node_run = store.get_node_run("nr-1")

    assert node_run is not None
    assert node_run["id"] == "nr-1"
    assert node_run["run_id"] == "run-1"
    assert node_run["node_id"] == "build"
    assert node_run["status"] == "running"
    assert node_run["pid"] is None


def test_get_node_run_returns_none_for_unknown_id(store):
    assert store.get_node_run("does-not-exist") is None


def _insert_run_and_node_run(store, db_path) -> tuple[str, str]:
    pipeline_id, project_id, branch_id = str(uuid.uuid4()), str(uuid.uuid4()), str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    _insert_branch(db_path, branch_id, pipeline_id)
    _insert_run(db_path, "run-pause", pipeline_id, branch_id)
    _insert_node_run(db_path, "nr-pause", "run-pause", "build")
    return "run-pause", "nr-pause"


def test_paused_node_record_round_trips(store, db_path):
    run_id, node_run_id = _insert_run_and_node_run(store, db_path)

    store.create_paused_node_record(
        node_run_id=node_run_id,
        run_id=run_id,
        node_id="build",
        pid=4242,
        inputs='{"key": "value"}',
        outputs=None,
        config='{"type": "script", "script": "echo hi"}',
        run_state='{"status": "running"}',
        schema_version=1,
        paused_at="2026-01-01T00:00:05Z",
    )

    record = store.get_paused_node_record(node_run_id)
    assert record is not None
    assert record["run_id"] == run_id
    assert record["node_id"] == "build"
    assert record["pid"] == 4242
    assert record["inputs"] == '{"key": "value"}'
    assert record["outputs"] is None
    assert record["config"] == '{"type": "script", "script": "echo hi"}'
    assert record["schema_version"] == 1


def test_get_paused_node_record_returns_none_when_absent(store):
    assert store.get_paused_node_record("does-not-exist") is None


def test_update_paused_node_config_overwrites_config_only(store, db_path):
    run_id, node_run_id = _insert_run_and_node_run(store, db_path)
    store.create_paused_node_record(
        node_run_id=node_run_id,
        run_id=run_id,
        node_id="build",
        pid=1,
        inputs="{}",
        outputs=None,
        config='{"a": 1}',
        run_state="{}",
        schema_version=1,
        paused_at="2026-01-01T00:00:05Z",
    )

    updated = store.update_paused_node_config(node_run_id, '{"a": 2}')

    assert updated is True
    assert store.get_paused_node_record(node_run_id)["config"] == '{"a": 2}'


def test_update_paused_node_config_on_unknown_record_returns_false(store):
    assert store.update_paused_node_config("does-not-exist", "{}") is False


def test_delete_paused_node_record_removes_row(store, db_path):
    run_id, node_run_id = _insert_run_and_node_run(store, db_path)
    store.create_paused_node_record(
        node_run_id=node_run_id,
        run_id=run_id,
        node_id="build",
        pid=1,
        inputs="{}",
        outputs=None,
        config="{}",
        run_state="{}",
        schema_version=1,
        paused_at="2026-01-01T00:00:05Z",
    )

    deleted = store.delete_paused_node_record(node_run_id)

    assert deleted is True
    assert store.get_paused_node_record(node_run_id) is None


def test_delete_paused_node_record_on_unknown_record_returns_false(store):
    assert store.delete_paused_node_record("does-not-exist") is False


@pytest.mark.parametrize(
    ("before", "after"),
    [("hitl_needed", "running"), ("running", "running"), ("completed", "completed")],
)
def test_an_answer_never_reopens_a_step_that_the_engine_finished(store, db_path, before, after):
    _run_id, node_run_id = _insert_run_and_node_run(store, db_path)
    store.update_node_run_status(node_run_id, before)

    assert store.settle_answered_node_run(node_run_id, "running") == after
    assert store.get_node_run(node_run_id)["status"] == after


def test_update_node_run_status_to_paused_and_back(store, db_path):
    """The server writes 'paused' via the existing unconstrained
    `update_node_run_status` -- no new transition method is needed since
    this table carries no CHECK constraint on `status` (unlike the engine's
    own copy, which required a widened CHECK, see test_identity.py)."""
    run_id, node_run_id = _insert_run_and_node_run(store, db_path)

    assert store.update_node_run_status(node_run_id, "paused") is True
    assert store.get_node_run(node_run_id)["status"] == "paused"

    assert store.update_node_run_status(node_run_id, "running") is True
    assert store.get_node_run(node_run_id)["status"] == "running"


# ---------------------------------------------------------------------------
# REQ-PLATFORM-030: Autonomous Pipeline Monitor -- pending patches and
# supervised-mode amendments
# ---------------------------------------------------------------------------


def test_pending_node_patches_table_created_on_fresh_db(store, db_path):
    conn = sqlite3.connect(db_path)
    try:
        tables = {
            row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        }
    finally:
        conn.close()
    assert "pending_node_patches" in tables
    assert "monitor_amendments" in tables


def test_create_pending_node_patch_then_read_back_via_raw_query(store, db_path):
    run_id, _ = _insert_run_and_node_run(store, db_path)

    store.create_pending_node_patch(
        run_id=run_id,
        node_id="build",
        patch='{"model": "opus"}',
        monitor_run_id="monitor-run-1",
        confidence=0.9,
        rationale="model underperforming",
    )

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            "SELECT * FROM pending_node_patches WHERE run_id = ? AND node_id = ?",
            (run_id, "build"),
        ).fetchone()
    finally:
        conn.close()
    assert row is not None
    assert row["patch"] == '{"model": "opus"}'
    assert row["confidence"] == 0.9


def test_create_pending_node_patch_replaces_prior_row_for_same_node(store, db_path):
    run_id, _ = _insert_run_and_node_run(store, db_path)

    store.create_pending_node_patch(
        run_id=run_id,
        node_id="build",
        patch='{"model": "haiku"}',
        monitor_run_id=None,
        confidence=0.6,
        rationale="first pass",
    )
    store.create_pending_node_patch(
        run_id=run_id,
        node_id="build",
        patch='{"model": "opus"}',
        monitor_run_id=None,
        confidence=0.95,
        rationale="revised judgement",
    )

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT * FROM pending_node_patches WHERE run_id = ? AND node_id = ?",
            (run_id, "build"),
        ).fetchall()
    finally:
        conn.close()
    assert len(rows) == 1
    assert rows[0]["patch"] == '{"model": "opus"}'


def test_create_amendment_returns_pending_row(store, db_path):
    run_id, _ = _insert_run_and_node_run(store, db_path)

    amendment = store.create_amendment(
        target_run_id=run_id,
        target_node_id="build",
        patch='{"additional_context": "be more careful"}',
        monitor_run_id="monitor-run-1",
        confidence=0.4,
        rationale="output quality dropped",
    )

    assert amendment["status"] == "pending"
    assert amendment["target_run_id"] == run_id
    assert amendment["target_node_id"] == "build"
    assert amendment["confidence"] == 0.4
    assert amendment["resolved_at"] is None


def test_list_amendments_filters_by_target_run_and_status(store, db_path):
    run_id, _ = _insert_run_and_node_run(store, db_path)
    other_run_id = "run-other"

    store.create_amendment(
        target_run_id=run_id,
        target_node_id="build",
        patch="{}",
        monitor_run_id=None,
        confidence=0.3,
        rationale=None,
    )
    store.create_amendment(
        target_run_id=other_run_id,
        target_node_id="deploy",
        patch="{}",
        monitor_run_id=None,
        confidence=0.2,
        rationale=None,
    )

    scoped = store.list_amendments(target_run_id=run_id)
    assert len(scoped) == 1
    assert scoped[0]["target_run_id"] == run_id

    pending = store.list_amendments(status="pending")
    assert len(pending) == 2


def test_get_amendment_returns_none_when_absent(store):
    assert store.get_amendment(9999) is None


def test_resolve_amendment_transitions_pending_row(store, db_path):
    run_id, _ = _insert_run_and_node_run(store, db_path)
    amendment = store.create_amendment(
        target_run_id=run_id,
        target_node_id="build",
        patch="{}",
        monitor_run_id=None,
        confidence=0.3,
        rationale=None,
    )

    resolved = store.resolve_amendment(amendment["id"], "approved")

    assert resolved is True
    stored = store.get_amendment(amendment["id"])
    assert stored["status"] == "approved"
    assert stored["resolved_at"] is not None


def test_resolve_amendment_on_already_resolved_row_returns_false(store, db_path):
    run_id, _ = _insert_run_and_node_run(store, db_path)
    amendment = store.create_amendment(
        target_run_id=run_id,
        target_node_id="build",
        patch="{}",
        monitor_run_id=None,
        confidence=0.3,
        rationale=None,
    )
    store.resolve_amendment(amendment["id"], "approved")

    assert store.resolve_amendment(amendment["id"], "rejected") is False
    assert store.get_amendment(amendment["id"])["status"] == "approved"


def test_resolve_amendment_on_unknown_id_returns_false(store):
    assert store.resolve_amendment(9999, "approved") is False


class TestRetryMaxAttemptsReporting:
    """The monitor reports a node's retry budget only when the engine would accept it.

    `isinstance(True, int)` is true in Python, so a `bool` slipped through the
    int check and `max_attempts: true` was reported as the budget `1`. The
    engine rejects that declaration at startup validation
    (`engine.py::_validate_retry_config`), so a run carrying it never starts --
    reporting `1` for it would describe a budget no run ever had.
    """

    @pytest.mark.parametrize("declared", [0, 1, 5])
    def test_a_declared_integer_budget_is_reported(self, declared) -> None:
        assert _retry_max_attempts({"retry": {"max_attempts": declared}}) == declared

    @pytest.mark.parametrize("declared", [True, False])
    def test_a_boolean_is_not_a_budget(self, declared) -> None:
        assert _retry_max_attempts({"retry": {"max_attempts": declared}}) is None

    @pytest.mark.parametrize(
        "config",
        [
            None,
            {},
            {"retry": None},
            {"retry": {}},
            {"retry": {"max_attempts": "3"}},
            {"retry": {"max_attempts": 1.5}},
        ],
    )
    def test_no_usable_declaration_reports_nothing(self, config) -> None:
        assert _retry_max_attempts(config) is None


# ---------------------------------------------------------------------------
# REQ-PIPELINE-076: per-node usage/cost/served-model columns
# ---------------------------------------------------------------------------

_USAGE_COLUMNS = (
    "usage_input_tokens",
    "usage_output_tokens",
    "usage_cache_creation_tokens",
    "usage_cache_read_tokens",
    "usage_thinking_tokens",
    "reported_cost",
    "served_model",
)


def test_node_runs_has_usage_columns_on_fresh_db(store, db_path):
    conn = sqlite3.connect(db_path)
    try:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(node_runs)")}
    finally:
        conn.close()
    for column in _USAGE_COLUMNS:
        assert column in columns


def test_usage_columns_migration_adds_columns_to_preexisting_db(store, db_path):
    """A DB created before REQ-PIPELINE-076 lacks the usage columns;
    re-opening a `RunMonitorStore` against it must add them without raising,
    and pre-existing rows must read the new columns back as NULL."""
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE node_runs_legacy (
            id TEXT PRIMARY KEY, run_id TEXT, node_id TEXT, short_id TEXT,
            status TEXT, start_timestamp TEXT, end_timestamp TEXT,
            failure_reason TEXT, output TEXT, output_detail TEXT,
            variable_scope TEXT, failure_diagnostic TEXT, pack_revision TEXT,
            pid INTEGER, attempt INTEGER NOT NULL DEFAULT 1
        );
        INSERT INTO node_runs_legacy
            SELECT id, run_id, node_id, short_id, status, start_timestamp,
                   end_timestamp, failure_reason, output, output_detail,
                   variable_scope, failure_diagnostic, pack_revision,
                   pid, attempt
            FROM node_runs;
        DROP TABLE node_runs;
        ALTER TABLE node_runs_legacy RENAME TO node_runs;
        INSERT INTO node_runs (
            id, run_id, node_id, short_id, status, start_timestamp
        ) VALUES ('nr-legacy', 'run-x', 'build', NULL, 'completed', '2026-01-01T00:00:00Z');
        """
    )
    conn.commit()
    conn.close()

    RunMonitorStore(db_path)

    conn = sqlite3.connect(db_path)
    try:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(node_runs)")}
        row = conn.execute(
            "SELECT usage_input_tokens, reported_cost, served_model "
            "FROM node_runs WHERE id = 'nr-legacy'"
        ).fetchone()
    finally:
        conn.close()
    for column in _USAGE_COLUMNS:
        assert column in columns
    assert row == (None, None, None)


def test_list_project_runs_for_lines(store, db_path):
    """REQ-PLATFORM-059: one query returns run facts, hitl flag and last node transition."""
    project_id = str(uuid.uuid4())
    other_project_id = str(uuid.uuid4())
    pipeline_id = str(uuid.uuid4())
    other_pipeline_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    _insert_pipeline_and_project(db_path, other_pipeline_id, other_project_id)
    for pid, run_id in ((pipeline_id, "run-in"), (other_pipeline_id, "run-out")):
        branch_id = f"branch-{run_id}"
        _insert_branch(db_path, branch_id, pid)
        _insert_run(db_path, run_id, pid, branch_id)
    _insert_node_run(
        db_path, "nr-1", "run-in", "a", status="completed", start_timestamp="2026-01-01T00:00:01Z"
    )
    _insert_node_run(
        db_path, "nr-2", "run-in", "b", status="hitl_needed", start_timestamp="2026-01-01T00:00:05Z"
    )

    rows = store.list_project_runs_for_lines(project_id)

    assert [row["id"] for row in rows] == ["run-in"]
    assert rows[0]["has_open_hitl"] is True
    assert rows[0]["last_node_transition"] == "2026-01-01T00:00:05Z"
    assert rows[0]["pipeline_config"] == ".artalized/pipelines/dev.yaml"
    assert rows[0]["workspace_path"] == f"/project/{project_id}"


# ---------------------------------------------------------------------------
# REQ-UI-113: scoped runs.dag, sub-run scopes and urgency roll-up
# ---------------------------------------------------------------------------


def _leaf_dag(node_id: str) -> dict:
    return {"nodes": [{"id": node_id, "type": "script", "config": {}}], "edges": []}


def _nested_snapshot(store, pipeline_id: str) -> str:
    """Three levels: root -> `outer` -> `middle` -> `leaf_script`."""
    middle_dag = {
        "nodes": [{"id": "inner", "type": "pipeline", "config": {"pipeline": "leaf"}}],
        "edges": [],
        "sub_dags": {"inner": _leaf_dag("leaf_script")},
    }
    outer_dag = {
        "nodes": [{"id": "middle", "type": "pipeline", "config": {"pipeline": "middle"}}],
        "edges": [],
        "sub_dags": {"middle": middle_dag},
    }
    root_nodes = [
        {"id": "outer", "type": "pipeline", "config": {"pipeline": "outer"}},
        {"id": "plain", "type": "script", "config": {}},
    ]
    return store.save_dag_snapshot(pipeline_id, root_nodes, [], {"outer": outer_dag})


def _seed_nested_run(store, db_path, statuses=None):
    pipeline_id, project_id = str(uuid.uuid4()), str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = _nested_snapshot(store, pipeline_id)
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    return run_id, project_id


def test_scoped_dag_depth_three_returns_callee_topology_and_states(store, db_path):
    run_id, project_id = _seed_nested_run(store, db_path)
    scope_1 = f"{run_id}/outer"
    scope_2 = f"{scope_1}/middle"
    scope_3 = f"{scope_2}/inner"
    _insert_node_run(db_path, "nr-0", run_id, "outer", variable_scope=run_id)
    _insert_node_run(db_path, "nr-1", run_id, "middle", variable_scope=scope_1)
    _insert_node_run(db_path, "nr-2", run_id, "inner", variable_scope=scope_2)
    _insert_node_run(
        db_path, "nr-3", run_id, "leaf_script", status="completed", variable_scope=scope_3
    )

    dag = store.get_dag_with_states(run_id, project_id, scope_3)

    assert dag["variable_scope"] == scope_3
    assert [n["id"] for n in dag["nodes"]] == ["leaf_script"]
    assert dag["nodes"][0]["run_state"] == "completed"
    top = store.get_dag_with_states(run_id, project_id)
    assert {n["id"]: n["run_state"] for n in top["nodes"]}["outer"] == "running"
    mid = store.get_dag_with_states(run_id, project_id, scope_1)
    assert [n["id"] for n in mid["nodes"]] == ["middle"]
    assert mid["nodes"][0]["config"] == {"pipeline": "middle"}


def test_scoped_dag_unknown_scope_raises(store, db_path):
    run_id, project_id = _seed_nested_run(store, db_path)
    _insert_node_run(db_path, "nr-0", run_id, "outer", variable_scope=run_id)

    with pytest.raises(ScopeNotFoundError):
        store.get_dag_with_states(run_id, project_id, f"{run_id}/nope")


def test_pipeline_node_scopes_null_before_start_and_single_after(store, db_path):
    run_id, project_id = _seed_nested_run(store, db_path)
    before = {n["id"]: n for n in store.get_dag_with_states(run_id, project_id)["nodes"]}
    assert before["outer"]["sub_run_scopes"] == []
    assert before["outer"]["variable_scope"] is None
    assert before["outer"]["sub_run_urgency"] is None
    assert "sub_run_scopes" not in before["plain"]

    _insert_node_run(db_path, "nr-0", run_id, "outer", variable_scope=run_id)
    _insert_node_run(db_path, "nr-1", run_id, "middle", variable_scope=f"{run_id}/outer")
    after = {n["id"]: n for n in store.get_dag_with_states(run_id, project_id)["nodes"]}
    assert after["outer"]["sub_run_scopes"] == [f"{run_id}/outer"]
    assert after["outer"]["variable_scope"] == f"{run_id}/outer"
    assert after["outer"]["sub_run_urgency"] == "running"


def test_pipeline_node_fan_out_lists_one_scope_per_branch(store, db_path):
    run_id, project_id = _seed_nested_run(store, db_path)
    branch_a = "11111111-1111-4111-8111-111111111111"
    branch_b = "22222222-2222-4222-8222-222222222222"
    _insert_node_run(db_path, "nr-a", run_id, branch_a, short_id="outer", variable_scope=run_id)
    _insert_node_run(db_path, "nr-b", run_id, branch_b, short_id="outer", variable_scope=run_id)
    _insert_node_run(db_path, "nr-a1", run_id, "middle", variable_scope=f"{run_id}/{branch_a}")
    _insert_node_run(db_path, "nr-b1", run_id, "middle", variable_scope=f"{run_id}/{branch_b}")

    node = {n["id"]: n for n in store.get_dag_with_states(run_id, project_id)["nodes"]}["outer"]

    assert node["sub_run_scopes"] == [f"{run_id}/{branch_a}", f"{run_id}/{branch_b}"]
    assert node["variable_scope"] is None


def test_sub_run_urgency_precedence_over_whole_subtree(store, db_path):
    run_id, project_id = _seed_nested_run(store, db_path)
    scope_1 = f"{run_id}/outer"
    _insert_node_run(db_path, "nr-0", run_id, "outer", variable_scope=run_id)
    _insert_node_run(db_path, "nr-1", run_id, "middle", variable_scope=scope_1)

    def urgency():
        nodes = store.get_dag_with_states(run_id, project_id)["nodes"]
        return {n["id"]: n for n in nodes}["outer"]["sub_run_urgency"]

    assert urgency() == "running"
    _insert_node_run(
        db_path, "nr-f", run_id, "x", status="failed", variable_scope=f"{scope_1}/middle"
    )
    assert urgency() == "failed"
    _insert_node_run(
        db_path, "nr-h", run_id, "y", status="hitl_needed", variable_scope=f"{scope_1}/middle/inner"
    )
    assert urgency() == "waiting_for_input"


def test_snapshot_round_trips_sub_dags_beside_nodes(store):
    sub_dags = {"outer": _leaf_dag("x")}
    snapshot_id = store.save_dag_snapshot("p", [{"id": "outer", "type": "pipeline"}], [], sub_dags)

    assert store.get_dag_snapshot(snapshot_id)["sub_dags"] == sub_dags
    assert store.latest_snapshot_for_pipeline("p")["sub_dags"] == sub_dags
    plain = store.save_dag_snapshot("q", [], [])
    assert store.get_dag_snapshot(plain)["sub_dags"] == {}


def test_build_sub_dags_skips_a_failing_callee_and_keeps_siblings(tmp_path, monkeypatch):
    """bug-002: one callee that raises must not drop the other callees."""
    from artalized_server import run_monitor

    nodes = [
        {"id": "bad", "type": "pipeline", "config": {"pipeline": "bad"}},
        {"id": "good", "type": "pipeline", "config": {"pipeline": "good"}},
    ]
    good = {"nodes": [{"id": "g", "type": "script", "config": {}}], "edges": [], "sub_dags": {}}

    def fake_callee(node, workspace_root, depth):
        if node["id"] == "bad":
            raise RuntimeError("resolution failed")
        return good

    monkeypatch.setattr(run_monitor, "_callee_dag", fake_callee)

    assert build_sub_dags(nodes, tmp_path) == {"good": good}


def test_segment_matches_key_strips_engine_attempt_suffix():
    from artalized_pipeline.ids import attempt_scope_suffix
    from artalized_server.run_monitor import _segment_matches_key

    assert _segment_matches_key(f"outer{attempt_scope_suffix(3)}", {"outer"})
    assert _segment_matches_key("outer", {"outer"})
    assert not _segment_matches_key("other", {"outer"})


def test_history_columns_migration_adds_columns_and_index_to_preexisting_db(store, db_path):
    """REQ-SERVER-039 AC-001: a DB predating the node-history columns gains them
    plus `idx_node_runs_identity` on reopen, with defaults on existing rows."""
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        DROP INDEX IF EXISTS idx_node_runs_identity;
        CREATE TABLE node_runs_legacy (
            id TEXT PRIMARY KEY, run_id TEXT, node_id TEXT, short_id TEXT,
            status TEXT, start_timestamp TEXT, end_timestamp TEXT,
            failure_reason TEXT, output TEXT, output_detail TEXT,
            variable_scope TEXT, failure_diagnostic TEXT, pack_revision TEXT
        );
        INSERT INTO node_runs_legacy (id, run_id, node_id, status, start_timestamp)
            VALUES ('nr-legacy', 'run-legacy', 'n', 'completed', '2026-01-01T00:00:00Z');
        DROP TABLE node_runs;
        ALTER TABLE node_runs_legacy RENAME TO node_runs;
        """
    )
    conn.commit()
    conn.close()

    RunMonitorStore(db_path)
    RunMonitorStore(db_path)

    conn = sqlite3.connect(db_path)
    try:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(node_runs)")}
        indexes = {row[1] for row in conn.execute("PRAGMA index_list(node_runs)")}
        legacy_row = conn.execute(
            "SELECT node_identity, sub_run_depth, detail_pruned FROM node_runs"
        ).fetchone()
    finally:
        conn.close()
    assert {
        "node_identity",
        "definition_hash",
        "execution_root_commit",
        "sub_run_depth",
        "detail_pruned",
    } <= columns
    assert "idx_node_runs_identity" in indexes
    assert legacy_row == (None, 0, 0)


def test_recover_orphaned_runs_fails_a_recovering_node_run(store, db_path):
    """REQ-UI-114: a recovery cut short by a crash is swept like a running node."""
    branch = store.get_or_create_branch("pipe-A", "main")
    snap_id = store.save_dag_snapshot("pipe-A", [], [])
    run = store.create_run("pipe-A", branch["id"], "api", snap_id)
    store.transition_run(run["id"], "running")
    _insert_node_run(db_path, "nr-recovering", run["id"], "scan", status="recovering")

    summary = store.recover_orphaned_runs()

    assert summary["node_runs"] == 1
    assert store.get_node_run("nr-recovering")["status"] == "failed"


def test_sub_run_urgency_treats_a_recovering_node_as_activity():
    """REQ-UI-114: a callee node under recovery rolls up as running, not idle."""
    assert dict(_URGENCY_BY_NODE_RUN_STATUS)["recovering"] == "running"


# ---------------------------------------------------------------------------
# REQ-UI-116: Agent Watchdog repair runs are addressable from the failed node
# ---------------------------------------------------------------------------

_RECOVERY = "__agent_watchdog_recovery"


def _repair_pipeline_dag() -> dict:
    return {
        "nodes": [
            {"id": "begin", "type": "start", "config": {}},
            {"id": "patch", "type": "script", "config": {}},
        ],
        "edges": [{"from": "begin", "to": "patch"}],
        "sub_dags": {},
    }


def _repair_snapshot(store, pipeline_id: str) -> str:
    """Root `deploy` (script) and `sub` (pipeline) nodes; the repair pipeline is embedded."""
    sub_dag = {
        "nodes": [{"id": "inner", "type": "script", "config": {}}],
        "edges": [],
        "sub_dags": {REPAIR_DAG_KEY: _repair_pipeline_dag()},
    }
    root_nodes = [
        {"id": "deploy", "type": "script", "config": {}},
        {"id": "sub", "type": "pipeline", "config": {"pipeline": "sub"}},
    ]
    return store.save_dag_snapshot(
        pipeline_id,
        root_nodes,
        [],
        {"sub": sub_dag, REPAIR_DAG_KEY: _repair_pipeline_dag()},
    )


def _seed_repair_run(store, db_path):
    pipeline_id, project_id = str(uuid.uuid4()), str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snapshot_id = _repair_snapshot(store, pipeline_id)
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snapshot_id)
    return run_id, project_id


def _nodes_by_id(store, run_id, project_id, scope=None) -> dict:
    dag = store.get_dag_with_states(run_id, project_id, scope)
    return {node["id"]: node for node in dag["nodes"]}


def test_a_failed_script_node_lists_one_repair_run_per_attempt(store, db_path):
    run_id, project_id = _seed_repair_run(store, db_path)
    _insert_node_run(db_path, "nr-deploy", run_id, "deploy", status="failed", variable_scope=run_id)
    for attempt, suffix in ((2, f"{_RECOVERY}_2"), (1, _RECOVERY)):
        _insert_node_run(
            db_path,
            f"nr-patch-{attempt}",
            run_id,
            "patch",
            status="failed" if attempt == 1 else "running",
            variable_scope=f"{run_id}/deploy{suffix}",
        )

    nodes = _nodes_by_id(store, run_id, project_id)

    assert nodes["deploy"]["repair_runs"] == [
        {
            "kind": "agent_watchdog_repair",
            "scope": f"{run_id}/deploy{_RECOVERY}",
            "attempt": 1,
            "item_key": None,
            "urgency": "failed",
        },
        {
            "kind": "agent_watchdog_repair",
            "scope": f"{run_id}/deploy{_RECOVERY}_2",
            "attempt": 2,
            "item_key": None,
            "urgency": "running",
        },
    ]
    assert nodes["sub"]["repair_runs"] == []
    assert "sub_run_scopes" not in nodes["deploy"]


def test_a_repair_run_of_a_failed_pipeline_node_is_not_one_of_its_sub_runs(store, db_path):
    run_id, project_id = _seed_repair_run(store, db_path)
    _insert_node_run(db_path, "nr-sub", run_id, "sub", status="failed", variable_scope=run_id)
    _insert_node_run(db_path, "nr-inner", run_id, "inner", variable_scope=f"{run_id}/sub")
    _insert_node_run(
        db_path, "nr-patch", run_id, "patch", variable_scope=f"{run_id}/sub{_RECOVERY}"
    )

    node = _nodes_by_id(store, run_id, project_id)["sub"]

    assert node["sub_run_scopes"] == [f"{run_id}/sub"]
    assert [entry["scope"] for entry in node["repair_runs"]] == [f"{run_id}/sub{_RECOVERY}"]


def test_a_fan_out_item_repair_run_carries_the_failed_executions_item_key(store, db_path):
    run_id, project_id = _seed_repair_run(store, db_path)
    storage_key = "fan.branches.1.nodes.deploy"
    _insert_node_run(
        db_path,
        "nr-item",
        run_id,
        storage_key,
        status="failed",
        short_id="deploy",
        variable_scope=run_id,
    )
    sqlite3.connect(db_path).execute(
        "UPDATE node_runs SET item_key = 'fan/1' WHERE id = 'nr-item'"
    ).connection.commit()
    _insert_node_run(
        db_path, "nr-patch", run_id, "patch", variable_scope=f"{run_id}/{storage_key}{_RECOVERY}"
    )

    node = _nodes_by_id(store, run_id, project_id)["deploy"]

    assert [(e["scope"], e["item_key"]) for e in node["repair_runs"]] == [
        (f"{run_id}/{storage_key}{_RECOVERY}", "fan/1")
    ]


def _insert_item_execution(
    db_path: Path,
    run_id: str,
    item: int,
    attempt: int,
    status: str,
    seconds: int,
    failure_reason: str | None = None,
) -> None:
    """Store one attempt of the `deploy` step in one fan-out branch, `seconds` long."""
    node_run_id = f"nr-{item}-{attempt}"
    _insert_node_run(
        db_path,
        node_run_id,
        run_id,
        f"fan.branches.{item}.nodes.deploy",
        status=status,
        start_timestamp="2026-01-01T00:00:00Z",
        failure_reason=failure_reason,
        short_id="deploy",
        variable_scope=run_id,
    )
    conn = sqlite3.connect(db_path)
    conn.execute(
        "UPDATE node_runs SET item_key = ?, attempt = ?, end_timestamp = ? WHERE id = ?",
        (f"fan/{item}", attempt, f"2026-01-01T00:00:{seconds:02d}Z", node_run_id),
    )
    conn.commit()
    conn.close()


def test_item_runs_carry_the_attempt_and_the_node_follows_the_latest_one(store, db_path):
    """REQ-BUG-044 AC-007: attempts of a branch are told apart, and an earlier one is history."""
    run_id, project_id = _seed_repair_run(store, db_path)
    # Stored out of order: concurrent branches record their rows in no fixed order.
    _insert_item_execution(db_path, run_id, item=10, attempt=1, status="skipped", seconds=0)
    _insert_item_execution(db_path, run_id, item=2, attempt=2, status="skipped", seconds=0)
    _insert_item_execution(
        db_path, run_id, item=2, attempt=1, status="failed", seconds=3, failure_reason="exit 2"
    )

    node = _nodes_by_id(store, run_id, project_id)["deploy"]

    assert [(e["item_key"], e["attempt"], e["status"]) for e in node["item_runs"]] == [
        ("fan/2", 1, "failed"),
        ("fan/2", 2, "skipped"),
        ("fan/10", 1, "skipped"),
    ]
    assert node["run_state"] == "skipped"
    assert node["failure_reason"] is None
    assert node["elapsed_seconds"] == 3.0


def test_a_repair_scope_resolves_to_the_embedded_repair_pipeline_dag(store, db_path):
    run_id, project_id = _seed_repair_run(store, db_path)
    scope = f"{run_id}/deploy{_RECOVERY}"
    _insert_node_run(db_path, "nr-deploy", run_id, "deploy", status="failed", variable_scope=run_id)
    _insert_node_run(db_path, "nr-begin", run_id, "begin", status="completed", variable_scope=scope)
    _insert_node_run(db_path, "nr-patch", run_id, "patch", status="failed", variable_scope=scope)

    dag = store.get_dag_with_states(run_id, project_id, scope)

    assert dag["variable_scope"] == scope
    assert [(n["id"], n["run_state"]) for n in dag["nodes"]] == [
        ("begin", "completed"),
        ("patch", "failed"),
    ]
    assert dag["edges"] == [{"from": "begin", "to": "patch"}]


def test_a_repair_scope_inside_a_sub_run_resolves_to_that_levels_repair_dag(store, db_path):
    run_id, project_id = _seed_repair_run(store, db_path)
    sub_scope = f"{run_id}/sub"
    repair_scope = f"{sub_scope}/inner{_RECOVERY}"
    _insert_node_run(db_path, "nr-sub", run_id, "sub", variable_scope=run_id)
    _insert_node_run(
        db_path, "nr-inner", run_id, "inner", status="failed", variable_scope=sub_scope
    )
    _insert_node_run(db_path, "nr-patch", run_id, "patch", variable_scope=repair_scope)

    dag = store.get_dag_with_states(run_id, project_id, repair_scope)

    assert [n["id"] for n in dag["nodes"]] == ["begin", "patch"]
    inner = _nodes_by_id(store, run_id, project_id, sub_scope)["inner"]
    assert [e["scope"] for e in inner["repair_runs"]] == [repair_scope]


def test_a_repair_scope_of_a_node_that_never_ran_is_not_found(store, db_path):
    run_id, project_id = _seed_repair_run(store, db_path)
    scope = f"{run_id}/ghost{_RECOVERY}"
    _insert_node_run(db_path, "nr-deploy", run_id, "deploy", variable_scope=run_id)
    _insert_node_run(db_path, "nr-patch", run_id, "patch", variable_scope=scope)

    with pytest.raises(ScopeNotFoundError):
        store.get_dag_with_states(run_id, project_id, scope)


def test_a_repair_scope_without_an_embedded_repair_dag_is_not_found(store, db_path):
    pipeline_id, project_id = str(uuid.uuid4()), str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    snapshot_id = store.save_dag_snapshot(
        pipeline_id, [{"id": "deploy", "type": "script", "config": {}}], []
    )
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snapshot_id)
    scope = f"{run_id}/deploy{_RECOVERY}"
    _insert_node_run(db_path, "nr-deploy", run_id, "deploy", variable_scope=run_id)
    _insert_node_run(db_path, "nr-patch", run_id, "patch", variable_scope=scope)

    with pytest.raises(ScopeNotFoundError):
        store.get_dag_with_states(run_id, project_id, scope)


def test_recovery_outputs_are_part_of_the_node_run_shape(store, db_path):
    run_id, project_id = _seed_repair_run(store, db_path)
    _insert_node_run(db_path, "nr-plain", run_id, "deploy", variable_scope=run_id)
    _insert_node_run(db_path, "nr-recovered", run_id, "sub", variable_scope=run_id)
    connection = sqlite3.connect(db_path)
    connection.execute(
        "UPDATE node_runs SET recovery_outputs = ? WHERE id = 'nr-recovered'",
        ('[{"attempt": 1, "output": "repaired"}]',),
    )
    connection.commit()
    connection.close()

    node_runs = {
        nr["id"]: nr for nr in store.get_run_with_node_runs(run_id, project_id)["node_runs"]
    }

    assert node_runs["nr-plain"]["recovery_outputs"] == []
    assert node_runs["nr-recovered"]["recovery_outputs"] == [{"attempt": 1, "output": "repaired"}]


def test_read_watchdog_repair_reference_reads_only_an_enabled_pipeline_binding(tmp_path):
    def reference(watchdog: str) -> str | None:
        path = tmp_path / "pipeline.yaml"
        path.write_text(f"pipeline:\n  id: p\n{watchdog}  nodes: {{}}\n")
        return read_watchdog_repair_reference(path)

    assert reference("  watchdog:\n    pipeline: reference:example-watchdog-patch\n") == (
        "reference:example-watchdog-patch"
    )
    assert reference("  watchdog:\n    skill: recovery\n") is None
    assert reference("  watchdog:\n    pipeline: a:b\n    enabled: false\n") is None
    assert reference("") is None
    assert read_watchdog_repair_reference(tmp_path / "missing.yaml") is None


def test_build_sub_dags_embeds_the_bound_repair_pipeline_dag(tmp_path, monkeypatch):
    from artalized_server import run_monitor

    repair = _repair_pipeline_dag()
    monkeypatch.setattr(
        run_monitor, "_referenced_pipeline_dag", lambda reference, root, depth: repair
    )

    assert build_sub_dags([], tmp_path, repair_reference="reference:example-watchdog-patch") == {
        REPAIR_DAG_KEY: repair
    }
    assert build_sub_dags([], tmp_path) == {}


def test_build_sub_dags_skips_an_unresolvable_repair_pipeline(tmp_path):
    assert build_sub_dags([], tmp_path, repair_reference="nobody:nothing") == {}


def test_node_runs_migration_adds_recovery_outputs_to_a_preexisting_db(db_path):
    RunMonitorStore(db_path)
    connection = sqlite3.connect(db_path)
    connection.execute("ALTER TABLE node_runs DROP COLUMN recovery_outputs")
    connection.commit()
    connection.close()

    RunMonitorStore(db_path)

    connection = sqlite3.connect(db_path)
    try:
        columns = {row[1] for row in connection.execute("PRAGMA table_info(node_runs)")}
    finally:
        connection.close()
    assert "recovery_outputs" in columns


# ---------------------------------------------------------------------------
# REQ-PIPELINE-134: schema of a continuation, two-writer parity
# ---------------------------------------------------------------------------

_CONTINUATION_RUN_COLUMNS = {
    "is_continuation",
    "continuation_rerun",
    "workspace_state",
    "workspace_acceptance",
}


def _table_columns(db_path, table: str) -> set[str]:
    connection = sqlite3.connect(db_path)
    try:
        return {row[1] for row in connection.execute(f"PRAGMA table_info({table})")}
    finally:
        connection.close()


def test_continuation_columns_are_migrated_onto_a_preexisting_db(db_path):
    RunMonitorStore(db_path)
    connection = sqlite3.connect(db_path)
    for column in _CONTINUATION_RUN_COLUMNS:
        connection.execute(f"ALTER TABLE runs DROP COLUMN {column}")
    connection.execute("ALTER TABLE node_runs DROP COLUMN reused_from_node_run_id")
    connection.commit()
    connection.close()

    RunMonitorStore(db_path)
    RunMonitorStore(db_path)

    assert _CONTINUATION_RUN_COLUMNS <= _table_columns(db_path, "runs")
    assert "reused_from_node_run_id" in _table_columns(db_path, "node_runs")


def test_both_writers_produce_the_same_continuation_schema(tmp_path):
    from artalized_pipeline.identity import IdentityStore

    engine_db = tmp_path / "engine.db"
    server_db = tmp_path / "server.db"
    IdentityStore(engine_db)
    RunMonitorStore(server_db)

    expected = {
        "runs": _CONTINUATION_RUN_COLUMNS,
        "node_runs": {"reused_from_node_run_id"},
    }
    for table, columns in expected.items():
        assert columns <= _table_columns(engine_db, table)
        assert columns <= _table_columns(server_db, table)


_ENTRY_PLAN_RUN_COLUMNS = {"entry_plan", "started_from_entry_plan", "fresh_over_existing_work"}


def test_entry_plan_columns_are_migrated_onto_a_preexisting_db(db_path):
    RunMonitorStore(db_path)
    connection = sqlite3.connect(db_path)
    for column in _ENTRY_PLAN_RUN_COLUMNS:
        connection.execute(f"ALTER TABLE runs DROP COLUMN {column}")
    connection.execute("ALTER TABLE node_runs DROP COLUMN assumed")
    connection.commit()
    connection.close()

    RunMonitorStore(db_path)
    RunMonitorStore(db_path)

    assert _ENTRY_PLAN_RUN_COLUMNS <= _table_columns(db_path, "runs")
    assert "assumed" in _table_columns(db_path, "node_runs")


def test_both_writers_produce_the_same_entry_plan_schema(tmp_path):
    from artalized_pipeline.identity import IdentityStore

    engine_db = tmp_path / "engine.db"
    server_db = tmp_path / "server.db"
    IdentityStore(engine_db)
    RunMonitorStore(server_db)

    for table, columns in (("runs", _ENTRY_PLAN_RUN_COLUMNS), ("node_runs", {"assumed"})):
        assert columns <= _table_columns(engine_db, table)
        assert columns <= _table_columns(server_db, table)


def test_a_continuation_row_is_marked_linked_and_leaves_its_source_untouched(store):
    branch = store.get_or_create_branch("pipe-A", "main")
    snapshot_id = store.save_dag_snapshot("pipe-A", [], [])
    source = store.create_run("pipe-A", branch["id"], "api", snapshot_id)
    store.transition_run(source["id"], "running")
    store.transition_run(source["id"], "failed", failure_reason="boom")
    source_before = store.get_run_raw(source["id"])

    continuation = store.create_run(
        "pipe-A",
        branch["id"],
        "api",
        snapshot_id,
        parent_run_id=source["id"],
        is_continuation=True,
        continuation_rerun=["second"],
        origin_url="git@host:team/repo.git",
    )

    row = store.get_run_raw(continuation["id"])
    assert row["continuation_of"] == source["id"]
    assert row["continuation_rerun"] == ["second"]
    assert store.get_run_raw(source["id"]) == source_before
    assert "continuation_of" not in source_before


# ---------------------------------------------------------------------------
# REQ-BUG-030 AC-003: the run row stores the profile the run resolved
# ---------------------------------------------------------------------------


def _write_pipeline(workspace: Path, declared_profile: str | None) -> None:
    workspace.mkdir(parents=True, exist_ok=True)
    declaration = f"  binding_profile: {declared_profile}\n" if declared_profile else ""
    (workspace / "p.yaml").write_text(
        "pipeline:\n  id: p\n" + declaration + "  nodes:\n    start:\n      type: start\n"
    )


def _activate(store: RunMonitorStore, workspace: Path, **kwargs) -> str:
    run_id = store.activate_for_trigger(
        pipeline_id="pipe-A",
        workspace_path=str(workspace),
        pipeline_config="p.yaml",
        trigger_source=kwargs.pop("trigger_source", "api"),
        **kwargs,
    )
    assert run_id is not None
    return run_id


@pytest.mark.parametrize("trigger_source", ["api", "auto_start", "schedule", "run_audit"])
def test_activation_without_a_profile_stores_default(store, tmp_path, trigger_source):
    _write_pipeline(tmp_path / "ws", None)

    run_id = _activate(store, tmp_path / "ws", trigger_source=trigger_source)

    assert store.get_run_raw(run_id)["binding_profile"] == "default"


def test_activation_without_a_profile_stores_the_declared_profile(store, tmp_path):
    _write_pipeline(tmp_path / "ws", "mock")

    run_id = _activate(store, tmp_path / "ws")

    assert store.get_run_raw(run_id)["binding_profile"] == "mock"


def test_an_explicit_profile_wins_over_the_declared_one(store, tmp_path):
    _write_pipeline(tmp_path / "ws", "mock")

    run_id = _activate(store, tmp_path / "ws", binding_profile="default")

    assert store.get_run_raw(run_id)["binding_profile"] == "default"


def test_a_node_replay_run_stores_the_profile_of_the_run_it_replays(store, db_path, tmp_path):
    """REQ-BUG-030 AC-003: the replay lane's row is never null for a source with a profile."""
    _write_pipeline(tmp_path / "ws", None)
    source_run_id = _activate(store, tmp_path / "ws", binding_profile="mock")
    _insert_node_run(db_path, "nr-source", source_run_id, "build", status="completed")

    replay_run_id = store.activate_for_replay(
        pipeline_id="pipe-A", replay_of_node_run_id="nr-source"
    )

    assert store.get_run_raw(replay_run_id)["binding_profile"] == "mock"


def test_a_node_replay_of_a_legacy_null_run_stores_the_freshly_resolved_profile(
    store, db_path, tmp_path
):
    """REQ-BUG-030 D-5/D-8: a replay of a pre-change run resolves like a fresh launch, never NULL."""
    workspace = tmp_path / "ws"
    _write_pipeline(workspace, "mock")
    _insert_pipeline_and_project(db_path, "pipe-A", "proj-A")
    connection = sqlite3.connect(db_path)
    connection.execute(
        "UPDATE pipelines SET workspace_path = ?, pipeline_config = 'p.yaml' WHERE id = 'pipe-A'",
        (str(workspace),),
    )
    connection.commit()
    connection.close()
    source_run_id = _activate(store, workspace)
    connection = sqlite3.connect(db_path)
    connection.execute("UPDATE runs SET binding_profile = NULL WHERE id = ?", (source_run_id,))
    connection.commit()
    connection.close()
    _insert_node_run(db_path, "nr-legacy-source", source_run_id, "build", status="completed")

    replay_run_id = store.activate_for_replay(
        pipeline_id="pipe-A", replay_of_node_run_id="nr-legacy-source"
    )

    assert store.get_run_raw(replay_run_id)["binding_profile"] == "mock"


def test_get_dag_with_states_reports_pre_rename_logic_node_as_agent_router(store, db_path):
    # REQ-PIPELINE-132: a snapshot recorded before the rename stores type "logic";
    # the monitor reports agent_router so a client only has to know the new name.
    pipeline_id = str(uuid.uuid4())
    project_id = str(uuid.uuid4())
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    branch_id = str(uuid.uuid4())
    _insert_branch(db_path, branch_id, pipeline_id)
    nodes = [
        {"id": "old", "type": "logic", "resource": "route-contract"},
        {"id": "new", "type": "agent_router", "resource": "route-contract"},
    ]
    snap_id = store.save_dag_snapshot(pipeline_id, nodes, [])
    run_id = str(uuid.uuid4())
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)

    dag = store.get_dag_with_states(run_id, project_id)

    node_map = {n["id"]: n for n in dag["nodes"]}
    assert node_map["old"]["type"] == "agent_router"
    assert node_map["old"]["resource"] == node_map["new"]["resource"]


def test_pre_rename_logic_node_run_is_read_with_the_current_name_in_its_json(store, db_path):
    """REQ-PIPELINE-132 AC-004: the JSON a node run stores names the node type too."""
    pipeline_id, project_id, branch_id, run_id = (str(uuid.uuid4()) for _ in range(4))
    _insert_pipeline_and_project(db_path, pipeline_id, project_id)
    _insert_branch(db_path, branch_id, pipeline_id)
    snap_id = store.save_dag_snapshot(pipeline_id, [], [])
    _insert_run(db_path, run_id, pipeline_id, branch_id, dag_snapshot_id=snap_id)
    stored_detail = '{"kind": "logic", "selected_channel": "logic", "criteria": "Is it safe?"}'
    stored_diagnostic = '{"node_id": "route", "node_type": "logic", "exit_code": 1}'
    _insert_node_run(
        db_path,
        "nr-route",
        run_id,
        "route",
        status="failed",
        output_detail=stored_detail,
        failure_diagnostic=stored_diagnostic,
    )

    conn = sqlite3.connect(db_path)
    conn.execute("UPDATE node_runs SET node_type = 'logic' WHERE id = 'nr-route'")
    conn.commit()
    conn.close()

    listed = store.get_run_with_node_runs(run_id, project_id)["node_runs"][0]
    assert store.get_node_run("nr-route")["node_type"] == "agent_router"
    for node_run in (listed, store.get_node_run("nr-route")):
        assert json.loads(node_run["output_detail"]) == {
            "kind": "agent_router",
            "selected_channel": "logic",
            "criteria": "Is it safe?",
        }
        assert json.loads(node_run["failure_diagnostic"]) == {
            "node_id": "route",
            "node_type": "agent_router",
            "exit_code": 1,
        }

    conn = sqlite3.connect(db_path)
    stored = conn.execute("SELECT output_detail, failure_diagnostic FROM node_runs").fetchone()
    conn.close()
    assert stored == (stored_detail, stored_diagnostic)


def test_derive_node_resource_treats_logic_and_agent_router_alike():
    from artalized_server.run_monitor import _derive_node_resource

    data = {"contract": "route-contract"}
    assert _derive_node_resource("agent_router", data) == "route-contract"
    assert _derive_node_resource("logic", data) == _derive_node_resource("agent_router", data)


# ---------------------------------------------------------------------------
# DAG snapshot edge set and edge kinds (REQ-BUG-038)
# ---------------------------------------------------------------------------

_REPO_ROOT = Path(__file__).resolve().parents[2]
_REFERENCE_PIPELINES = sorted((_REPO_ROOT / "packs" / "reference" / "pipelines").glob("*.yaml"))

_LIFECYCLE_FIXTURE = """
pipeline:
  id: lifecycle
  nodes:
    begin:
      type: start
      run_lane: main
    call_breakdown:
      type: pipeline
      pipeline: breakdown
      input:
        trigger: "${nodes.begin.output}"
    resolve_open_questions:
      type: agent_router
      input:
        breakdown: "${nodes.call_breakdown.output}"
    call_implement:
      type: pipeline
      pipeline: implement
      input:
        proceed:
          from: "${nodes.resolve_open_questions.proceed}"
          when: "nodes.resolve_open_questions.proceed == true"
      inputs:
        tag: "${nodes.call_breakdown.output}"
    build_feedback_input:
      type: script
      input:
        implemented: "${nodes.call_implement.output}"
    call_feedback:
      type: pipeline
      pipeline: feedback
      input:
        feedback: "${nodes.build_feedback_input.output}"
    review_outcome:
      type: agent_router
      input:
        feedback: "${nodes.call_feedback.output}"
      retry:
        max_attempts: 3
        from: call_implement
        when: "nodes.review_outcome.retry == true"
    call_test:
      type: pipeline
      pipeline: test
      input:
        outcome: "${nodes.review_outcome.output}"
    finalize_gate:
      type: agent_router
      input:
        tested: "${nodes.call_test.output}"
    call_finalize:
      type: pipeline
      pipeline: finalize
      input:
        gate: "${nodes.finalize_gate.output}"
"""


def _edge_triples(edges: list[dict]) -> set[tuple[str, str, str | None]]:
    return {(edge["source"], edge["target"], edge.get("kind")) for edge in edges}


def _forward_pairs(edges: list[dict]) -> list[tuple[str, str]]:
    return [
        (edge["source"], edge["target"])
        for edge in edges
        if edge.get("kind") in ("data", "conditional")
    ]


def test_parse_pipeline_dag_lifecycle_edges_regression(tmp_path):
    """A conditional input, a pipeline node's `inputs:` and a `retry:` loop each draw an edge."""
    yaml_file = tmp_path / "lifecycle.yaml"
    yaml_file.write_text(_LIFECYCLE_FIXTURE)

    _nodes, edges = parse_pipeline_dag(yaml_file)

    triples = _edge_triples(edges)
    assert ("resolve_open_questions", "call_implement", "conditional") in triples
    assert ("call_breakdown", "call_implement", "data") in triples
    assert ("build_feedback_input", "call_feedback", "data") in triples
    assert ("review_outcome", "call_test", "data") in triples
    assert ("finalize_gate", "call_finalize", "data") in triples
    assert ("review_outcome", "call_implement", "retry") in triples


def test_parse_pipeline_dag_forward_edge_set_is_exact(tmp_path):
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: exact
  nodes:
    a:
      type: start
      run_lane: main
    b:
      type: agent_router
      input:
        upstream: "${nodes.a.output}"
    plain:
      type: script
      input:
        value: "${nodes.a.output}"
        again: "prefix ${nodes.a.output} suffix"
        self_ref: "${nodes.plain.output}"
        unknown: "${nodes.ghost.output}"
        setting: "${pipeline.goal}"
    gated:
      type: script
      input:
        flag:
          from: "${nodes.b.flag}"
          when: "nodes.b.flag == true"
    longhand:
      type: script
      input:
        value:
          from: "${nodes.b.output}"
          required: false
    contextual:
      type: agent
      prompt_file: prompts/contextual.md
      additional_context: "Read ${nodes.plain.output} first."
    prompted:
      type: agent
      prompt: "Summarise ${nodes.gated.output}."
    joined:
      type: merge
      converge:
        - " longhand.output "
        - "contextual .output"
    prompt_on_script:
      type: script
      prompt: "Ignored ${nodes.gated.output}."
    prompt_on_agent_router:
      type: agent_router
      prompt: "Ignored ${nodes.gated.output}."
    converge_on_script:
      type: script
      converge:
        - longhand.output
        - contextual.output
    called:
      type: pipeline
      pipeline: callee
      input:
        joined: "${nodes.joined.output}"
      inputs:
        extra: "${nodes.prompted.output}"
        same: "${nodes.joined.output}"
""")

    _nodes, edges = parse_pipeline_dag(yaml_file)

    assert _forward_pairs(edges) == [
        ("a", "b"),
        ("a", "plain"),
        ("b", "gated"),
        ("b", "longhand"),
        ("plain", "contextual"),
        ("gated", "prompted"),
        ("longhand", "joined"),
        ("contextual", "joined"),
        ("joined", "called"),
        ("prompted", "called"),
    ]
    assert len(edges) == len({(edge["source"], edge["target"]) for edge in edges})


def test_parse_pipeline_dag_drops_the_whole_value_string_input_form(tmp_path):
    """The engine refuses `input: <node>.<channel>`, so the snapshot draws no edge for it."""
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: legacy
  nodes:
    build:
      type: script
    test:
      type: script
      input: build.output
""")

    _nodes, edges = parse_pipeline_dag(yaml_file)

    assert edges == []


def test_parse_pipeline_dag_edge_kinds_and_fields(tmp_path):
    yaml_file = tmp_path / "pipeline.yaml"
    yaml_file.write_text("""
pipeline:
  id: kinds
  nodes:
    gate:
      type: agent_router
    plain:
      type: script
      input:
        value: "${nodes.gate.output}"
    gated:
      type: script
      input:
        value: "${nodes.gate.output}"
        first:
          from: "${nodes.gate.proceed}"
          when: "nodes.gate.proceed == true"
        second:
          from: "${nodes.gate.other}"
          when: "nodes.gate.other == true"
    review:
      type: agent_router
      input:
        checked: "${nodes.gated.output}"
      retry:
        max_attempts: 2
        from: gated
        when: "nodes.review.again == true"
    budgeted:
      type: agent_router
      input:
        checked: "${nodes.review.output}"
      retry:
        max_attempts:
          setting: review_budget
          offset: 1
        from: plain
        when: "nodes.budgeted.again == true"
""")

    _nodes, edges = parse_pipeline_dag(yaml_file)

    assert edges == [
        {"source": "gate", "target": "plain", "kind": "data"},
        {
            "source": "gate",
            "target": "gated",
            "kind": "conditional",
            "when": "nodes.gate.proceed == true",
        },
        {"source": "gated", "target": "review", "kind": "data"},
        {"source": "review", "target": "gated", "kind": "retry", "max_attempts": 2},
        {"source": "review", "target": "budgeted", "kind": "data"},
        {
            "source": "budgeted",
            "target": "plain",
            "kind": "retry",
            "max_attempts": {"setting": "review_budget", "offset": 1},
        },
    ]


def test_build_sub_dags_callee_edges_match_top_level_parser(tmp_path):
    pipelines_dir = tmp_path / ".artalized" / "pipelines"
    pipelines_dir.mkdir(parents=True)
    callee_file = pipelines_dir / "lifecycle.yaml"
    callee_file.write_text(_LIFECYCLE_FIXTURE)
    caller_file = pipelines_dir / "caller.yaml"
    caller_file.write_text("""
pipeline:
  id: caller
  nodes:
    run_lifecycle:
      type: pipeline
      pipeline: lifecycle
""")

    nodes, _edges = parse_pipeline_dag(caller_file, workspace_root=tmp_path)
    sub_dags = build_sub_dags(nodes, tmp_path)

    callee_edges = sub_dags["run_lifecycle"]["edges"]
    assert callee_edges == parse_pipeline_dag(callee_file, workspace_root=tmp_path)[1]
    triples = _edge_triples(callee_edges)
    assert ("resolve_open_questions", "call_implement", "conditional") in triples
    assert ("call_breakdown", "call_implement", "data") in triples
    assert ("review_outcome", "call_implement", "retry") in triples


def test_reference_pipelines_are_collected():
    assert _REFERENCE_PIPELINES, "packs/reference/pipelines/ holds no pipeline"


@pytest.mark.parametrize("pipeline_path", _REFERENCE_PIPELINES, ids=lambda path: path.name)
def test_dag_snapshot_agrees_with_engine_adjacency_for_reference_pipelines(pipeline_path):
    """The forward edges are the engine's adjacency plus `inputs:` reads; each `retry:` is an edge."""
    from artalized_pipeline.engine import (
        _build_adjacency,
        _extract_node_refs,
        load_pipeline_config,
    )

    config = load_pipeline_config(pipeline_path, _REPO_ROOT)
    _nodes, edges = parse_pipeline_dag(pipeline_path, workspace_root=_REPO_ROOT)

    forward = set(_forward_pairs(edges))
    retries = {(edge["source"], edge["target"]) for edge in edges if edge.get("kind") == "retry"}
    engine_ordered = {
        (upstream_id, downstream_id)
        for upstream_id, downstream_ids in _build_adjacency(config).items()
        for downstream_id in downstream_ids
    }
    read_through_inputs = {
        (upstream_id, node.id)
        for node in config.nodes
        if node.pipeline_node_config is not None
        for upstream_id, _ in _extract_node_refs(node.pipeline_node_config.inputs)
    }
    assert forward == engine_ordered | read_through_inputs
    assert retries == {
        (node.id, node.retry.from_node) for node in config.nodes if node.retry is not None
    }
