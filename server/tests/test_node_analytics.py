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

"""REQ-UI-112 AC-001..AC-004: node analytics aggregates, series, comparison and rollup."""

import sqlite3
import uuid

import pytest

from artalized_pipeline import history_config
from artalized_server import node_analytics as analytics_module
from artalized_server.node_analytics import NodeAnalyticsQueryError
from artalized_server.node_history import NodeHistoryQueryError
from artalized_server.run_monitor import RunMonitorStore

IDENTITY = "pack:pipe/node"


@pytest.fixture
def db_path(tmp_path):
    return tmp_path / "state.db"


@pytest.fixture
def store(db_path):
    return RunMonitorStore(db_path)


@pytest.fixture
def project(db_path, store):
    """A project with one pipeline and two runs; returns the ids as a namespace dict."""
    project_id, pipeline_id, branch_id = (str(uuid.uuid4()) for _ in range(3))
    workspace = f"/project/{project_id}"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS pipelines (
            id TEXT PRIMARY KEY, workspace_path TEXT NOT NULL, pipeline_config TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'registered', retry_count INTEGER NOT NULL DEFAULT 0,
            max_retries INTEGER NOT NULL DEFAULT 3, last_error TEXT, pid INTEGER,
            scheduled_at TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS projects (
            id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE, workspace_path TEXT NOT NULL UNIQUE,
            created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
        """
    )
    conn.execute(
        "INSERT INTO pipelines VALUES (?, ?, 'p.yaml', 'registered', 0, 3, NULL, NULL, NULL, 'z', 'z')",
        (pipeline_id, workspace),
    )
    conn.execute("INSERT INTO projects VALUES (?, 'proj', ?, 'z', 'z')", (project_id, workspace))
    conn.execute(
        "INSERT INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, on_cap_reached, "
        "created_at) VALUES (?, ?, 'main', 1, 'queue', 'z')",
        (branch_id, pipeline_id),
    )
    conn.commit()
    conn.close()
    return {"project_id": project_id, "pipeline_id": pipeline_id, "branch_id": branch_id}


def _add_run(db_path, project, run_id, number, pipeline_id=None, parent_run_id=None):
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
        "dag_snapshot_id, status, start_timestamp, parent_run_id) "
        "VALUES (?, ?, ?, ?, 'api', 'snap', 'completed', '2026-01-01T00:00:00Z', ?)",
        (
            run_id,
            pipeline_id or project["pipeline_id"],
            project["branch_id"],
            number,
            parent_run_id,
        ),
    )
    conn.commit()
    conn.close()


@pytest.fixture
def runs(db_path, project):
    _add_run(db_path, project, "run-a", 1)
    _add_run(db_path, project, "run-b", 2)
    return project["project_id"]


def _execution(
    db_path,
    node_run_id,
    second,
    run_id="run-a",
    identity=IDENTITY,
    definition_hash="h1",
    duration=2,
    **extra,
):
    columns = {
        "id": node_run_id,
        "run_id": run_id,
        "node_id": "node",
        "status": "completed",
        "start_timestamp": f"2026-01-01T00:{second // 60:02d}:{second % 60:02d}Z",
        "end_timestamp": f"2026-01-01T00:{(second + duration) // 60:02d}:{(second + duration) % 60:02d}Z",
        "node_identity": identity,
        "definition_hash": definition_hash,
        "variable_scope": run_id,
        **extra,
    }
    conn = sqlite3.connect(db_path)
    conn.execute(
        f"INSERT INTO node_runs ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
        tuple(columns.values()),
    )
    conn.commit()
    conn.close()


def _add_incident(db_path, run_id, node_id, attempts):
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO engine_incidents (run_id, pipeline_id, node_id, failure_signature, "
        "failure_reason, attempts, created_at, last_occurred_at) "
        "VALUES (?, 'p', ?, 'sig', 'r', ?, 'z', 'z')",
        (run_id, node_id, attempts),
    )
    conn.commit()
    conn.close()


def test_aggregates_match_hand_computed_values(store, db_path, runs):
    # Durations 1..20 s (p95 = 19 s < max = 20 s); the 20 s run failed; one retry; every
    # token kind carries a distinct per-execution value so a miswired kind cannot pass.
    for index in range(1, 21):
        extra = {
            "usage_input_tokens": index * 10,
            "usage_output_tokens": index,
            "usage_cache_creation_tokens": index * 100,
            "usage_cache_read_tokens": index * 1000,
            "usage_thinking_tokens": index * 3,
        }
        if index == 20:
            extra["status"] = "failed"
        if index == 2:
            extra["attempt"] = 2
        if index <= 4:
            extra["reported_cost"] = 0.5
        _execution(db_path, f"nr-{index}", index * 20, duration=index, **extra)
    _execution(db_path, "nr-running", 500, status="running", end_timestamp=None)
    _execution(db_path, "nr-cancelled", 510, status="cancelled")
    _add_incident(db_path, "run-a", "node", 3)
    # Incidents of another run and of another node must not be attributed to these rows.
    _add_incident(db_path, "run-b", "node", 5)
    _add_incident(db_path, "run-a", "other-node", 7)

    analytics = store.node_analytics(runs, IDENTITY)
    aggregates = analytics["aggregates"]

    # One incident row at run+node level counts for every row of that run and node.
    assert aggregates["execution_count"] == 22
    assert aggregates["status_counts"] == {
        "completed": 19,
        "failed": 1,
        "cancelled": 1,
        "skipped": 0,
        "other": 1,
    }
    assert aggregates["failure_rate"] == 0.05
    assert aggregates["duration_seconds"] == {
        "p50": 10.0,
        "p95": 19.0,
        "max": 20.0,
        "sample_count": 20,
    }
    assert aggregates["tokens"]["input"] == {"total": 2100, "mean": 105.0, "reported_count": 20}
    assert aggregates["tokens"]["output"] == {"total": 210, "mean": 10.5, "reported_count": 20}
    assert aggregates["tokens"]["cache_creation"] == {
        "total": 21000,
        "mean": 1050.0,
        "reported_count": 20,
    }
    assert aggregates["tokens"]["cache_read"] == {
        "total": 210000,
        "mean": 10500.0,
        "reported_count": 20,
    }
    assert aggregates["tokens"]["thinking"] == {"total": 630, "mean": 31.5, "reported_count": 20}
    assert aggregates["tokens"]["total"] == {
        "total": 233940,
        "mean": 11697.0,
        "reported_count": 20,
    }
    assert aggregates["cost"] == {"total": 2.0, "mean": 0.5, "reported_count": 4}
    assert aggregates["retry_rate"] == round(1 / 22, 4)
    assert aggregates["watchdog_recovery_rate"] == 1.0
    assert aggregates["watchdog_recoveries"] == 66
    series_by_id = {point["node_run_id"]: point for point in analytics["series"]}
    assert series_by_id["nr-7"]["usage"] == {
        "input_tokens": 70,
        "output_tokens": 7,
        "cache_creation_tokens": 700,
        "cache_read_tokens": 7000,
        "thinking_tokens": 21,
    }
    assert series_by_id["nr-7"]["total_tokens"] == 7 * 1114
    assert series_by_id["nr-running"]["total_tokens"] is None


def test_empty_short_id_does_not_match_an_incident_without_a_node(store, db_path, runs):
    _execution(db_path, "nr-1", 0, short_id="")
    _add_incident(db_path, "run-a", "", 4)

    analytics = store.node_analytics(runs, IDENTITY)

    assert analytics["aggregates"]["watchdog_recoveries"] == 0
    assert analytics["series"][0]["watchdog_recoveries"] == 0


def test_empty_and_unreported_values_are_null_not_zero(store, db_path, runs):
    empty = store.node_analytics(runs, IDENTITY)
    assert empty["aggregates"]["execution_count"] == 0
    assert empty["aggregates"]["failure_rate"] is None
    assert empty["aggregates"]["retry_rate"] is None
    assert empty["aggregates"]["duration_seconds"]["p50"] is None
    assert empty["aggregates"]["cost"]["total"] is None
    assert empty["series"] == []

    _execution(db_path, "nr-1", 0, status="running", end_timestamp=None)
    only_running = store.node_analytics(runs, IDENTITY)["aggregates"]
    assert only_running["failure_rate"] is None
    assert only_running["duration_seconds"]["max"] is None
    assert only_running["tokens"]["input"]["mean"] is None


def test_aggregate_set_equals_the_listing_set_for_every_filter(store, db_path, runs):
    _execution(db_path, "nr-1", 0, definition_hash="h1", usage_input_tokens=10)
    _execution(
        db_path,
        "nr-2",
        10,
        run_id="run-b",
        definition_hash="h2",
        status="failed",
        usage_input_tokens=500,
    )
    _execution(
        db_path,
        "nr-3",
        20,
        run_id="run-b",
        definition_hash="h2",
        sub_run_depth=1,
        detail_pruned=1,
        usage_input_tokens=5,
    )
    for filters in (
        {},
        {"definition_hash": "h2"},
        {"status": "failed"},
        {"run_id": "run-a"},
        {"sub_run_depth": 1},
        {"min_tokens": 100},
        {"started_after": "2026-01-01T00:00:10Z"},
        {"served_model": "none"},
    ):
        listed = store.list_node_history(runs, IDENTITY, filters)["executions"]
        analytics = store.node_analytics(runs, IDENTITY, filters)
        assert analytics["aggregates"]["execution_count"] == len(listed), filters
        assert {p["node_run_id"] for p in analytics["series"]} == {e["node_run_id"] for e in listed}
    # A pruned execution still counts.
    assert (
        store.node_analytics(runs, IDENTITY, {"sub_run_depth": 1})["aggregates"]["execution_count"]
        == 1
    )
    with pytest.raises(NodeHistoryQueryError):
        store.node_analytics(runs, IDENTITY, {"bogus": 1})
    assert store.node_analytics(str(uuid.uuid4()), IDENTITY)["aggregates"]["execution_count"] == 0


def test_series_is_ascending_with_hash_change_markers(store, db_path, runs):
    for index, definition_hash in enumerate(("h1", "h1", "h2", "h2", "h1", "h1")):
        _execution(
            db_path,
            f"nr-{index}",
            index * 10,
            definition_hash=definition_hash,
            usage_input_tokens=5,
            usage_output_tokens=7,
            reported_cost=0.1,
            attempt=index + 1,
        )
    series = store.node_analytics(runs, IDENTITY)["series"]

    assert [p["node_run_id"] for p in series] == [f"nr-{i}" for i in range(6)]
    assert [p["hash_changed"] for p in series] == [False, False, True, False, True, False]
    first = series[0]
    assert first["definition_hash"] == "h1"
    assert first["total_tokens"] == 12
    assert first["usage"]["input_tokens"] == 5 and first["usage"]["thinking_tokens"] is None
    assert first["reported_cost"] == 0.1 and first["duration_seconds"] == 2.0
    assert first["attempt"] == 1 and first["status"] == "completed"
    assert first["watchdog_recoveries"] == 0


def test_single_hash_series_has_no_marker(store, db_path, runs):
    for index in range(3):
        _execution(db_path, f"nr-{index}", index * 10)
    assert not any(p["hash_changed"] for p in store.node_analytics(runs, IDENTITY)["series"])


def test_series_keeps_the_newest_points_and_flags_truncation(store, db_path, runs, monkeypatch):
    monkeypatch.setattr(analytics_module, "SERIES_LIMIT", 3)
    for index in range(5):
        _execution(db_path, f"nr-{index}", index * 10)
    result = store.node_analytics(runs, IDENTITY)

    assert [p["node_run_id"] for p in result["series"]] == ["nr-2", "nr-3", "nr-4"]
    assert result["series_truncated"] is True
    assert result["aggregates"]["execution_count"] == 5


def _seed_hashes(db_path):
    for index in range(6):
        extra = {"status": "failed"} if index == 0 else {}
        _execution(
            db_path, f"a-{index}", index * 10, definition_hash="aaaa1111", duration=2, **extra
        )
    for index in range(6):
        _execution(db_path, f"b-{index}", 100 + index * 10, definition_hash="bbbb2222", duration=4)
    for index in range(3):
        _execution(db_path, f"c-{index}", 200 + index * 10, definition_hash="cccc3333")


def test_compare_reports_deltas_when_both_sides_meet_the_minimum(store, db_path, runs):
    _seed_hashes(db_path)
    result = store.compare_node_definitions(runs, IDENTITY, "aaaa", "bbbb")

    assert result["min_sample"] == 5 and result["reason"] is None
    assert result["a"]["definition_hash"] == "aaaa1111"
    assert result["b"]["definition_hash"] == "bbbb2222"
    assert result["delta"]["failure_rate"] == {"absolute": round(-1 / 6, 4), "relative": -1.0}
    assert result["delta"]["duration_seconds.p95"]["absolute"] == 2.0
    assert result["delta"]["tokens.input.mean"] == {"absolute": None, "relative": None}


def test_compare_withholds_the_delta_below_the_minimum_sample(store, db_path, runs):
    _seed_hashes(db_path)
    short = store.compare_node_definitions(runs, IDENTITY, "aaaa", "cccc")
    assert short["delta"] is None
    assert short["reason"] == "side B has 3 executions, below the minimum sample of 5"
    assert short["a"]["aggregates"]["execution_count"] == 6
    assert short["b"]["aggregates"]["execution_count"] == 3

    assert store.compare_node_definitions(runs, IDENTITY, "aaaa", "cccc", min_sample=3)["delta"]

    both_short = store.compare_node_definitions(runs, IDENTITY, "aaaa", "bbbb", min_sample=7)
    assert both_short["delta"] is None
    assert both_short["reason"] == (
        "side A has 6 executions and side B has 6 executions, below the minimum sample of 7"
    )

    missing = store.compare_node_definitions(runs, IDENTITY, "aaaa", "zzzz")
    assert missing["b"]["definition_hash"] is None
    assert missing["delta"] is None and "side B has 0 executions" in missing["reason"]


def test_compare_minimum_sample_comes_from_the_server_config(
    store, db_path, runs, tmp_path, monkeypatch
):
    _seed_hashes(db_path)
    config = tmp_path / "config.toml"
    config.write_text("[server]\nanalytics_min_sample = 7\n")
    monkeypatch.setattr(history_config, "default_user_config_path", lambda: config)

    result = store.compare_node_definitions(runs, IDENTITY, "aaaa", "bbbb")

    assert result["min_sample"] == 7 and result["delta"] is None


def test_compare_rejects_invalid_input(store, db_path, runs):
    _seed_hashes(db_path)
    _execution(db_path, "a-extra", 300, definition_hash="aaaa9999")
    with pytest.raises(NodeAnalyticsQueryError, match="ambiguous"):
        store.compare_node_definitions(runs, IDENTITY, "aaaa", "bbbb")
    for bad_min_sample in (0, True, "5"):
        with pytest.raises(NodeAnalyticsQueryError, match="min_sample"):
            store.compare_node_definitions(
                runs, IDENTITY, "bbbb", "cccc", min_sample=bad_min_sample
            )
    with pytest.raises(NodeAnalyticsQueryError, match="definition_hash"):
        store.compare_node_definitions(
            runs, IDENTITY, "bbbb", "cccc", filters={"definition_hash": "x"}
        )


@pytest.fixture
def rollup_project(db_path, project):
    _add_run(db_path, project, "run-a", 1)
    _add_run(db_path, project, "run-b", 2)
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO pipelines VALUES ('pipe-other', ?, 'o.yaml', 'registered', 0, 3, NULL, NULL, NULL, 'z', 'z')",
        (f"/project/{project['project_id']}",),
    )
    conn.execute(
        "INSERT INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, "
        "on_cap_reached, created_at) VALUES ('br-other', 'pipe-other', 'main', 1, 'queue', 'z')"
    )
    conn.commit()
    conn.close()
    _add_run(db_path, project, "run-handoff", 3, pipeline_id="pipe-other", parent_run_id="run-a")
    _execution(
        db_path,
        "plan-1",
        0,
        run_id="run-a",
        identity="pack:pipe/plan",
        usage_input_tokens=1000,
        duration=3,
    )
    _execution(
        db_path,
        "plan-2",
        100,
        run_id="run-b",
        identity="pack:pipe/plan",
        usage_input_tokens=1000,
        duration=3,
    )
    _execution(
        db_path,
        "build-1",
        10,
        run_id="run-a",
        identity="pack:pipe/build",
        usage_input_tokens=100,
        duration=5,
    )
    _execution(
        db_path,
        "build-2",
        110,
        run_id="run-b",
        identity="pack:pipe/build",
        status="failed",
        usage_input_tokens=100,
        duration=5,
    )
    _execution(
        db_path,
        "check-1",
        20,
        run_id="run-a",
        identity="pack:sub/check",
        sub_run_depth=1,
        variable_scope="run-a/sub",
        duration=30,
    )
    _execution(
        db_path,
        "other-1",
        30,
        run_id="run-handoff",
        identity="pack:other/node",
        usage_input_tokens=9999,
    )
    return project


def _rollup_order(store, project, **kwargs):
    result = store.pipeline_rollup(project["project_id"], project["pipeline_id"], **kwargs)
    return [node["node_identity"] for node in result["nodes"]], result


def test_rollup_ranks_nodes_across_sub_runs_and_ignores_handoff_lineage(store, rollup_project):
    order, result = _rollup_order(store, rollup_project)

    assert order == ["pack:pipe/plan", "pack:pipe/build", "pack:sub/check"]
    assert result["sort_by"] == "total_tokens"
    depths = {node["node_identity"]: node["sub_run_depth"] for node in result["nodes"]}
    assert depths == {"pack:pipe/plan": 0, "pack:pipe/build": 0, "pack:sub/check": 1}


def test_rollup_sorts_by_failure_rate_and_p95_with_missing_values_last(store, rollup_project):
    by_failure, _ = _rollup_order(store, rollup_project, sort_by="failure_rate")
    # build 0.5, plan 0.0, check 0.0 (ties by identity); nothing is null here.
    assert by_failure == ["pack:pipe/build", "pack:pipe/plan", "pack:sub/check"]

    by_p95, _ = _rollup_order(store, rollup_project, sort_by="p95_duration")
    assert by_p95 == ["pack:sub/check", "pack:pipe/build", "pack:pipe/plan"]

    _execution(
        store._db_path,
        "run-only",
        500,
        run_id="run-a",
        identity="pack:pipe/pending",
        status="running",
        end_timestamp=None,
    )
    by_failure_with_null, _ = _rollup_order(store, rollup_project, sort_by="failure_rate")
    assert by_failure_with_null[-1] == "pack:pipe/pending"


def test_rollup_time_range_and_guards(store, rollup_project):
    order, result = _rollup_order(store, rollup_project, started_after="2026-01-01T00:01:00Z")
    assert order == ["pack:pipe/plan", "pack:pipe/build"]
    plan = next(node for node in result["nodes"] if node["node_identity"] == "pack:pipe/plan")
    assert plan["aggregates"]["execution_count"] == 1

    with pytest.raises(NodeAnalyticsQueryError):
        store.pipeline_rollup(
            rollup_project["project_id"], rollup_project["pipeline_id"], sort_by="x"
        )
    with pytest.raises(NodeAnalyticsQueryError):
        store.pipeline_rollup(
            rollup_project["project_id"], rollup_project["pipeline_id"], started_after=5
        )

    inverted = store.pipeline_rollup(
        rollup_project["project_id"],
        rollup_project["pipeline_id"],
        started_after="2026-01-01T01:00:00Z",
        started_before="2026-01-01T00:00:00Z",
    )
    assert inverted["nodes"] == []
    assert store.pipeline_rollup(str(uuid.uuid4()), rollup_project["pipeline_id"])["nodes"] == []
    assert store.pipeline_rollup(rollup_project["project_id"], "no-such-pipeline")["nodes"] == []


def _mark_replay(db_path, run_id, source_node_run_id="nr-source"):
    conn = sqlite3.connect(db_path)
    conn.execute(
        "UPDATE runs SET replay_of_node_run_id = ? WHERE id = ?", (source_node_run_id, run_id)
    )
    conn.commit()
    conn.close()


@pytest.fixture
def runs_with_replay(db_path, project, runs):
    """Two real executions in run-a plus one execution inside a replay run."""
    _add_run(db_path, project, "run-replay", 3)
    _mark_replay(db_path, "run-replay")
    _execution(db_path, "nr-1", 0, definition_hash="h1")
    _execution(db_path, "nr-2", 10, definition_hash="h1")
    _execution(db_path, "nr-replay", 20, run_id="run-replay", definition_hash="h1")
    return runs


def test_replay_runs_are_excluded_from_default_listing_and_analytics(
    store, db_path, runs_with_replay
):
    listing = store.list_node_history(runs_with_replay, IDENTITY)["executions"]
    analytics = store.node_analytics(runs_with_replay, IDENTITY)

    assert {e["node_run_id"] for e in listing} == {"nr-1", "nr-2"}
    assert analytics["aggregates"]["execution_count"] == 2


def test_include_replays_filter_brings_replay_executions_back(store, runs_with_replay):
    listing = store.list_node_history(runs_with_replay, IDENTITY, {"include_replays": True})
    analytics = store.node_analytics(runs_with_replay, IDENTITY, {"include_replays": True})
    excluded = store.node_analytics(runs_with_replay, IDENTITY, {"include_replays": False})

    assert {e["node_run_id"] for e in listing["executions"]} == {"nr-1", "nr-2", "nr-replay"}
    assert analytics["aggregates"]["execution_count"] == 3
    assert excluded["aggregates"]["execution_count"] == 2


def test_include_replays_must_be_a_boolean(store, runs_with_replay):
    with pytest.raises(NodeHistoryQueryError, match="include_replays"):
        store.node_analytics(runs_with_replay, IDENTITY, {"include_replays": "yes"})


def test_replay_runs_are_excluded_from_compare_and_rollup(store, db_path, runs_with_replay):
    _execution(db_path, "nr-b1", 30, definition_hash="h2")
    _execution(db_path, "nr-b-replay", 40, run_id="run-replay", definition_hash="h2")

    comparison = store.compare_node_definitions(
        runs_with_replay, IDENTITY, "h1", "h2", min_sample=1
    )
    rollup = store.pipeline_rollup(runs_with_replay, store_pipeline_id(db_path))

    assert comparison["a"]["aggregates"]["execution_count"] == 2
    assert comparison["b"]["aggregates"]["execution_count"] == 1
    assert rollup["nodes"][0]["aggregates"]["execution_count"] == 3


def test_definition_hash_aggregates_always_exclude_replays(db_path, runs_with_replay):
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    aggregates = analytics_module.definition_hash_aggregates(conn, "h1")
    conn.close()

    assert aggregates["execution_count"] == 2


def store_pipeline_id(db_path):
    conn = sqlite3.connect(db_path)
    pipeline_id = conn.execute("SELECT id FROM pipelines").fetchone()[0]
    conn.close()
    return pipeline_id
