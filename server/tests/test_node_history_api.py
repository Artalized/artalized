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

"""REQ-SERVER-039 AC-002/AC-003: node-history list and execution-detail queries."""

import json
import sqlite3
import uuid

import pytest

from artalized_pipeline.history_blobs import store_if_large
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
    """A project with one pipeline, branch and two runs; returns ids."""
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
    for number, run_id in enumerate(("run-a", "run-b"), start=1):
        conn.execute(
            "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
            "dag_snapshot_id, status, start_timestamp, binding_profile) "
            "VALUES (?, ?, ?, ?, 'api', 'snap', 'completed', '2026-01-01T00:00:00Z', ?)",
            (run_id, pipeline_id, branch_id, number, "mock" if run_id == "run-a" else "default"),
        )
    conn.commit()
    conn.close()
    return project_id


def _execution(db_path, node_run_id, run_id, second, definition_hash="h1", tokens=10, **extra):
    columns = {
        "id": node_run_id,
        "run_id": run_id,
        "node_id": "node",
        "status": "completed",
        "start_timestamp": f"2026-01-01T00:00:{second:02d}Z",
        "end_timestamp": f"2026-01-01T00:00:{second + 2:02d}Z",
        "node_identity": IDENTITY,
        "definition_hash": definition_hash,
        "usage_input_tokens": tokens,
        "served_model": "model-x",
        "pack_revision": "rev1",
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


def test_listing_is_newest_first_paged_and_scoped_to_the_project(store, db_path, project):
    for index in range(5):
        _execution(db_path, f"nr-{index}", "run-a", index * 3)
    page_one = store.list_node_history(project, IDENTITY, limit=2)
    page_two = store.list_node_history(project, IDENTITY, cursor=page_one["next_cursor"], limit=2)
    page_three = store.list_node_history(project, IDENTITY, cursor=page_two["next_cursor"], limit=2)

    ids = [e["node_run_id"] for p in (page_one, page_two, page_three) for e in p["executions"]]
    assert ids == ["nr-4", "nr-3", "nr-2", "nr-1", "nr-0"]
    assert page_three["next_cursor"] is None
    assert store.list_node_history(str(uuid.uuid4()), IDENTITY)["executions"] == []
    assert store.list_node_history(project, "other:identity")["executions"] == []


def test_filters_narrow_on_every_recorded_dimension(store, db_path, project):
    _execution(db_path, "nr-1", "run-a", 0, definition_hash="h1", tokens=10)
    _execution(db_path, "nr-2", "run-b", 10, definition_hash="h2", tokens=500, status="failed")
    _execution(db_path, "nr-3", "run-b", 20, definition_hash="h2", tokens=5, sub_run_depth=1)

    def ids(**filters):
        result = store.list_node_history(project, IDENTITY, filters)["executions"]
        return {e["node_run_id"] for e in result}

    assert ids(definition_hash="h2") == {"nr-2", "nr-3"}
    assert ids(status="failed") == {"nr-2"}
    assert ids(run_id="run-a") == {"nr-1"}
    assert ids(binding_profile="mock") == {"nr-1"}
    assert ids(sub_run_depth=1) == {"nr-3"}
    assert ids(min_tokens=100) == {"nr-2"}
    assert ids(max_tokens=10) == {"nr-1", "nr-3"}
    assert ids(started_after="2026-01-01T00:00:10Z") == {"nr-2", "nr-3"}
    assert ids(min_duration_seconds=3) == set()
    with pytest.raises(NodeHistoryQueryError):
        store.list_node_history(project, IDENTITY, {"bogus": 1})
    with pytest.raises(NodeHistoryQueryError):
        store.list_node_history(project, IDENTITY, cursor="not-a-cursor")


def test_served_model_and_pack_revision_filters_exclude_other_rows(store, db_path, project):
    _execution(db_path, "nr-1", "run-a", 0, served_model="model-x", pack_revision="rev1")
    _execution(db_path, "nr-2", "run-a", 10, served_model="model-y", pack_revision="rev2")
    _execution(db_path, "nr-3", "run-a", 20, served_model="model-x", pack_revision="rev2")

    def ids(**filters):
        result = store.list_node_history(project, IDENTITY, filters)["executions"]
        return {e["node_run_id"] for e in result}

    assert ids(served_model="model-x") == {"nr-1", "nr-3"}
    assert ids(served_model="model-y") == {"nr-2"}
    assert ids(pack_revision="rev2") == {"nr-2", "nr-3"}
    assert ids(served_model="model-x", pack_revision="rev2") == {"nr-3"}
    assert ids(served_model="model-z") == set()


def test_duration_range_filters_exclude_short_and_long_rows(store, db_path, project):
    _execution(db_path, "nr-short", "run-a", 0, end_timestamp="2026-01-01T00:00:01Z")
    _execution(db_path, "nr-mid", "run-a", 10, end_timestamp="2026-01-01T00:00:15Z")
    _execution(db_path, "nr-long", "run-a", 20, end_timestamp="2026-01-01T00:00:50Z")

    def ids(**filters):
        result = store.list_node_history(project, IDENTITY, filters)["executions"]
        return {e["node_run_id"] for e in result}

    assert ids(max_duration_seconds=10) == {"nr-short", "nr-mid"}
    assert ids(max_duration_seconds=2) == {"nr-short"}
    assert ids(min_duration_seconds=10) == {"nr-long"}
    assert ids(min_duration_seconds=3, max_duration_seconds=10) == {"nr-mid"}


def test_started_time_range_bounds_apply_independently_and_combined(store, db_path, project):
    _execution(db_path, "nr-1", "run-a", 0)
    _execution(db_path, "nr-2", "run-a", 10)
    _execution(db_path, "nr-3", "run-a", 20)

    def ids(**filters):
        result = store.list_node_history(project, IDENTITY, filters)["executions"]
        return {e["node_run_id"] for e in result}

    assert ids(started_before="2026-01-01T00:00:10Z") == {"nr-1", "nr-2"}
    assert ids(started_before="2026-01-01T00:00:09Z") == {"nr-1"}
    assert ids(started_after="2026-01-01T00:00:05Z", started_before="2026-01-01T00:00:15Z") == {
        "nr-2"
    }
    assert ids(started_after="2026-01-01T00:00:15Z", started_before="2026-01-01T00:00:05Z") == set()


def test_detail_resolves_inputs_redacts_secrets_and_reports_turns_and_recoveries(
    store, db_path, project
):
    blob_ref = store_if_large(db_path.parent / "blobs", "L" * 300, 100)
    _execution(
        db_path,
        "nr-1",
        "run-a",
        0,
        attempt=3,
        failure_reason="boom",
        failure_diagnostic="diag",
        output="out",
    )
    conn = sqlite3.connect(db_path)
    conn.executescript(
        "CREATE TABLE IF NOT EXISTS run_variables (run_id TEXT NOT NULL, scope TEXT NOT NULL, "
        "key TEXT NOT NULL, value TEXT NOT NULL, type TEXT NOT NULL, written_at TEXT NOT NULL, "
        "PRIMARY KEY (run_id, scope, key))"
    )
    conn.executemany(
        "INSERT INTO run_variables (run_id, scope, key, value, type, written_at) "
        "VALUES ('run-a', 'nodes.node.input', ?, ?, 'string', 'z')",
        [("goal", "ship it"), ("big", blob_ref), ("api_token", "s3cret")],
    )
    conn.execute(
        "INSERT INTO engine_incidents (run_id, pipeline_id, node_id, failure_signature, "
        "failure_reason, attempts, created_at, last_occurred_at) "
        "VALUES ('run-a', 'p', 'node', 'sig', 'boom', 2, 'z', 'z')"
    )
    conn.execute(
        "INSERT INTO node_run_turns (id, run_id, node_run_id, node_id, attempt_number, "
        "turn_index, turn_kind, input_tokens, output_tokens, created_at) "
        "VALUES ('t0', 'run-a', 'nr-1', 'node', 3, 0, 'human_prompt', 7, 9, 'z')"
    )
    conn.commit()
    conn.close()

    detail = store.get_node_history_execution(project, "nr-1")

    assert detail["inputs"] == {"goal": "ship it", "big": "L" * 300, "api_token": "***"}
    assert detail["output"] == "out"
    assert detail["retries"] == 2
    assert detail["watchdog_recoveries"] == 2
    assert detail["failure_diagnostic"] == "diag"
    assert detail["duration_seconds"] == 2.0
    assert [t["input_tokens"] for t in detail["turns"]] == [7]
    assert [t["sub_agent"] for t in detail["turns"]] == [None]
    assert store.get_node_history_execution(str(uuid.uuid4()), "nr-1") is None
    assert store.get_node_history_execution(project, "missing") is None


def test_detail_names_why_an_enabled_watchdog_did_not_attempt_recovery(store, db_path, project):
    """REQ-UI-115 AC-005: the execution detail carries the not-attempted reason."""
    _execution(db_path, "nr-1", "run-a", 0)
    _execution(db_path, "nr-2", "run-b", 0)
    note = (
        "configuration finding: failure class git_remote_unavailable: the remote refused "
        "the push; not attempted by Agent Watchdog recovery"
    )
    conn = sqlite3.connect(db_path)
    conn.executemany(
        "INSERT INTO engine_incidents (run_id, pipeline_id, node_id, failure_signature, "
        "failure_reason, suggested_fix, attempts, created_at, last_occurred_at) "
        "VALUES (?, 'p', 'node', 'sig', 'boom', ?, ?, 'z', 'z')",
        [("run-a", note, 0), ("run-b", note, None)],
    )
    conn.commit()
    conn.close()

    watched = store.get_node_history_execution(project, "nr-1")
    unwatched = store.get_node_history_execution(project, "nr-2")

    assert watched["watchdog_not_attempted"]["reason"] == "environmental_class"
    assert "git_remote_unavailable" in watched["watchdog_not_attempted"]["summary"]
    assert unwatched["watchdog_not_attempted"] is None


def test_detail_after_pruning_keeps_aggregates_and_marks_inputs_gone(store, db_path, project):
    _execution(db_path, "nr-1", "run-a", 0, detail_pruned=1)
    detail = store.get_node_history_execution(project, "nr-1")
    assert detail["inputs"] is None
    assert detail["detail_pruned"] is True
    assert detail["definition_hash"] == "h1"


def test_detail_shows_when_the_engine_ended_a_stalled_agent_process(store, db_path, project):
    """REQ-PIPELINE-121 AC-006: the execution record carries the stall-termination time."""
    _execution(db_path, "nr-stalled", "run-a", 0, stall_terminated_at="2026-01-01T00:00:09Z")
    _execution(db_path, "nr-clean", "run-a", 3)

    stalled = store.get_node_history_execution(project, "nr-stalled")
    clean = store.get_node_history_execution(project, "nr-clean")

    assert stalled["stall_terminated_at"] == "2026-01-01T00:00:09Z"
    assert clean["stall_terminated_at"] is None


def test_detail_of_a_pre_rename_logic_node_names_agent_router(store, db_path, project):
    """REQ-PIPELINE-132 AC-004: the stored JSON is read with the current node type name."""
    _execution(
        db_path,
        "route",
        "run-a",
        1,
        output_detail='{"kind": "logic", "selected_channel": "approve"}',
        failure_diagnostic='{"node_id": "node", "node_type": "logic"}',
    )
    detail = store.get_node_history_execution(project, "route")
    assert json.loads(detail["output_detail"]) == {
        "kind": "agent_router",
        "selected_channel": "approve",
    }
    assert json.loads(detail["failure_diagnostic"])["node_type"] == "agent_router"


def test_watchdog_recoveries_default_to_zero_without_incidents(store, db_path, project):
    _execution(db_path, "nr-1", "run-a", 0)
    assert store.get_node_history_execution(project, "nr-1")["watchdog_recoveries"] == 0


def test_node_run_payload_carries_the_identity_history_is_queried_by(db_path, store, project):
    from artalized_server.run_monitor import _node_run_row_to_dict

    _execution(db_path, "nr-identity", "run-a", 1)
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    row = conn.execute("SELECT * FROM node_runs WHERE id = 'nr-identity'").fetchone()
    conn.close()

    assert _node_run_row_to_dict(row)["node_identity"] == IDENTITY


def test_binding_profile_filter_matches_the_stamped_profile_of_a_declared_run(
    store, db_path, project
):
    """A run on its declared profile has `runs.binding_profile` NULL.

    The per-node stamp is what the filter and the payload must use; the run's
    override column is only the fallback for rows predating the stamp.
    """
    conn = sqlite3.connect(db_path)
    conn.execute("UPDATE runs SET binding_profile = NULL WHERE id = 'run-b'")
    conn.commit()
    conn.close()
    _execution(db_path, "nr-declared", "run-b", 0, binding_profile="mock")
    _execution(db_path, "nr-legacy", "run-a", 5)

    listing = store.list_node_history(project, IDENTITY, filters={"binding_profile": "mock"})
    profiles = {e["node_run_id"]: e["binding_profile"] for e in listing["executions"]}
    assert profiles == {"nr-declared": "mock", "nr-legacy": "mock"}
    detail = store.get_node_history_execution(project, "nr-declared")
    assert detail["binding_profile"] == "mock"


def test_definition_hash_filter_matches_a_short_prefix(store, db_path, project):
    """The short hash shown on a history row filters like the full hash."""
    full = "abcdef123456" + "0" * 52
    _execution(db_path, "nr-a", "run-a", 0, definition_hash=full)
    _execution(db_path, "nr-b", "run-a", 5, definition_hash="ffff" + "0" * 60)

    def ids(value):
        listing = store.list_node_history(project, IDENTITY, filters={"definition_hash": value})
        return {e["node_run_id"] for e in listing["executions"]}

    assert ids("abcdef123456") == {"nr-a"}
    assert ids(full) == {"nr-a"}
    assert ids("bcdef") == set()


def _offered_context(db_path, node_run_id, attempt, derivation, **columns):
    values = {
        "id": f"oc-{node_run_id}-{attempt}",
        "run_id": "run-a",
        "node_run_id": node_run_id,
        "node_id": "node",
        "attempt_number": attempt,
        "source": "claude_code.init",
        "created_at": f"2026-01-01T00:00:0{attempt}Z",
        "prefix_derivation": derivation,
        **columns,
    }
    conn = sqlite3.connect(db_path)
    conn.execute(
        f"INSERT INTO node_run_offered_context ({', '.join(values)}) "
        f"VALUES ({', '.join('?' for _ in values)})",
        tuple(values.values()),
    )
    conn.commit()
    conn.close()


def test_detail_carries_latest_prefix_composition_with_null_for_unknown(store, db_path, project):
    import json

    _execution(db_path, "nr-1", "run-a", 0)
    _offered_context(db_path, "nr-1", 1, None, prefix_tokens=1)
    _offered_context(
        db_path,
        "nr-1",
        2,
        json.dumps({"total": "measured:turn0", "mcp_tool_schemas": "unknown:x"}),
        prefix_tokens=41234,
        prefix_instruction_file_tokens=3120,
        prefix_listing_tokens=410,
        prefix_node_prompt_tokens=655,
        prefix_unattributed_tokens=37049,
    )

    composition = store.get_node_history_execution(project, "nr-1")["prefix_composition"]

    assert composition == {
        "attempt_number": 2,
        "source": "claude_code.init",
        "total_tokens": 41234,
        "assistant_base_tokens": None,
        "mcp_tool_schema_tokens": None,
        "instruction_file_tokens": 3120,
        "listing_tokens": 410,
        "node_prompt_tokens": 655,
        "unattributed_tokens": 37049,
        "derivation": {"total": "measured:turn0", "mcp_tool_schemas": "unknown:x"},
        "instruction_sources": None,
    }


def test_prefix_composition_exposes_decoded_instruction_sources(store, db_path, project):
    import json

    sources = [
        {
            "source": "preset:project_memory",
            "level": "workspace",
            "tokens": 12,
            "files": [{"path": "CLAUDE.md", "tokens": 12, "note": None, "attributed_to": None}],
            "skipped": [
                {"path": ".claude/rules/escape.md", "reason": "resolves_outside_workspace"}
            ],
        }
    ]
    _execution(db_path, "nr-1", "run-a", 0)
    _offered_context(
        db_path,
        "nr-1",
        1,
        None,
        prefix_instruction_file_tokens=12,
        prefix_instruction_sources=json.dumps(sources),
    )

    composition = store.get_node_history_execution(project, "nr-1")["prefix_composition"]

    assert composition["instruction_sources"] == sources
    assert composition["instruction_file_tokens"] == sum(entry["tokens"] for entry in sources)


def test_legacy_string_derivation_decodes_to_a_total_label(store, db_path, project):
    _execution(db_path, "nr-1", "run-a", 0)
    _offered_context(db_path, "nr-1", 1, "measured:turn0", prefix_tokens=5)

    composition = store.get_node_history_execution(project, "nr-1")["prefix_composition"]

    assert composition["derivation"] == {"total": "measured:turn0"}
    assert composition["total_tokens"] == 5


def test_prefix_composition_is_null_without_a_recorded_row(store, db_path, project):
    _execution(db_path, "nr-1", "run-a", 0, detail_pruned=1)
    assert store.get_node_history_execution(project, "nr-1")["prefix_composition"] is None


def test_invocation_summary_reports_session_cumulative_scope_and_session_usage():
    from artalized_server.run_monitor import invocation_summary

    row = {
        "attempt_number": 1,
        "usage_reported": 1,
        "usage_input_tokens": 10,
        "reported_cost": 0.5,
        "reported_cost_scope": "session_cumulative",
        "session_input_tokens": 100,
        "session_cost": 0.5,
    }
    summary = invocation_summary(row)
    legacy = invocation_summary({"attempt_number": 1})

    assert summary["reported_cost_scope"] == "session_cumulative"
    assert summary["session_usage"]["input_tokens"] == 100
    assert summary["session_usage"]["reported_cost"] == 0.5
    assert summary["session_usage"]["output_tokens"] is None
    assert legacy["reported_cost_scope"] is None
    assert legacy["session_usage"] is None


def test_detail_marks_sub_agent_turns_and_lists_them_after_the_main_turns(store, db_path, project):
    _execution(db_path, "nr-1", "run-a", 0, attempt=1)
    conn = sqlite3.connect(db_path)
    conn.executemany(
        "INSERT INTO node_run_turns (id, run_id, node_run_id, node_id, attempt_number, turn_index, "
        "turn_kind, output_tokens, sub_agent_tool_use_id, sub_agent_type, "
        "sub_agent_parent_turn_index, created_at) "
        "VALUES (?, 'run-a', 'nr-1', 'node', 1, ?, 'tool_round_trip', ?, ?, ?, ?, 'z')",
        [
            ("sub-0", 0, 5, "toolu_9", "general-purpose", 0),
            ("main-0", 0, 7, None, None, None),
            ("main-1", 1, 9, None, None, None),
        ],
    )
    conn.commit()
    conn.close()

    turns = store.get_node_history_execution(project, "nr-1")["turns"]

    assert [t["output_tokens"] for t in turns] == [7, 9, 5]
    assert [t["sub_agent"] for t in turns] == [
        None,
        None,
        {"tool_use_id": "toolu_9", "type": "general-purpose", "parent_turn_index": 0},
    ]


def test_replay_run_is_absent_from_default_listing_and_present_when_included(
    store, db_path, project
):
    conn = sqlite3.connect(db_path)
    conn.execute("UPDATE runs SET replay_of_node_run_id = 'nr-source' WHERE id = 'run-b'")
    conn.commit()
    conn.close()
    _execution(db_path, "nr-real", "run-a", 0)
    _execution(db_path, "nr-replayed", "run-b", 10)

    default_ids = {
        e["node_run_id"] for e in store.list_node_history(project, IDENTITY)["executions"]
    }
    included = store.list_node_history(project, IDENTITY, {"include_replays": True})["executions"]

    assert default_ids == {"nr-real"}
    assert {e["node_run_id"] for e in included} == {"nr-real", "nr-replayed"}
