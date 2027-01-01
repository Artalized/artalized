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

"""REQ-PIPELINE-151 AC-002 to AC-007: pipeline audit selection, trend, findings and suspects."""

import sqlite3
import uuid

import pytest

from artalized_server import pipeline_audit
from artalized_server.node_analytics import NodeAnalyticsQueryError
from artalized_server.pipeline_audit import build_pipeline_audit
from artalized_server.run_monitor import RunMonitorStore

IDENTITY = "pack:pipe/node"


@pytest.fixture
def db_path(tmp_path):
    return tmp_path / "state.db"


@pytest.fixture
def project(db_path):
    RunMonitorStore(db_path)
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


def _stamp(second: int) -> str:
    return f"2026-01-01T{second // 3600:02d}:{second % 3600 // 60:02d}:{second % 60:02d}Z"


def _add_run(db_path, project, number, snapshot="snap", status="completed", **overrides):
    columns = {
        "id": f"run-{number}",
        "pipeline_id": project["pipeline_id"],
        "branch_id": project["branch_id"],
        "run_number": number,
        "trigger_source": "api",
        "dag_snapshot_id": snapshot,
        "status": status,
        "start_timestamp": _stamp(number * 100),
        **overrides,
    }
    conn = sqlite3.connect(db_path)
    conn.execute(
        f"INSERT INTO runs ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
        tuple(columns.values()),
    )
    conn.commit()
    conn.close()
    return columns["id"]


def _execution(db_path, node_run_id, run_id, second, identity=IDENTITY, duration=2, **extra):
    columns = {
        "id": node_run_id,
        "run_id": run_id,
        "node_id": "node",
        "status": "completed",
        "start_timestamp": _stamp(second),
        "end_timestamp": _stamp(second + duration),
        "node_identity": identity,
        "definition_hash": "h1",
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


def _audit(db_path, project, **arguments):
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        return build_pipeline_audit(
            conn, project["project_id"], project["pipeline_id"], **arguments
        )
    finally:
        conn.close()


def _node(audit, identity=IDENTITY):
    return next(node for node in audit["nodes"] if node["node_identity"] == identity)


def test_default_selects_newest_twenty_terminal_runs(db_path, project):
    for number in range(1, 26):
        _add_run(db_path, project, number)
    _add_run(db_path, project, 26, status="running")
    audit = _audit(db_path, project)
    assert audit["type"] == "pipeline_audit"
    assert [run["run_number"] for run in audit["runs"]] == list(range(25, 5, -1))


def test_last_runs_caps_and_rejects_non_positive(db_path, project):
    for number in range(1, 6):
        _add_run(db_path, project, number)
    assert [run["run_number"] for run in _audit(db_path, project, last_runs=2)["runs"]] == [5, 4]
    with pytest.raises(NodeAnalyticsQueryError):
        _audit(db_path, project, last_runs=0)


def test_window_selects_runs_and_optional_cap_applies(db_path, project):
    for number in range(1, 31):
        _add_run(db_path, project, number)
    window = {"started_after": _stamp(500), "started_before": _stamp(2500)}
    numbers = [run["run_number"] for run in _audit(db_path, project, **window)["runs"]]
    assert numbers == list(range(25, 4, -1))
    capped = [run["run_number"] for run in _audit(db_path, project, last_runs=3, **window)["runs"]]
    assert capped == [25, 24, 23]


def test_replays_and_other_pipelines_are_excluded(db_path, project):
    _add_run(db_path, project, 1)
    _execution(db_path, "seed", "run-1", 100)
    _add_run(db_path, project, 2, replay_of_node_run_id="seed")
    _add_run(db_path, project, 3, pipeline_id="other-pipeline")
    assert [run["run_number"] for run in _audit(db_path, project)["runs"]] == [1]


def test_sub_run_nodes_are_listed_with_their_depth(db_path, project):
    run_id = _add_run(db_path, project, 1)
    _execution(db_path, "top", run_id, 100)
    _execution(db_path, "inner", run_id, 110, identity="pack:callee/inner", sub_run_depth=1)
    audit = _audit(db_path, project)
    assert _node(audit)["sub_run_depth"] == 0
    assert _node(audit, "pack:callee/inner")["sub_run_depth"] == 1


def test_attempt_suffix_is_stripped_and_every_execution_listed(db_path, project):
    run_id = _add_run(db_path, project, 1)
    _execution(db_path, "first", run_id, 100, attempt=1, workspace_files_changed=3)
    _execution(
        db_path,
        "second",
        run_id,
        120,
        identity=f"{IDENTITY}#attempt2",
        attempt=2,
        variable_scope=f"{run_id}/inv#attempt2",
        workspace_change_attribution="node",
        workspace_commits_made=1,
    )
    audit = _audit(db_path, project)
    assert [node["node_identity"] for node in audit["nodes"]] == [IDENTITY]
    first, second = _node(audit)["attempts"]
    assert (first["scope_attempt"], second["scope_attempt"]) == (None, 2)
    assert second["attempt"] == 2
    assert first["workspace_change"] == {
        "files_changed": 3,
        "commits_made": None,
        "attribution": "unknown",
    }
    assert second["workspace_change"]["attribution"] == "node"
    assert first["definition_hash"] == "h1"


def test_handoff_runs_linked_only_by_parent_run_id_are_not_included(db_path, project):
    run_id = _add_run(db_path, project, 1)
    _execution(db_path, "own", run_id, 100)
    handoff = _add_run(db_path, project, 2, pipeline_id="handoff-pipeline", parent_run_id=run_id)
    _execution(db_path, "handoff", handoff, 200, identity="pack:handoff/node")
    audit = _audit(db_path, project)
    assert [node["node_identity"] for node in audit["nodes"]] == [IDENTITY]
    assert [run["run_id"] for run in audit["runs"]] == [run_id]


def test_aggregates_are_the_node_analytics_block(db_path, project):
    run_id = _add_run(db_path, project, 1)
    _execution(db_path, "a", run_id, 100, usage_input_tokens=40, reported_cost=0.5)
    _execution(db_path, "b", run_id, 200, usage_input_tokens=60, reported_cost=0.25)
    node = _node(_audit(db_path, project))
    assert node["aggregates"]["tokens"]["total"]["total"] == 100
    assert node["total_cost"] == 0.75
    assert [point["tokens"] for point in node["trend"]["by_time"]] == [40, 60]


def _seed_revisions(db_path, project, revisions):
    """One run per (pack_revision, cost) pair, executions in the given order."""
    for number, (revision, cost) in enumerate(revisions, start=1):
        run_id = _add_run(db_path, project, number)
        _execution(
            db_path,
            f"nr-{number}",
            run_id,
            number * 100,
            pack_revision=revision,
            reported_cost=cost,
        )


def test_trend_orders_revisions_by_first_start_and_marks_shift(db_path, project, monkeypatch):
    monkeypatch.setattr(
        "artalized_server.pipeline_audit.load_history_settings_or_defaults",
        lambda: type("Settings", (), {"analytics_min_sample": 2})(),
    )
    _seed_revisions(
        db_path,
        project,
        [("rev-a", 1.0), ("rev-a", 1.0), ("rev-b", 3.0), ("rev-b", 3.0), ("rev-a", 1.0)],
    )
    trend = _node(_audit(db_path, project))["trend"]
    assert [block["pack_revision"] for block in trend["by_pack_revision"]] == ["rev-a", "rev-b"]
    assert trend["by_pack_revision"][0]["execution_count"] == 3
    cost_shift = next(shift for shift in trend["shifts"] if shift["metric"] == "cost")
    assert (cost_shift["before"], cost_shift["after"], cost_shift["relative_change"]) == (
        1.0,
        3.0,
        2.0,
    )
    assert (cost_shift["from_pack_revision"], cost_shift["to_pack_revision"]) == ("rev-a", "rev-b")
    assert cost_shift["after_node_run_ids"] == ["nr-3", "nr-4"]
    assert [point["node_run_id"] for point in trend["by_time"]] == [f"nr-{n}" for n in range(1, 6)]


def test_change_below_threshold_is_not_a_shift(db_path, project, monkeypatch):
    monkeypatch.setattr(
        "artalized_server.pipeline_audit.load_history_settings_or_defaults",
        lambda: type("Settings", (), {"analytics_min_sample": 1})(),
    )
    assert pipeline_audit.SHIFT_RELATIVE_THRESHOLD == 0.5
    _seed_revisions(db_path, project, [("rev-a", 1.0), ("rev-b", 1.4)])
    assert _node(_audit(db_path, project))["trend"]["shifts"] == []


def test_too_few_runs_node_carries_no_shifts(db_path, project):
    _seed_revisions(db_path, project, [("rev-a", 1.0), ("rev-b", 9.0)])
    node = _node(_audit(db_path, project))
    assert node["too_few_runs"] is True
    assert node["trend"]["shifts"] == []
    assert len(node["trend"]["by_pack_revision"]) == 2


def test_declared_nodes_without_executions_are_listed(db_path, project):
    store = RunMonitorStore(db_path)
    snapshot = store.save_dag_snapshot(
        project["pipeline_id"],
        [
            {"id": "node", "type": "agent"},
            {"id": "idle", "type": "script"},
            {"id": "call", "type": "pipeline"},
        ],
        [],
        sub_dags={
            "call": {"nodes": [{"id": "inner-idle", "type": "script"}], "edges": [], "sub_dags": {}}
        },
    )
    run_id = _add_run(db_path, project, 1, snapshot=snapshot)
    _execution(db_path, "only", run_id, 100)
    audit = _audit(db_path, project)
    idle = _node(audit, "pack:pipe/idle")
    assert (idle["execution_count"], idle["too_few_runs"], idle["attempts"]) == (0, True, [])
    assert idle["node_type"] == "script"
    assert _node(audit, "pack:pipe/call/inner-idle")["sub_run_depth"] == 1
    assert _node(audit)["execution_count"] == 1


def test_pre_rename_logic_nodes_are_reported_as_agent_router(db_path, project):
    snapshot = RunMonitorStore(db_path).save_dag_snapshot(
        project["pipeline_id"],
        [{"id": "node", "type": "logic"}, {"id": "idle", "type": "logic"}],
        [],
    )
    run_id = _add_run(db_path, project, 1, snapshot=snapshot)
    _execution(db_path, "only", run_id, 100, node_type="logic")

    audit = _audit(db_path, project)

    assert _node(audit)["node_type"] == "agent_router"
    assert _node(audit, "pack:pipe/idle")["node_type"] == "agent_router"


# --- findings, sample gate and suspect ranking (AC-004 to AC-007) -------------------------------


@pytest.fixture
def min_sample(monkeypatch):
    monkeypatch.setattr(
        "artalized_server.pipeline_audit.load_history_settings_or_defaults",
        lambda: type("Settings", (), {"analytics_min_sample": 2})(),
    )


def _record_inputs(db_path, scope, node_id, **values):
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS run_variables (run_id TEXT NOT NULL, scope TEXT NOT NULL, "
        "key TEXT NOT NULL, value TEXT NOT NULL, type TEXT NOT NULL, written_at TEXT NOT NULL, "
        "PRIMARY KEY (run_id, scope, key))"
    )
    for key, value in values.items():
        conn.execute(
            "INSERT INTO run_variables VALUES (?, ?, ?, ?, 'string', 'z')",
            (scope, f"nodes.{node_id}.input", key, value),
        )
    conn.commit()
    conn.close()


def _run_with(db_path, project, number, node_id="node", inputs=None, snapshot="snap", **fields):
    """One run holding one execution of `node_id`, with its recorded inputs."""
    run_id = _add_run(db_path, project, number, snapshot=snapshot)
    identity = fields.pop("identity", f"pack:pipe/{node_id}")
    _execution(
        db_path,
        f"nr-{node_id}-{number}",
        run_id,
        number * 100,
        identity=identity,
        node_id=node_id,
        **fields,
    )
    if inputs is not None:
        _record_inputs(db_path, run_id, node_id, **inputs)
    return run_id


def _findings(audit, kind=None, identity=None):
    return [
        finding
        for finding in audit["findings"]
        if (kind is None or finding["kind"] == kind)
        and (identity is None or finding["node_identity"] == identity)
    ]


def _snapshot(project, db_path, nodes, edges=()):
    return RunMonitorStore(db_path).save_dag_snapshot(project["pipeline_id"], nodes, list(edges))


def test_same_inputs_different_status_is_an_inconsistency_finding(db_path, project, min_sample):
    _run_with(db_path, project, 1, inputs={"q": "same"}, node_type="script")
    _run_with(db_path, project, 2, inputs={"q": "same"}, node_type="script", status="failed")
    _run_with(db_path, project, 3, node_id="calm", inputs={"q": "a"}, node_type="script")
    _run_with(db_path, project, 4, node_id="calm", inputs={"q": "b"}, node_type="script")
    audit = _audit(db_path, project)
    (finding,) = _findings(audit, "same_inputs_different_result")
    assert finding["category"] == "inconsistency"
    assert finding["node_identity"] == IDENTITY
    assert sorted(finding["node_run_ids"]) == ["nr-node-1", "nr-node-2"]
    assert sorted(finding["run_ids"]) == ["run-1", "run-2"]
    assert finding["figures"]["differs_in"] == "status"
    assert _findings(audit, identity="pack:pipe/calm") == []


def test_same_inputs_different_output_flags_deterministic_but_not_agent(
    db_path, project, min_sample
):
    for number, output in ((1, "x"), (2, "y")):
        _run_with(db_path, project, number, inputs={"q": "s"}, node_type="script", output=output)
        _run_with(
            db_path,
            project,
            number + 2,
            node_id="writer",
            inputs={"q": "s"},
            node_type="agent",
            output=output,
        )
    audit = _audit(db_path, project)
    (finding,) = _findings(audit, "same_inputs_different_result")
    assert finding["figures"]["differs_in"] == "output"
    assert finding["node_identity"] == IDENTITY


def test_failure_that_passed_on_retry_names_both_attempts(db_path, project, min_sample):
    run_id = _add_run(db_path, project, 1)
    _execution(db_path, "first", run_id, 100, status="failed", attempt=1, node_type="script")
    _execution(db_path, "second", run_id, 120, attempt=2, node_type="script")
    _record_inputs(db_path, run_id, "node", q="same")
    other = _add_run(db_path, project, 2)
    _execution(db_path, "third", other, 200, status="failed", attempt=1, definition_hash="h1")
    _execution(db_path, "fourth", other, 220, attempt=2, definition_hash="h2")
    _record_inputs(db_path, other, "node", q="same")
    audit = _audit(db_path, project)
    (finding,) = _findings(audit, "failure_passed_on_retry")
    assert finding["node_run_ids"] == ["first", "second"]
    assert finding["figures"]["failed_node_run_id"] == "first"
    assert finding["run_ids"] == [run_id]


def _overlap_runs(db_path, project, overlapped_failures, workspace=None):
    for number in range(1, 5):
        run_id = _add_run(db_path, project, number)
        failed = "failed" if number <= overlapped_failures else "completed"
        _execution(
            db_path,
            f"racer-{number}",
            run_id,
            number * 100,
            identity="pack:pipe/racer",
            node_id="racer",
            node_type="script",
            status=failed,
            workspace_root=workspace,
        )
        _execution(
            db_path,
            f"sibling-{number}",
            run_id,
            number * 100,
            identity="pack:pipe/sibling",
            node_id="sibling",
            node_type="script",
            workspace_root=workspace,
        )
    for number in range(5, 9):
        run_id = _add_run(db_path, project, number)
        _execution(
            db_path,
            f"racer-{number}",
            run_id,
            number * 100,
            identity="pack:pipe/racer",
            node_id="racer",
            node_type="script",
        )


def test_overlap_failure_rate_is_flagged_with_both_rates(db_path, project, min_sample):
    _overlap_runs(db_path, project, overlapped_failures=3)
    audit = _audit(db_path, project)
    (finding,) = _findings(audit, "overlap_failure_rate")
    assert finding["node_identity"] == "pack:pipe/racer"
    figures = finding["figures"]
    assert (figures["overlapped_failure_rate"], figures["solo_failure_rate"]) == (0.75, 0.0)
    assert (figures["overlapped_sample"], figures["solo_sample"]) == (4, 4)
    assert finding["node_run_ids"] == ["racer-1", "racer-2", "racer-3"]
    assert _findings(audit, "overlap_failure_rate", "pack:pipe/sibling") == []


def test_overlap_across_runs_needs_a_shared_workspace_root(db_path, project, min_sample):
    for number in range(1, 5):
        run_id = _add_run(db_path, project, number)
        _execution(
            db_path,
            f"a-{number}",
            run_id,
            100,
            identity="pack:pipe/a",
            node_id="a",
            node_type="script",
            status="failed",
            workspace_root="/ws",
        )
    for number in range(5, 9):
        run_id = _add_run(db_path, project, number)
        _execution(
            db_path,
            f"a-{number}",
            run_id,
            100,
            identity="pack:pipe/a",
            node_id="a",
            node_type="script",
            workspace_root="/other",
        )
    assert _findings(_audit(db_path, project), "overlap_failure_rate") == []
    conn = sqlite3.connect(db_path)
    conn.execute("UPDATE node_runs SET workspace_root = '/ws' WHERE workspace_root = '/other'")
    conn.commit()
    conn.close()
    audit = _audit(db_path, project)
    assert (
        _findings(audit, "overlap_failure_rate") == []
    )  # every execution overlapped: no solo side


def test_overlap_below_sample_or_margin_is_not_flagged(db_path, project, min_sample):
    _overlap_runs(db_path, project, overlapped_failures=1)
    assert _findings(_audit(db_path, project), "overlap_failure_rate") == []


def test_never_executed_node_is_flagged_even_below_the_sample_floor(db_path, project, min_sample):
    snapshot = _snapshot(
        project,
        db_path,
        [{"id": "node", "type": "script"}, {"id": "idle", "type": "script"}],
    )
    _run_with(db_path, project, 1, snapshot=snapshot)
    _run_with(db_path, project, 2, snapshot=snapshot)
    audit = _audit(db_path, project)
    (finding,) = _findings(audit, "never_executed")
    assert finding["node_identity"] == "pack:pipe/idle"
    assert finding["category"] == "no_earn_place"
    assert finding["node_run_ids"] == []
    assert finding["run_ids"] == ["run-2", "run-1"]


def _no_op_runs(db_path, project, snapshot, attributions, node_id="node", count=None):
    for number, attribution in enumerate(attributions, start=1):
        extra = {}
        if attribution == "attributed":
            extra = {"workspace_files_changed": 0, "workspace_commits_made": 0}
        elif attribution != "unknown":
            extra = {"workspace_change_attribution": attribution}
        if attribution == "attributed":
            extra["workspace_change_attribution"] = "attributed"
        _run_with(
            db_path,
            project,
            number,
            node_id=node_id,
            snapshot=snapshot,
            node_type="script",
            **extra,
        )


def test_completed_no_change_unread_output_is_a_no_op_finding(db_path, project, min_sample):
    snapshot = _snapshot(project, db_path, [{"id": "node", "type": "script"}])
    _no_op_runs(db_path, project, snapshot, ["attributed", "attributed"])
    audit = _audit(db_path, project)
    (finding,) = _findings(audit, "no_op_unread_output")
    assert sorted(finding["run_ids"]) == ["run-1", "run-2"]
    assert _node(audit)["checks"]["no_op"] == "applicable"


def test_a_retry_back_edge_does_not_count_as_reading_the_output(db_path, project, min_sample):
    snapshot = _snapshot(
        project,
        db_path,
        [{"id": "head", "type": "script"}, {"id": "node", "type": "script"}],
        [
            {"source": "head", "target": "node", "kind": "data"},
            {"source": "node", "target": "head", "kind": "retry", "max_attempts": 2},
        ],
    )
    _no_op_runs(db_path, project, snapshot, ["attributed", "attributed"])
    findings = _findings(_audit(db_path, project), "no_op_unread_output")
    assert [sorted(finding["run_ids"]) for finding in findings] == [["run-1", "run-2"]]


def test_no_op_controls_are_not_flagged(db_path, project, min_sample):
    snapshot = _snapshot(
        project,
        db_path,
        [{"id": "node", "type": "script"}, {"id": "reader", "type": "script"}],
        [{"source": "node", "target": "reader"}],
    )
    _no_op_runs(db_path, project, snapshot, ["attributed", "attributed"])
    assert _findings(_audit(db_path, project), "no_op_unread_output", IDENTITY) == []
    changed = _snapshot(project, db_path, [{"id": "other", "type": "script"}])
    for number in (3, 4):
        _run_with(
            db_path,
            project,
            number,
            node_id="other",
            snapshot=changed,
            node_type="script",
            workspace_change_attribution="attributed",
            workspace_files_changed=2,
            workspace_commits_made=0,
        )
    assert _findings(_audit(db_path, project, last_runs=2), "no_op_unread_output") == []


def test_unknown_or_not_attributable_executions_make_no_op_not_applicable(
    db_path, project, min_sample
):
    snapshot = _snapshot(project, db_path, [{"id": "node", "type": "script"}])
    _no_op_runs(db_path, project, snapshot, ["unknown", "not_attributable", "unknown"])
    node = _node(_audit(db_path, project))
    assert _findings(_audit(db_path, project), "no_op_unread_output") == []
    assert node["checks"]["no_op"] == "not_applicable"
    assert sorted(node["checks"]["no_op_excluded_node_run_ids"]) == [
        "nr-node-1",
        "nr-node-2",
        "nr-node-3",
    ]


def test_no_op_finding_in_a_mix_rests_only_on_attributed_executions(db_path, project, min_sample):
    snapshot = _snapshot(project, db_path, [{"id": "node", "type": "script"}])
    _no_op_runs(db_path, project, snapshot, ["attributed", "unknown", "attributed", "unknown"])
    (finding,) = _findings(_audit(db_path, project), "no_op_unread_output")
    assert sorted(finding["node_run_ids"]) == ["nr-node-1", "nr-node-3"]
    assert sorted(finding["run_ids"]) == ["run-1", "run-3"]


def test_agent_with_one_output_across_distinct_inputs_is_low_variation(
    db_path, project, min_sample
):
    for number in range(1, 5):
        _run_with(
            db_path,
            project,
            number,
            node_id="writer",
            node_type="agent",
            inputs={"q": f"in-{number}"},
            output="same",
        )
        _run_with(
            db_path,
            project,
            number + 4,
            node_id="varied",
            node_type="agent",
            inputs={"q": f"in-{number}"},
            output=f"out-{number}",
        )
    audit = _audit(db_path, project)
    (finding,) = _findings(audit, "low_output_variation")
    assert finding["node_identity"] == "pack:pipe/writer"
    assert finding["figures"] == {
        "distinct_outputs": 1,
        "distinct_inputs": 4,
        "share": 0.25,
        "threshold": 0.5,
    }
    assert len(finding["run_ids"]) == 4
    assert audit["thresholds"]["low_variation_share"] == 0.5


def test_below_min_sample_nothing_but_never_executed_is_judged(db_path, project, min_sample):
    snapshot = _snapshot(project, db_path, [{"id": "node", "type": "script"}])
    _run_with(
        db_path,
        project,
        1,
        snapshot=snapshot,
        node_type="script",
        status="failed",
        inputs={"q": "s"},
        workspace_change_attribution="attributed",
        workspace_files_changed=0,
        workspace_commits_made=0,
    )
    audit = _audit(db_path, project)
    node = _node(audit)
    assert node["too_few_runs"] is True
    assert node["trend"]["shifts"] == []
    assert node["checks"] == {
        "inconsistency": "too_few_runs",
        "no_op": "too_few_runs",
        "low_variation": "too_few_runs",
    }
    assert audit["findings"] == []


def test_suspects_rank_by_category_cited_executions_cost_then_identity(
    db_path, project, min_sample
):
    snapshot = _snapshot(project, db_path, [{"id": "idle", "type": "script"}])
    # inconsistency over 2 executions, cheap
    _run_with(
        db_path,
        project,
        1,
        node_id="zeta",
        inputs={"q": "s"},
        node_type="script",
        snapshot=snapshot,
        reported_cost=0.1,
    )
    _run_with(
        db_path,
        project,
        2,
        node_id="zeta",
        inputs={"q": "s"},
        node_type="script",
        snapshot=snapshot,
        status="failed",
        reported_cost=0.1,
    )
    # inconsistency over 2 executions, costly and alphabetically earlier -> wins the tie
    _run_with(
        db_path,
        project,
        3,
        node_id="alpha",
        inputs={"q": "s"},
        node_type="script",
        snapshot=snapshot,
        reported_cost=5.0,
    )
    _run_with(
        db_path,
        project,
        4,
        node_id="alpha",
        inputs={"q": "s"},
        node_type="script",
        snapshot=snapshot,
        status="failed",
        reported_cost=5.0,
    )
    # low variation over 4 executions: more executions but a later category
    for number in range(5, 9):
        _run_with(
            db_path,
            project,
            number,
            node_id="writer",
            node_type="agent",
            inputs={"q": f"in-{number}"},
            output="same",
            snapshot=snapshot,
        )
    audit = _audit(db_path, project)
    ranking = [(s["rank"], s["kind"], s["node_identity"]) for s in audit["suspects"]]
    assert ranking == [
        (1, "same_inputs_different_result", "pack:pipe/alpha"),
        (2, "same_inputs_different_result", "pack:pipe/zeta"),
        (3, "low_output_variation", "pack:pipe/writer"),
        (4, "never_executed", "pack:pipe/idle"),
    ]
    assert audit["suspects"][0]["total_cost"] == 10.0


def test_audit_stores_nothing_and_is_repeatable(db_path, project, min_sample):
    _run_with(db_path, project, 1, inputs={"q": "s"}, node_type="script")
    _run_with(db_path, project, 2, inputs={"q": "s"}, node_type="script", status="failed")

    def counts():
        conn = sqlite3.connect(db_path)
        tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")]
        result = {t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in tables}
        conn.close()
        return result

    before = counts()
    first, second = _audit(db_path, project), _audit(db_path, project)
    assert counts() == before
    assert first == second
    assert first["findings"]
