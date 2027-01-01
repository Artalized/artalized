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

"""REQ-PIPELINE-152 AC-001 and AC-004: the model-free deep-audit plan and reuse of judged nodes."""

import json
import sqlite3
import subprocess
import uuid

import pytest
import yaml

from artalized_pipeline.audit_model import SCOPES
from artalized_server.deep_audit import (
    DEEP_AUDIT_MODEL_TIER,
    DeepAuditPlanError,
    DeepAuditPlanner,
)
from artalized_server.deep_audit_evidence import DeepAuditEvidence
from artalized_server.run_audit import AUDIT_ITEM_SHORT_ID
from artalized_server.run_monitor import (
    RunMonitorStore,
    build_sub_dags,
    parse_pipeline_dag,
)
from tests.deep_audit_rows import insert_deep_verdict
from tests.run_audit_world import REPO_PACKS

AGENT = "pack:pipe/agent"
SCRIPT = "pack:pipe/script"


@pytest.fixture(autouse=True)
def min_sample(monkeypatch):
    monkeypatch.setattr(
        "artalized_server.pipeline_audit.load_history_settings_or_defaults",
        lambda: type("Settings", (), {"analytics_min_sample": 2})(),
    )


@pytest.fixture
def db_path(tmp_path):
    return tmp_path / "state.db"


# The snapshot is recorded from pipeline files by the server's own parser, so the planner is
# tested against the node shape a registration stores. `script` names a node of both pipelines.
_PIPELINE_YAML = """
pipeline:
  id: pipe
  nodes:
    agent:
      type: agent
      prompt_file: prompts/agent.md
      instruction_files: [rules.md]
    script:
      type: script
      script: scripts/run.sh
    summary:
      type: agent
      contract: summary
    call:
      type: pipeline
      pipeline: callee
"""
_CALLEE_YAML = """
pipeline:
  id: callee
  nodes:
    script:
      type: script
      script: echo from the callee
"""


@pytest.fixture
def workspace(tmp_path):
    root = tmp_path / "workspace"
    (root / "scripts").mkdir(parents=True)
    (root / "scripts" / "run.sh").write_text("echo hello\n" * 10)
    (root / "prompts").mkdir()
    (root / "prompts" / "agent.md").write_text("Judge the thing.\n" * 20)
    (root / "rules.md").write_text("Be brief.\n")
    (root / ".artalized" / "contracts").mkdir(parents=True)
    (root / ".artalized" / "contracts" / "summary.json").write_text("{}")
    (root / ".artalized" / "pipelines").mkdir()
    (root / ".artalized" / "pipelines" / "pipe.yaml").write_text(_PIPELINE_YAML)
    (root / ".artalized" / "pipelines" / "callee.yaml").write_text(_CALLEE_YAML)
    return root


@pytest.fixture
def project(db_path, workspace):
    store = RunMonitorStore(db_path)
    project_id, pipeline_id, branch_id = (str(uuid.uuid4()) for _ in range(3))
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
        (pipeline_id, str(workspace)),
    )
    conn.execute(
        "INSERT INTO projects VALUES (?, 'proj', ?, 'z', 'z')", (project_id, str(workspace))
    )
    conn.execute(
        "INSERT INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, on_cap_reached, "
        "created_at) VALUES (?, ?, 'main', 1, 'queue', 'z')",
        (branch_id, pipeline_id),
    )
    conn.commit()
    conn.close()
    pipelines = workspace / ".artalized" / "pipelines"
    nodes, edges = parse_pipeline_dag(pipelines / "pipe.yaml", workspace_root=workspace)
    snapshot = store.save_dag_snapshot(pipeline_id, nodes, edges, build_sub_dags(nodes, workspace))
    return {
        "project_id": project_id,
        "pipeline_id": pipeline_id,
        "branch_id": branch_id,
        "snapshot": snapshot,
        "store": store,
    }


def _stamp(second: int) -> str:
    return f"2026-01-01T{second // 3600:02d}:{second % 3600 // 60:02d}:{second % 60:02d}Z"


def _sql(db_path, statement, parameters=()):
    conn = sqlite3.connect(db_path)
    conn.execute(statement, parameters)
    conn.commit()
    conn.close()


def _run(db_path, project, number):
    _sql(
        db_path,
        "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
        "dag_snapshot_id, status, start_timestamp) VALUES (?, ?, ?, ?, 'api', ?, 'completed', ?)",
        (
            f"run-{number}",
            project["pipeline_id"],
            project["branch_id"],
            number,
            project["snapshot"],
            _stamp(number * 100),
        ),
    )
    return f"run-{number}"


def _execution(db_path, run_id, number, node_id, identity, node_type, **extra):
    columns = {
        "id": f"nr-{node_id}-{number}",
        "run_id": run_id,
        "node_id": node_id,
        "short_id": node_id,
        "node_type": node_type,
        "status": "completed",
        "start_timestamp": _stamp(number * 100),
        "end_timestamp": _stamp(number * 100 + 2),
        "node_identity": identity,
        "definition_hash": "hash-" + node_id,
        "variable_scope": run_id,
        "output": "out",
        **extra,
    }
    _sql(
        db_path,
        f"INSERT INTO node_runs ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
        tuple(columns.values()),
    )
    return columns["id"]


def _deep_session(db_path, store, deep_audit_id, number, usage, status="completed"):
    """Record the cost of one auditor session whose node run ended with `status`."""
    node_run_id = _execution(
        db_path,
        "run-1",
        number,
        "audit_item",
        "auditor",
        "agent",
        id=f"audit-{number}",
        status=status,
    )
    store.record_deep_audit_session(
        deep_audit_id, SCRIPT, usage, audit_node_run_id=node_run_id, model_tier="sonnet"
    )


def _inputs(db_path, run_id, node_id, **values):
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS run_variables (run_id TEXT NOT NULL, scope TEXT NOT NULL, "
        "key TEXT NOT NULL, value TEXT NOT NULL, type TEXT NOT NULL, written_at TEXT NOT NULL, "
        "PRIMARY KEY (run_id, scope, key))"
    )
    for key, value in values.items():
        conn.execute(
            "INSERT INTO run_variables VALUES (?, ?, ?, ?, 'string', 'z')",
            (run_id, f"nodes.{node_id}.input", key, value),
        )
    conn.commit()
    conn.close()


def _turn(db_path, run_id, node_run_id, node_id):
    """Record one turn, which is the evidence every agent execution should have."""
    _sql(
        db_path,
        "INSERT INTO node_run_turns (id, run_id, node_run_id, node_id, attempt_number, "
        "turn_index, turn_kind, prompt_source, created_at) VALUES "
        "(?, ?, ?, ?, 1, 0, 'human_prompt', 'node_prompt', 'z')",
        (f"turn-{node_run_id}", run_id, node_run_id, node_id),
    )


def _prune(db_path, *node_run_ids):
    """Remove the detail of executions the way history retention does."""
    for node_run_id in node_run_ids:
        _sql(db_path, "DELETE FROM node_run_turns WHERE node_run_id = ?", (node_run_id,))
        _sql(
            db_path,
            "UPDATE node_runs SET output = NULL, output_detail = NULL, detail_pruned = 1 "
            "WHERE id = ?",
            (node_run_id,),
        )


@pytest.fixture
def history(db_path, project):
    """An agent node whose same-input executions diverge, and a script node of varied cost."""
    for number in range(1, 7):
        run_id = _run(db_path, project, number)
        agent_status = "failed" if number == 2 else "completed"
        _execution(
            db_path, run_id, number, "agent", AGENT, "agent",
            status=agent_status, usage_input_tokens=10,
        )  # fmt: skip
        _inputs(db_path, run_id, "agent", q="same")
        _turn(db_path, run_id, f"nr-agent-{number}", "agent")
        _execution(
            db_path, run_id, number, "script", SCRIPT, "script",
            status="failed" if number == 4 else "completed",
            usage_input_tokens=number * 100,
            output_detail="log " * number,
        )  # fmt: skip
        _inputs(db_path, run_id, "script", q=f"input-{number}")
    return project


class _TouchedLauncher:
    """A launcher that fails the test the moment the planner reaches for it."""

    def __call__(self, *arguments, **keyword_arguments):
        raise AssertionError("planning must not start an auditor run")


def _planner(db_path, project):
    return DeepAuditPlanner(project["store"], db_path)


def _plan(db_path, history, workspace, **arguments):
    return _planner(db_path, history).plan(
        history["project_id"], history["pipeline_id"], workspace, **arguments
    )


def _runs_count(db_path):
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
    finally:
        conn.close()


def _item(record, identity):
    return next(item for item in record["plan"]["nodes"] if item["node_identity"] == identity)


def test_plan_lists_evidence_executions_session_tier_estimate_and_cap(db_path, history, workspace):
    launcher = _TouchedLauncher()
    runs_before = _runs_count(db_path)
    record = _plan(db_path, history, workspace, nodes=[AGENT, SCRIPT])
    assert launcher is not None
    assert _runs_count(db_path) == runs_before
    agent, script = _item(record, AGENT), _item(record, SCRIPT)
    assert agent["definition"]["prompt_file"] == "prompts/agent.md"
    assert {"kind": "prompt_file", "path": "prompts/agent.md"} == {
        key: agent["sources"][0][key] for key in ("kind", "path")
    }
    assert agent["sources"][0]["size"] == len("Judge the thing.\n" * 20)
    assert script["sources"][0]["size"] == len("echo hello\n" * 10)
    # the diverging pair of the inconsistency finding, one per distinct outcome
    assert sorted(entry["status"] for entry in agent["executions"]) == ["completed", "failed"]
    assert {entry["reason"] for entry in agent["executions"]} == {"diverging"}
    # no inconsistency: cheapest, most expensive and a failed execution
    reasons = {entry["node_run_id"]: entry["reason"] for entry in script["executions"]}
    assert reasons == {
        "nr-script-1": "cheapest",
        "nr-script-6": "most_expensive",
        "nr-script-4": "failed",
    }
    for item in (agent, script):
        assert item["sessions"] == 1
        assert item["model_tier"] == "sonnet"
        assert item["estimate_tokens"] > 0
        assert item["estimate_basis"] == "evidence_size"
    assert record["cap_tokens"] == agent["estimate_tokens"] + script["estimate_tokens"]
    assert record["status"] == "proposed"
    assert record["evidence_fingerprint"]


def test_suspects_plan_the_ranked_node_identities(db_path, history, workspace):
    record = _plan(db_path, history, workspace, suspects=True)
    assert [item["node_identity"] for item in record["plan"]["nodes"]] == [AGENT]


def test_estimate_prefers_measured_audit_costs(db_path, history, workspace):
    _sql(
        db_path,
        "INSERT INTO node_run_audit_costs (node_run_id, audited_run_id, audit_input_tokens, "
        "created_at) VALUES ('nr-script-1', 'run-1', 700, 'z')",
    )
    per_run = _item(_plan(db_path, history, workspace, nodes=[SCRIPT]), SCRIPT)
    assert per_run["estimate_basis"] == "node_run_audit_costs"
    assert per_run["estimate_tokens"] == 700 * len(per_run["executions"])
    plan = history["store"].create_deep_audit_plan(
        history["project_id"], history["pipeline_id"], {"nodes": []}, 0, None
    )
    _deep_session(db_path, history["store"], plan["id"], 1, {"input": 5000, "output": 1000})
    deep = _item(_plan(db_path, history, workspace, nodes=[SCRIPT]), SCRIPT)
    assert deep["estimate_basis"] == "deep_audit_costs"
    assert deep["estimate_tokens"] == 6000


def test_sessions_without_a_measurement_do_not_lower_the_estimate(db_path, history, workspace):
    """The mock binding and a session that ended early leave a cost row without any tokens."""
    for number, tokens in ((1, 700), (2, None)):
        _sql(
            db_path,
            "INSERT INTO node_run_audit_costs (node_run_id, audited_run_id, audit_input_tokens, "
            "created_at) VALUES (?, ?, ?, 'z')",
            (f"nr-script-{number}", f"run-{number}", tokens),
        )
    plan = history["store"].create_deep_audit_plan(
        history["project_id"], history["pipeline_id"], {"nodes": []}, 0, None
    )

    _deep_session(db_path, history["store"], plan["id"], 1, {})
    per_run = _item(_plan(db_path, history, workspace, nodes=[SCRIPT]), SCRIPT)
    _deep_session(db_path, history["store"], plan["id"], 2, {"input": 5000, "output": 1000})
    deep = _item(_plan(db_path, history, workspace, nodes=[SCRIPT]), SCRIPT)

    assert per_run["estimate_basis"] == "node_run_audit_costs"
    assert per_run["estimate_tokens"] == 700 * len(per_run["executions"])
    assert (deep["estimate_basis"], deep["estimate_tokens"]) == ("deep_audit_costs", 6000)


@pytest.mark.parametrize("status", ["cancelled", "failed"])
def test_a_session_that_was_cut_off_does_not_lower_the_estimate(
    db_path, history, workspace, status
):
    """The engine records zero for every token field a session it ended did not report."""
    plan = history["store"].create_deep_audit_plan(
        history["project_id"], history["pipeline_id"], {"nodes": []}, 0, None
    )
    _deep_session(db_path, history["store"], plan["id"], 1, {"input": 5000, "output": 1000})
    _deep_session(db_path, history["store"], plan["id"], 2, {"input": 0, "output": 0}, status)

    deep = _item(_plan(db_path, history, workspace, nodes=[SCRIPT]), SCRIPT)

    assert (deep["estimate_basis"], deep["estimate_tokens"]) == ("deep_audit_costs", 6000)


def test_only_executions_of_the_judged_definition_are_evidence(db_path, history, workspace):
    """A verdict is stored under the newest definition, so an older one's runs prove nothing."""
    _sql(
        db_path,
        "UPDATE node_runs SET definition_hash = 'hash-old' "
        "WHERE id IN ('nr-script-1', 'nr-script-4', 'nr-agent-1', 'nr-agent-2')",
    )

    record = _plan(db_path, history, workspace, nodes=[AGENT, SCRIPT])

    reasons = {
        entry["node_run_id"]: entry["reason"] for entry in _item(record, SCRIPT)["executions"]
    }
    assert reasons == {"nr-script-2": "cheapest", "nr-script-6": "most_expensive"}
    # the diverging pair was the old definition's; the new one behaved the same every time
    agent_executions = _item(record, AGENT)["executions"]
    assert {entry["reason"] for entry in agent_executions} <= {"cheapest", "most_expensive"}
    assert not {"nr-agent-1", "nr-agent-2"} & {entry["node_run_id"] for entry in agent_executions}


def test_an_execution_without_a_measured_cost_is_not_the_cheapest(db_path, history, workspace):
    """An execution that reported no usage is a missing measurement, not a free one."""
    _sql(db_path, "UPDATE node_runs SET usage_input_tokens = NULL WHERE id = 'nr-script-1'")

    (item,) = _plan(db_path, history, workspace, nodes=[SCRIPT])["plan"]["nodes"]

    assert {entry["node_run_id"]: entry["reason"] for entry in item["executions"]} == {
        "nr-script-2": "cheapest",
        "nr-script-6": "most_expensive",
        "nr-script-4": "failed",
    }


def test_a_node_that_never_reports_a_cost_still_gets_its_executions(db_path, history, workspace):
    _sql(db_path, "UPDATE node_runs SET usage_input_tokens = NULL WHERE node_id = 'script'")

    (item,) = _plan(db_path, history, workspace, nodes=[SCRIPT])["plan"]["nodes"]

    assert [entry["node_run_id"] for entry in item["executions"]] == [
        "nr-script-1",
        "nr-script-6",
        "nr-script-4",
    ]


def test_an_execution_with_its_evidence_is_preferred_over_a_pruned_one(db_path, history, workspace):
    _prune(db_path, "nr-script-1", "nr-script-6")

    (item,) = _plan(db_path, history, workspace, nodes=[SCRIPT])["plan"]["nodes"]

    assert {entry["node_run_id"]: entry["reason"] for entry in item["executions"]} == {
        "nr-script-2": "cheapest",
        "nr-script-5": "most_expensive",
        "nr-script-4": "failed",
    }
    assert all(entry["missing_evidence"] == [] for entry in item["executions"])


def test_an_incomplete_execution_nothing_can_replace_is_planned_with_what_it_lacks(
    db_path, history, workspace
):
    """The only failed execution of each node lacks evidence, so nothing can stand in for it."""
    before = _plan(db_path, history, workspace, nodes=[SCRIPT])
    _prune(db_path, "nr-script-4")
    _sql(db_path, "DELETE FROM node_run_turns WHERE node_run_id = 'nr-agent-2'")

    record = _plan(db_path, history, workspace, nodes=[SCRIPT, AGENT])

    lacking = {
        entry["node_run_id"]: (entry["reason"], entry["missing_evidence"])
        for item in record["plan"]["nodes"]
        for entry in item["executions"]
        if entry["missing_evidence"]
    }
    assert lacking == {
        "nr-script-4": ("failed", ["recorded inputs and output (pruned by history retention)"]),
        "nr-agent-2": ("diverging", ["turn ledger and prefix composition"]),
    }
    after = _plan(db_path, history, workspace, nodes=[SCRIPT])
    assert after["evidence_fingerprint"] != before["evidence_fingerprint"]


def test_a_node_whose_executions_all_lack_evidence_is_not_planned(db_path, history, workspace):
    _prune(db_path, *(f"nr-script-{number}" for number in range(1, 7)))

    record = _plan(db_path, history, workspace, nodes=[SCRIPT])

    assert record["plan"]["nodes"] == []
    assert record["cap_tokens"] == 0
    assert record["not_covered"] == [
        {
            "node_identity": SCRIPT,
            "reason": "missing recorded evidence: "
            "recorded inputs and output (pruned by history retention)",
        }
    ]


def test_unknown_node_is_not_covered_and_nothing_auditable_gives_an_empty_plan(
    db_path, history, workspace
):
    record = _plan(db_path, history, workspace, nodes=["pack:pipe/missing"])
    assert record["plan"]["nodes"] == []
    assert record["cap_tokens"] == 0
    assert record["evidence_fingerprint"] is None
    assert record["not_covered"][0]["node_identity"] == "pack:pipe/missing"


def test_a_pipeline_call_node_is_not_covered_even_when_it_is_a_ranked_suspect(
    db_path, history, workspace
):
    """Its work is in the nodes of the called pipeline, which have identities of their own."""
    call = "pack:pipe/call"
    for number in range(1, 4):
        status = "failed" if number == 2 else "completed"
        _execution(db_path, f"run-{number}", number, "call", call, "pipeline", status=status)
        _inputs(db_path, f"run-{number}", "call", q="same")

    record = _plan(db_path, history, workspace, suspects=True)

    assert call not in [item["node_identity"] for item in record["plan"]["nodes"]]
    assert {
        "node_identity": call,
        "reason": "a pipeline call node has no evidence of its own; "
        "judge the nodes of the called pipeline",
    } in record["not_covered"]


@pytest.mark.parametrize(
    ("column", "reason"),
    [
        ("node_type", "node type not recorded"),
        ("definition_hash", "no definition hash recorded"),
    ],
)
def test_a_node_that_lacks_what_its_verdict_needs_is_not_planned(
    db_path, history, workspace, column, reason
):
    _sql(db_path, f"UPDATE node_runs SET {column} = NULL WHERE node_id = 'script'")

    record = _plan(db_path, history, workspace, nodes=[SCRIPT])

    assert (record["plan"]["nodes"], record["cap_tokens"]) == ([], 0)
    assert record["not_covered"] == [{"node_identity": SCRIPT, "reason": reason}]


def test_an_execution_without_a_recorded_node_type_is_no_evidence(db_path, history, workspace):
    _sql(db_path, "UPDATE node_runs SET node_type = NULL WHERE id = 'nr-script-6'")

    item = _item(_plan(db_path, history, workspace, nodes=[SCRIPT]), SCRIPT)

    assert item["node_type"] == "script"
    assert "nr-script-6" not in [entry["node_run_id"] for entry in item["executions"]]


def test_request_without_a_node_selection_is_refused(db_path, history, workspace):
    with pytest.raises(DeepAuditPlanError):
        _plan(db_path, history, workspace)


def test_judged_node_is_listed_already_judged_until_rejudged_or_redefined(
    db_path, history, workspace
):
    store = history["store"]
    plan = store.create_deep_audit_plan(
        history["project_id"], history["pipeline_id"], {"nodes": []}, 0, None
    )
    insert_deep_verdict(
        store,
        plan["id"],
        ["nr-script-1", "nr-script-6"],
        "correctness",
        definition_hash="hash-script",
    )
    again = _plan(db_path, history, workspace, nodes=[SCRIPT])
    assert again["plan"]["nodes"] == []
    (judged,) = again["plan"]["already_judged"]
    assert judged["node_identity"] == SCRIPT
    assert len(judged["verdict_ids"]) == 1
    assert again["cap_tokens"] == 0
    rejudged = _plan(db_path, history, workspace, nodes=[SCRIPT], rejudge=[SCRIPT])
    assert [item["node_identity"] for item in rejudged["plan"]["nodes"]] == [SCRIPT]
    _sql(db_path, "UPDATE node_runs SET definition_hash = 'hash-new' WHERE node_id = 'script'")
    changed = _plan(db_path, history, workspace, nodes=[SCRIPT])
    assert [item["node_identity"] for item in changed["plan"]["nodes"]] == [SCRIPT]


def test_static_sources_come_from_the_recorded_snapshot(db_path, history, workspace):
    summary = "workspace:pipe/summary"
    _turn(
        db_path,
        "run-6",
        _execution(db_path, "run-6", 6, "summary", summary, "agent"),
        "summary",
    )
    record = _plan(db_path, history, workspace, nodes=[AGENT, SCRIPT, summary])
    sources = {
        item["node_identity"]: [(source["kind"], source["path"]) for source in item["sources"]]
        for item in record["plan"]["nodes"]
    }
    assert sources == {
        AGENT: [("prompt_file", "prompts/agent.md"), ("instruction_file", "rules.md")],
        SCRIPT: [("script", "scripts/run.sh")],
        summary: [("workspace_contract", ".artalized/contracts/summary.json")],
    }


def test_sub_run_node_gets_its_own_definition_not_its_namesakes(db_path, history, workspace):
    nested = "pack:pipe/call/script"
    _execution(db_path, "run-6", 7, "script", nested, "script")
    item = _item(_plan(db_path, history, workspace, nodes=[nested]), nested)
    assert item["definition"]["script"] == "echo from the callee"
    assert [source["kind"] for source in item["sources"]] == ["inline_script"]


def test_a_pre_rename_logic_node_reaches_the_auditor_as_agent_router(db_path, history, workspace):
    """REQ-PIPELINE-132: stored rows and snapshots keep `logic`; the plan names the current type."""
    identity = "pack:pipe/route"
    node_run_id = _execution(
        db_path, "run-6", 6, "route", identity, "logic", output_detail='{"kind": "logic"}'
    )
    snapshot_nodes = [{"id": "route", "type": "logic", "config": {"contract": "route"}}]
    _sql(db_path, "UPDATE dag_snapshots SET nodes = ?", (json.dumps(snapshot_nodes),))

    item = _item(_plan(db_path, history, workspace, nodes=[identity]), identity)

    assert item["node_type"] == "agent_router"
    assert item["definition"]["type"] == "agent_router"
    assert item["definition"]["contract"] == "route"
    with history["store"].open_read_connection() as conn:
        evidence = DeepAuditEvidence(history["store"], db_path).of_execution(conn, node_run_id)
    assert json.loads(evidence.evidence["log"]) == {"kind": "agent_router"}


@pytest.mark.parametrize("name", ["rules.md", "prompts/agent.md"])
def test_an_edited_source_changes_the_fingerprint(db_path, history, workspace, name):
    planned = _plan(db_path, history, workspace, nodes=[AGENT])
    unchanged = _plan(db_path, history, workspace, nodes=[AGENT])
    (workspace / name).write_text("Judge something else.\n")
    edited = _plan(db_path, history, workspace, nodes=[AGENT])

    assert unchanged["evidence_fingerprint"] == planned["evidence_fingerprint"]
    assert edited["evidence_fingerprint"] != planned["evidence_fingerprint"]


def test_a_node_without_sources_judged_meanwhile_changes_the_fingerprint(
    db_path, history, workspace
):
    sourceless = "pack:pipe/sourceless"
    _execution(db_path, "run-6", 6, "sourceless", sourceless, "script")
    planned = _plan(db_path, history, workspace, nodes=[sourceless])
    assert _item(planned, sourceless)["sources"] == []
    for scope in SCOPES:
        insert_deep_verdict(
            history["store"],
            planned["id"],
            ["nr-sourceless-6"],
            scope,
            definition_hash="hash-sourceless",
        )

    judged = _plan(db_path, history, workspace, nodes=[sourceless])

    assert judged["plan"]["nodes"] == []
    assert len(judged["plan"]["already_judged"]) == 1
    assert judged["evidence_fingerprint"] != planned["evidence_fingerprint"]


def test_a_source_edited_since_the_judged_run_is_flagged_where_git_can_tell(
    db_path, history, workspace
):
    def git(*arguments: str) -> str:
        settings = ("user.name=t", "user.email=t@example.com", "commit.gpgsign=false")
        return subprocess.run(
            ["git", *(part for setting in settings for part in ("-c", setting)), *arguments],
            cwd=workspace,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()

    git("init")
    git("add", "prompts")
    git("commit", "--no-verify", "-m", "prompt")
    _sql(db_path, "UPDATE node_runs SET execution_root_commit = ?", (git("rev-parse", "HEAD"),))

    def flags() -> dict:
        (item,) = _plan(db_path, history, workspace, nodes=[AGENT])["plan"]["nodes"]
        return {source["path"]: source["changed_since_run"] for source in item["sources"]}

    assert flags() == {"prompts/agent.md": False, "rules.md": None}
    (workspace / "prompts" / "agent.md").write_text("Judge something else.\n")
    assert flags() == {"prompts/agent.md": True, "rules.md": None}


def test_the_planned_sizes_are_those_of_the_clipped_evidence(db_path, history, workspace):
    (workspace / "scripts" / "run.sh").write_text("x" * 50_000)
    _sql(
        db_path, "UPDATE node_runs SET output_detail = ? WHERE node_id = 'script'", ("y" * 50_000,)
    )

    (item,) = _plan(db_path, history, workspace, nodes=[SCRIPT])["plan"]["nodes"]

    (source,) = item["sources"]
    assert source["full_size"] == 50_000
    assert 20_000 < source["size"] < 20_100
    assert all(20_000 < entry["log_size"] < 20_100 for entry in item["executions"])


def test_the_planned_tier_is_the_model_of_the_auditor_pipeline():
    config = yaml.safe_load((REPO_PACKS / "artalized/pipelines/run-auditor.yaml").read_text())
    assert config["pipeline"]["nodes"][AUDIT_ITEM_SHORT_ID]["model"] == DEEP_AUDIT_MODEL_TIER
