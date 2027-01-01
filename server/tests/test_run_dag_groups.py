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

"""REQ-UI-131: `runs.dag` serves each node's group and every group's parent."""

# ruff: noqa: F811

import json
import sqlite3
from pathlib import Path

import pytest

from artalized_pipeline.identity import IdentityStore
from artalized_server.run_monitor import RunMonitorStore, parse_pipeline_dag
from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    _connect,
    _send_recv,
    api,
    deployer,
    project_registry,
    registry,
    run_monitor,
    runner,
    session_store,
    store,
    verifier,
)
from tests.test_run_monitor import (
    _insert_branch,
    _insert_node_run,
    _insert_pipeline_and_project,
    _insert_run,
)

PARENT_PIPELINE = """
pipeline:
  id: parent
  groups:
    " Build ": {parent: " Delivery "}
    Unused: {}
  nodes:
    compile: {type: script, script: a.sh, group: " Build "}
    call: {type: pipeline, pipeline: callee, group: Review}
    loose: {type: script, script: a.sh}
    packaged: {prefab: extended/packaged}
"""

CALLEE_PIPELINE = """
pipeline:
  id: callee
  groups:
    Checks: {parent: Quality}
  nodes:
    lint: {type: script, script: a.sh, group: Checks}
    report: {type: script, script: a.sh}
"""

MALFORMED_PIPELINE = """
pipeline:
  id: malformed
  groups:
    " ": {parent: Lost}
    7: {parent: Lost}
    Text: Lost
    Number: {parent: 3}
    Blank: {parent: " "}
  nodes:
    number: {type: script, script: a.sh, group: 12}
    blank: {type: script, script: a.sh, group: "  "}
    listed: {type: script, script: a.sh, group: [Build]}
"""


def _write_workspace(workspace: Path, pipelines: dict[str, str]) -> None:
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True)
    for name, text in pipelines.items():
        (pipeline_dir / f"{name}.yaml").write_text(text)
    prefab_dir = workspace / ".artalized" / "extended" / "nodes" / "packaged"
    prefab_dir.mkdir(parents=True)
    (prefab_dir / "node.yaml").write_text("type: script\nscript: run.sh\ngroup: Packaging\n")


async def _register(websocket, workspace: Path, name: str) -> str:
    registered = await _send_recv(
        websocket,
        {
            "type": "register_pipeline",
            "workspace": str(workspace),
            "pipeline_config": f".artalized/pipelines/{name}.yaml",
        },
    )
    assert registered["type"] == "pipeline_registered", registered
    return registered["pipeline_id"]


def _create_run(database: Path, monitor: RunMonitorStore, pipeline_id: str) -> str:
    identity_store = IdentityStore(database)
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=monitor.latest_snapshot_for_pipeline(pipeline_id)["id"],
    )
    return run["id"]


async def _request_dag(websocket, run_id: str, project_id: str, scope: str | None = None) -> dict:
    request = {"type": "runs.dag", "run_id": run_id, "project_id": project_id}
    if scope is not None:
        request["variable_scope"] = scope
    return (await _send_recv(websocket, request))["dag"]


def _node_groups(dag: dict) -> dict[str, object]:
    """Each node's group; a node without the key reads as `absent`, which is not null."""
    return {node["id"]: node.get("group", "absent") for node in dag["nodes"]}


async def test_runs_dag_serves_the_groups_of_the_run_and_of_a_sub_run_scope(
    api, run_monitor, store, project_registry, tmp_path
):
    workspace = tmp_path / "ws-groups"
    _write_workspace(workspace, {"parent": PARENT_PIPELINE, "callee": CALLEE_PIPELINE})
    project = project_registry.register("groups", str(workspace))

    async with await _connect(api) as websocket:
        pipeline_id = await _register(websocket, workspace, "parent")
        run_id = _create_run(store._db_path, run_monitor, pipeline_id)
        scope = f"{run_id}/call"
        _insert_node_run(store._db_path, "nr-call", run_id, "call", variable_scope=run_id)
        _insert_node_run(store._db_path, "nr-lint", run_id, "lint", variable_scope=scope)
        run_dag = await _request_dag(websocket, run_id, project.id)
        callee_dag = await _request_dag(websocket, run_id, project.id, scope)

    assert _node_groups(run_dag) == {
        "compile": "Build",
        "call": "Review",
        "loose": None,
        "packaged": "Packaging",
    }
    assert run_dag.get("groups") == {
        "Build": {"parent": "Delivery"},
        "Delivery": {"parent": None},
        "Unused": {"parent": None},
        "Review": {"parent": None},
        "Packaging": {"parent": None},
    }
    assert _node_groups(callee_dag) == {"lint": "Checks", "report": None}
    assert callee_dag.get("groups") == {
        "Checks": {"parent": "Quality"},
        "Quality": {"parent": None},
    }


async def test_registration_ignores_malformed_groups(
    api, run_monitor, store, project_registry, tmp_path
):
    workspace = tmp_path / "ws-malformed"
    _write_workspace(workspace, {"malformed": MALFORMED_PIPELINE})
    project = project_registry.register("malformed", str(workspace))

    async with await _connect(api) as websocket:
        pipeline_id = await _register(websocket, workspace, "malformed")
        run_id = _create_run(store._db_path, run_monitor, pipeline_id)
        dag = await _request_dag(websocket, run_id, project.id)

    assert _node_groups(dag) == {"number": None, "blank": None, "listed": None}
    assert dag.get("groups") == {
        "Text": {"parent": None},
        "Number": {"parent": None},
        "Blank": {"parent": None},
    }


@pytest.mark.parametrize("groups_block", ["groups: [Build]", "groups: Build", "groups:"])
async def test_registration_ignores_a_groups_block_that_is_not_a_mapping(
    api, run_monitor, groups_block, tmp_path
):
    workspace = tmp_path / "ws-block"
    text = (
        f"pipeline:\n  id: block\n  {groups_block}\n"
        "  nodes:\n    only: {type: script, script: a.sh, group: Build}\n"
    )
    _write_workspace(workspace, {"block": text})

    async with await _connect(api) as websocket:
        pipeline_id = await _register(websocket, workspace, "block")

    snapshot = run_monitor.latest_snapshot_for_pipeline(pipeline_id)
    assert snapshot.get("groups") == {"Build": {"parent": None}}


async def test_registration_stores_a_parent_cycle_as_written(api, run_monitor, tmp_path):
    workspace = tmp_path / "ws-cycle"
    text = (
        "pipeline:\n  id: cycle\n  groups:\n    A: {parent: B}\n    B: {parent: A}\n"
        "  nodes:\n    only: {type: script, script: a.sh, group: A}\n"
    )
    _write_workspace(workspace, {"cycle": text})

    async with await _connect(api) as websocket:
        pipeline_id = await _register(websocket, workspace, "cycle")

    snapshot = run_monitor.latest_snapshot_for_pipeline(pipeline_id)
    assert snapshot.get("groups") == {"A": {"parent": "B"}, "B": {"parent": "A"}}


def test_legacy_snapshot_is_served_without_groups_for_the_run_and_the_callee(tmp_path):
    database = tmp_path / "state.db"
    callee = {
        "nodes": [{"id": "inner", "type": "script", "config": {}}],
        "edges": [],
        "sub_dags": {},
    }
    connection = sqlite3.connect(database)
    connection.execute(
        "CREATE TABLE dag_snapshots (id TEXT PRIMARY KEY, pipeline_id TEXT NOT NULL, "
        "nodes TEXT NOT NULL, edges TEXT NOT NULL, created_at TEXT NOT NULL, "
        "sub_dags TEXT NOT NULL DEFAULT '{}')"
    )
    connection.execute(
        "INSERT INTO dag_snapshots VALUES ('legacy', 'p', ?, '[]', '2026-01-01Z', ?)",
        (
            json.dumps([{"id": "call", "type": "pipeline", "config": {"pipeline": "callee"}}]),
            json.dumps({"call": callee}),
        ),
    )
    connection.commit()
    connection.close()

    RunMonitorStore(database)
    monitor = RunMonitorStore(database)
    _insert_pipeline_and_project(database, "p", "project")
    _insert_branch(database, "b", "p")
    _insert_run(database, "run", "p", "b", dag_snapshot_id="legacy")
    _insert_node_run(database, "nr-call", "run", "call", variable_scope="run")
    _insert_node_run(database, "nr-inner", "run", "inner", variable_scope="run/call")

    run_dag = monitor.get_dag_with_states("run", "project")
    callee_dag = monitor.get_dag_with_states("run", "project", "run/call")

    assert _node_groups(run_dag) == {"call": None}
    assert run_dag.get("groups") == {}
    assert _node_groups(callee_dag) == {"inner": None}
    assert callee_dag.get("groups") == {}


def test_a_conditional_input_draws_one_edge_from_its_source_only(tmp_path):
    pipeline_file = tmp_path / "conditional.yaml"
    pipeline_file.write_text(
        """
pipeline:
  id: conditional
  nodes:
    draft: {type: script, script: a.sh}
    verdict: {type: script, script: a.sh}
    publish:
      type: script
      script: a.sh
      input:
        text: {from: "${nodes.draft.output}", when: "nodes.verdict.result == 'yes'"}
        title: {from: "${nodes.draft.title}", when: "nodes.verdict.result == 'yes'"}
    archive:
      type: script
      script: a.sh
      input:
        summary: "${nodes.draft.summary}"
        text: {from: "${nodes.draft.output}", when: "nodes.verdict.result == 'yes'"}
"""
    )

    _, edges = parse_pipeline_dag(pipeline_file)

    assert [(edge["source"], edge["target"]) for edge in edges] == [
        ("draft", "publish"),
        ("draft", "archive"),
    ]


@pytest.mark.parametrize("source", ["{when: always}", "{from: 3}", "{from: [draft]}", "[draft]"])
def test_a_malformed_conditional_input_draws_no_edge_and_keeps_the_others(source, tmp_path):
    pipeline_file = tmp_path / "malformed.yaml"
    pipeline_file.write_text(
        "pipeline:\n  id: malformed\n  nodes:\n"
        "    draft: {type: script, script: a.sh}\n"
        "    review: {type: script, script: a.sh}\n"
        "    publish:\n      type: script\n      script: a.sh\n      input:\n"
        f"        broken: {source}\n"
        '        text: {from: "${nodes.review.output}", when: "nodes.draft.ok == true"}\n'
    )

    _, edges = parse_pipeline_dag(pipeline_file)

    assert [(edge["source"], edge["target"]) for edge in edges] == [("review", "publish")]
