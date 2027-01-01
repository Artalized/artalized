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
# ruff: noqa: F811

"""REQ-BUG-021 AC-004: a fan-out run leaves a per-item record on every read surface.

The seam under test is engine -> identity store -> server: a fan-out pipeline runs
through the real engine into the same database the server reads, and the record is
read back through the server's own `runs.get`, `runs.dag` and `runs.usage` handlers.
Before the fix, an interior script node and a node its edge condition skipped left no
row, and a usage invocation carried no item key.
"""

import json
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.state import SQLiteStateStore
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

_PIPELINE_ID = "fan-records"
_ITEMS = ["a", "b", "c"]
_TOKENS_BY_ITEM = {"a": 11, "b": 22, "c": 33}

_PIPELINE = {
    "pipeline": {
        "id": _PIPELINE_ID,
        "nodes": {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": _ITEMS,
                "input": {"u": "${nodes.begin.output}"},
            },
            "write": {
                "type": "agent",
                "prompt": "write ${item.value}",
                "input": {"item": "${nodes.regions.output}"},
            },
            "check": {
                "type": "script",
                "script": "echo check",
                "input": {"item": "${nodes.regions.output}"},
                "outputs": {"value": {"type": "number"}},
            },
            "rewrite": {
                "type": "script",
                "script": "echo rewrite",
                "input": {
                    "from_check": {
                        "from": "${nodes.check.value}",
                        "when": "nodes.check.value > 0",
                    }
                },
            },
        },
    }
}


def _write_workspace(workspace: Path) -> Path:
    artalized = workspace / ".artalized"
    (artalized / "bindings").mkdir(parents=True)
    (artalized / "pipelines").mkdir()
    (artalized / "llm_model_mapping.json").write_text(
        json.dumps({"sonnet": "claude-sonnet-5-5", "haiku": "h", "opus": "o"})
    )
    (artalized / "bindings" / f"{_PIPELINE_ID}.default.binding.yaml").write_text(
        yaml.dump(
            {
                "binding": {
                    "pipeline": _PIPELINE_ID,
                    "profile": "default",
                    "ai_tool": "claude",
                    "resolve": {},
                }
            }
        )
    )
    pipeline_path = artalized / "pipelines" / "fan.yaml"
    pipeline_path.write_text(yaml.dump(_PIPELINE))
    return pipeline_path


def _run_the_fan_out(workspace: Path, pipeline_path: Path, pipeline_id: str, db_path: Path) -> str:
    """Run the pipeline through the engine into the server's own database."""
    identity_store = IdentityStore(db_path)
    snapshot = _latest_snapshot_id(db_path, pipeline_id)
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snapshot,
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    engine_state = SQLiteStateStore(workspace / "engine-state.db")
    engine_state.register_pipeline(pipeline_id, str(workspace))

    def fake_execute(node, *args, **kwargs):
        item = kwargs["upstream_input"]
        if node.id == "check":
            return json.dumps({"value": 1 if item == "b" else 0}), None
        if node.id == "write":
            identity_store.append_invocation_usage(
                run_id=run["id"],
                node_run_id=kwargs["node_run_id"],
                node_id=node.id,
                invocation_kind="agent_node",
                outcome_status="completed",
                usage_reported=True,
                usage_input_tokens=_TOKENS_BY_ITEM[item],
                usage_output_tokens=1,
                served_model="claude-sonnet-5-5",
            )
            return f"written-{item}", None
        return "rewritten", None

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("artalized_pipeline.engine.execute_node", fake_execute)
        run_pipeline(
            pipeline_id,
            pipeline_path,
            workspace,
            engine_state,
            run_id=run["id"],
            identity_store=identity_store,
        )
    return run["id"]


def _latest_snapshot_id(db_path: Path, pipeline_id: str) -> str:
    import sqlite3

    connection = sqlite3.connect(db_path)
    try:
        row = connection.execute(
            "SELECT id FROM dag_snapshots WHERE pipeline_id = ? ORDER BY created_at DESC LIMIT 1",
            (pipeline_id,),
        ).fetchone()
    finally:
        connection.close()
    return row[0]


async def _fan_out_run(api, store, project_registry, tmp_path):
    workspace = tmp_path / "ws-fan"
    workspace.mkdir()
    pipeline_path = _write_workspace(workspace)
    project = project_registry.register("fan-proj", str(workspace))
    async with await _connect(api) as ws:
        registered = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": ".artalized/pipelines/fan.yaml",
            },
        )
    assert registered["type"] == "pipeline_registered", registered
    pipeline_id = registered["pipeline_id"]
    run_id = _run_the_fan_out(workspace, pipeline_path, pipeline_id, store._db_path)
    return project, run_id


async def test_runs_get_lists_every_interior_execution_with_its_item_key(
    api, store, project_registry, tmp_path
):
    project, run_id = await _fan_out_run(api, store, project_registry, tmp_path)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws, {"type": "runs.get", "run_id": run_id, "project_id": project.id}
        )

    interior = {
        (row["short_id"], row["item_key"]): row["status"]
        for row in resp["run"]["node_runs"]
        if row["item_key"] is not None
    }
    expected = {}
    for index in range(3):
        expected[("write", f"regions/{index}")] = "completed"
        expected[("check", f"regions/{index}")] = "completed"
        expected[("rewrite", f"regions/{index}")] = "completed" if index == 1 else "skipped"
    assert interior == expected


async def test_runs_dag_shows_each_interior_node_with_its_real_status_across_items(
    api, store, project_registry, tmp_path
):
    project, run_id = await _fan_out_run(api, store, project_registry, tmp_path)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws, {"type": "runs.dag", "run_id": run_id, "project_id": project.id}
        )

    nodes = {node["id"]: node for node in resp["dag"]["nodes"]}
    assert nodes["write"]["run_state"] == "completed"
    assert nodes["check"]["run_state"] == "completed"
    assert nodes["rewrite"]["run_state"] == "completed"
    assert [item["item_key"] for item in nodes["check"]["item_runs"]] == [
        "regions/0",
        "regions/1",
        "regions/2",
    ]
    assert [item["status"] for item in nodes["rewrite"]["item_runs"]] == [
        "skipped",
        "completed",
        "skipped",
    ]


async def test_runs_usage_carries_the_item_key_of_each_invocation(
    api, store, project_registry, tmp_path
):
    project, run_id = await _fan_out_run(api, store, project_registry, tmp_path)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws, {"type": "runs.usage", "run_id": run_id, "project_id": project.id}
        )

    tokens_by_item = {
        invocation["item_key"]: invocation["input_tokens"] for invocation in resp["invocations"]
    }
    assert tokens_by_item == {
        "regions/0": 11,
        "regions/1": 22,
        "regions/2": 33,
    }
    assert {invocation["node_id"] for invocation in resp["invocations"]} == {"write"}


_FIXTURE_PATH = (
    Path(__file__).resolve().parents[2]
    / "server"
    / "artalized_server"
    / "wire_fixtures"
    / "run_fan_out_wire.json"
)


def _stabilise(captured: dict, replacements: dict[str, str]) -> dict:
    """Pin the random ids and wall-clock values of a capture to stable stand-ins.

    Registration and the engine mint random ids and stamp the current time, so
    the fixture keeps the replies' shape and values but pins every timestamp to
    one instant and zeroes the measured durations.
    """
    import re

    text = json.dumps(captured)
    for random_id, stable_id in replacements.items():
        text = text.replace(random_id, stable_id)
    text = re.sub(r"\d{4}-\d\d-\d\dT[\d:.]+(?:Z|\+00:00)", "2026-04-01T00:00:00Z", text)
    stable = json.loads(text)

    def _zero_durations(value):
        if isinstance(value, dict):
            return {
                key: 0.0 if key == "elapsed_seconds" and v is not None else _zero_durations(v)
                for key, v in value.items()
            }
        if isinstance(value, list):
            return [_zero_durations(v) for v in value]
        return value

    return _zero_durations(stable)


def _order_concurrent_rows(captured: dict) -> None:
    """Sort the rows of the branches that run concurrently into item order.

    The fan-out branches run at once, so the order in which their rows reach the replies is the
    order they happened to start in; the fixture pins the item order instead of that race.
    """
    captured["runs_get"]["run"]["node_runs"].sort(key=lambda row: row["node_id"])
    for node in captured["runs_dag"]["dag"]["nodes"]:
        node.get("item_runs", []).sort(key=lambda row: row["item_key"])
    captured["runs_usage"]["invocations"].sort(
        key=lambda row: (row["node_id"], row["item_key"] or "")
    )


async def test_ui_fan_out_fixture_matches_real_wire(api, store, project_registry, tmp_path):
    """The Flutter run view's fan-out replies are the server's own, never invented.

    Set REGENERATE_UI_FIXTURES=1 to rewrite the fixture from the live handlers; the
    default run fails when the checked-in fixture has drifted from the wire.
    """
    import os

    project, run_id = await _fan_out_run(api, store, project_registry, tmp_path)
    async with await _connect(api) as ws:
        runs_get = await _send_recv(
            ws, {"type": "runs.get", "run_id": run_id, "project_id": project.id}
        )
        runs_dag = await _send_recv(
            ws, {"type": "runs.dag", "run_id": run_id, "project_id": project.id}
        )
        runs_usage = await _send_recv(
            ws, {"type": "runs.usage", "run_id": run_id, "project_id": project.id}
        )

    pipeline_id = runs_get["run"]["pipeline_id"]
    snapshot_id = runs_get["run"]["dag_snapshot_id"]
    captured = {
        name: {key: value for key, value in reply.items() if key != "request_id"}
        for name, reply in (
            ("runs_get", runs_get),
            ("runs_dag", runs_dag),
            ("runs_usage", runs_usage),
        )
    }
    _order_concurrent_rows(captured)
    node_run_ids = {
        row["id"]: f"node-run-{index}"
        for index, row in enumerate(captured["runs_get"]["run"]["node_runs"])
    }
    captured = _stabilise(
        captured,
        {
            project.id: "project-fan-1",
            pipeline_id: "pipeline-fan-1",
            snapshot_id: "snapshot-fan-1",
            run_id: "run-fan-1",
            captured["runs_get"]["run"]["branch_id"]: "branch-fan-1",
            **node_run_ids,
        },
    )
    rendered = json.dumps(captured, indent=2, sort_keys=False) + "\n"
    if os.environ.get("REGENERATE_UI_FIXTURES"):
        _FIXTURE_PATH.write_text(rendered)
    assert json.loads(_FIXTURE_PATH.read_text()) == captured
