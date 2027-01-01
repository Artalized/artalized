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

"""REQ-UI-116: the Agent Watchdog's repair run is reachable from the failed node.

The seam under test is engine -> identity store -> server: a pipeline whose watchdog binds a
repair pipeline (and one whose watchdog binds a skill) runs through the real engine into the same
database the server reads, and the record is read back through the server's own `runs.get` and
`runs.dag` handlers. The pipeline is registered through the `register_pipeline` verb, so the DAG
snapshot the run reads carries the repair pipeline's DAG exactly as a real registration writes it.

The same capture feeds the Flutter drill-down fixture (`run_repair_wire.json`), so the client's
mock server replays the server's own replies. Set REGENERATE_UI_FIXTURES=1 to rewrite it from the
live handlers; the default run fails when the checked-in fixture has drifted from the wire.
"""

import asyncio
import json
import os
import re
from pathlib import Path

import pytest
import yaml

from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.runner import NodeExecutionError
from artalized_pipeline.state import SQLiteStateStore
from artalized_pipeline.watchdog_repair import REPAIR_INPUT_NAMES
from artalized_server.wire_fixtures import WIRE_FIXTURE_DIR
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

_FIXTURE_PATH = WIRE_FIXTURE_DIR / "run_repair_wire.json"
_RECOVERY = "__agent_watchdog_recovery"
_INSTALLED_SCRIPT = "echo installed-broken >&2\nexit 1\n"
_STILL_BROKEN_SCRIPT = "echo still-broken >&2\nexit 3\n"
_PATCHED_SCRIPT = "echo repaired-output\n"

# Publishes a patched copy of the failed script: still broken on the first attempt, passing on
# every later one, so the node is recovered by attempt 2 and the run has two repair runs.
_PUBLISH_SCRIPT = f"""set -eu
mkdir -p "$ARTALIZED_INPUT_patched_copy_dir"
case "$ARTALIZED_INPUT_attempt_number" in
  1) printf '%s\\n' '{_STILL_BROKEN_SCRIPT.strip()}' > "$ARTALIZED_INPUT_patched_copy_dir/flaky.sh" ;;
  *) printf '%s\\n' '{_PATCHED_SCRIPT.strip()}' > "$ARTALIZED_INPUT_patched_copy_dir/flaky.sh" ;;
esac
chmod +x "$ARTALIZED_INPUT_patched_copy_dir/flaky.sh"
echo "published a patched copy (attempt $ARTALIZED_INPUT_attempt_number)"
"""


def _write_workspace(workspace: Path) -> dict[str, Path]:
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True)
    script = workspace / "scripts" / "flaky.sh"
    script.parent.mkdir()
    script.write_text(_INSTALLED_SCRIPT)
    script.chmod(0o755)
    repair = {
        "id": "repair-fixture",
        "inputs": {
            name: {"type": "text", "label": name, "source": "external"}
            for name in REPAIR_INPUT_NAMES
        },
        "nodes": {
            "begin": {"type": "start", "run_lane": "main"},
            "publish": {
                "type": "script",
                "label": "Publish a patched copy",
                "script": _PUBLISH_SCRIPT,
                "input": {name: f"${{pipeline.{name}}}" for name in REPAIR_INPUT_NAMES},
                "outputs": {"output": "stdout"},
            },
        },
    }
    watched = {
        "id": "watched-deploy",
        "watchdog": {"pipeline": "repair-fixture", "max_attempts": 2},
        "nodes": {
            "main": {"type": "start", "run_lane": "main"},
            "flaky": {
                "type": "script",
                "script": "scripts/flaky.sh",
                "outputs": {"output": "stdout"},
                "input": {"upstream_output": "${nodes.main.output}"},
            },
            "after": {
                "type": "script",
                "script": "cat",
                "input": {"upstream_output": "${nodes.flaky.output}"},
            },
        },
    }
    skill_bound = {
        "id": "skill-watched",
        "watchdog": {"skill": "recovery-skill"},
        "nodes": {
            "main": {"type": "start", "run_lane": "main"},
            "step": {"type": "script", "script": "exit 1"},
        },
    }
    skill_dir = workspace / ".artalized" / "nodes" / "recovery-skill"
    skill_dir.mkdir(parents=True)
    (skill_dir / "contract.json").write_text("{}")
    paths = {}
    for name, body in (
        ("repair-fixture", repair),
        ("watched-deploy", watched),
        ("skill-watched", skill_bound),
    ):
        paths[name] = pipelines / f"{name}.yaml"
        paths[name].write_text(yaml.dump({"pipeline": body}))
    return paths


async def _register(api, workspace: Path, name: str) -> str:
    async with await _connect(api) as ws:
        registered = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": f".artalized/pipelines/{name}.yaml",
            },
        )
    assert registered["type"] == "pipeline_registered", registered
    return registered["pipeline_id"]


def _latest_snapshot_id(db_path: Path, pipeline_id: str) -> str:
    import sqlite3

    connection = sqlite3.connect(db_path)
    try:
        return connection.execute(
            "SELECT id FROM dag_snapshots WHERE pipeline_id = ? ORDER BY created_at DESC LIMIT 1",
            (pipeline_id,),
        ).fetchone()[0]
    finally:
        connection.close()


def _start_run(db_path: Path, workspace: Path, pipeline_id: str):
    identity_store = IdentityStore(db_path)
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=_latest_snapshot_id(db_path, pipeline_id),
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    engine_state = SQLiteStateStore(workspace / f"engine-state-{pipeline_id}.db")
    engine_state.register_pipeline(pipeline_id, str(workspace))
    return identity_store, engine_state, run["id"]


async def _repair_pipeline_run(api, store, project_registry, tmp_path):
    workspace = tmp_path / "ws-repair"
    workspace.mkdir()
    paths = _write_workspace(workspace)
    project = project_registry.register("repair-proj", str(workspace))
    pipeline_id = await _register(api, workspace, "watched-deploy")
    identity_store, engine_state, run_id = _start_run(store._db_path, workspace, pipeline_id)
    await asyncio.to_thread(
        run_pipeline,
        pipeline_id,
        paths["watched-deploy"],
        workspace,
        engine_state,
        run_id=run_id,
        identity_store=identity_store,
    )
    return project, workspace, run_id


async def _skill_recovery_run(api, store, project_registry, tmp_path):
    workspace = tmp_path / "ws-skill"
    workspace.mkdir()
    paths = _write_workspace(workspace)
    project = project_registry.register("skill-proj", str(workspace))
    pipeline_id = await _register(api, workspace, "skill-watched")
    identity_store, engine_state, run_id = _start_run(store._db_path, workspace, pipeline_id)
    recovery_node_id = f"step{_RECOVERY}"

    def fake_execute(node, *args, **kwargs):
        if node.id == recovery_node_id:
            confidence = workspace / ".artalized" / "runs" / run_id / "confidence"
            confidence.mkdir(parents=True, exist_ok=True)
            (confidence / f"{recovery_node_id}.json").write_text(
                json.dumps({"node_id": recovery_node_id, "score": 0.9, "reasoning": "ok"})
            )
            return "the recovery invocation's final answer", None
        if node.id == "main":
            return "started", None
        raise NodeExecutionError("step failed")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("artalized_pipeline.engine.execute_node", fake_execute)
        await asyncio.to_thread(
            run_pipeline,
            pipeline_id,
            paths["skill-watched"],
            workspace,
            engine_state,
            run_id=run_id,
            identity_store=identity_store,
        )
    return project, workspace, run_id


async def _dag(api, project, run_id, scope: str | None = None) -> dict:
    message = {"type": "runs.dag", "run_id": run_id, "project_id": project.id}
    if scope is not None:
        message["variable_scope"] = scope
    async with await _connect(api) as ws:
        reply = await _send_recv(ws, message)
    assert reply["type"] == "run_dag", reply
    return reply


def _nodes(reply: dict) -> dict:
    return {node["id"]: node for node in reply["dag"]["nodes"]}


async def test_the_failed_node_lists_both_repair_attempts_and_each_opens_its_repair_dag(
    api, store, project_registry, tmp_path
):
    project, workspace, run_id = await _repair_pipeline_run(api, store, project_registry, tmp_path)

    top = _nodes(await _dag(api, project, run_id))

    flaky = top["flaky"]
    assert [(r["kind"], r["attempt"], r["scope"]) for r in flaky["repair_runs"]] == [
        ("agent_watchdog_repair", 1, f"{run_id}/flaky{_RECOVERY}"),
        ("agent_watchdog_repair", 2, f"{run_id}/flaky{_RECOVERY}_2"),
    ]
    assert flaky["run_state"] == "completed"
    assert top["main"]["repair_runs"] == []
    for node in top.values():
        assert "sub_run_scopes" not in node

    first = await _dag(api, project, run_id, flaky["repair_runs"][0]["scope"])
    second = await _dag(api, project, run_id, flaky["repair_runs"][1]["scope"])
    for reply in (first, second):
        nodes = _nodes(reply)
        assert list(nodes) == ["begin", "publish"]
        assert {n["run_state"] for n in nodes.values()} == {"completed"}
    assert first["dag"]["variable_scope"] == f"{run_id}/flaky{_RECOVERY}"
    assert second["dag"]["variable_scope"] == f"{run_id}/flaky{_RECOVERY}_2"


async def test_a_repair_scope_of_a_node_that_never_ran_is_still_not_found(
    api, store, project_registry, tmp_path
):
    project, workspace, run_id = await _repair_pipeline_run(api, store, project_registry, tmp_path)

    async with await _connect(api) as ws:
        reply = await _send_recv(
            ws,
            {
                "type": "runs.dag",
                "run_id": run_id,
                "project_id": project.id,
                "variable_scope": f"{run_id}/ghost{_RECOVERY}",
            },
        )

    assert reply["type"] == "error"


async def test_runs_get_keeps_the_repair_runs_node_runs_apart_from_the_pipelines_own(
    api, store, project_registry, tmp_path
):
    project, workspace, run_id = await _repair_pipeline_run(api, store, project_registry, tmp_path)

    async with await _connect(api) as ws:
        reply = await _send_recv(
            ws, {"type": "runs.get", "run_id": run_id, "project_id": project.id}
        )

    scopes = {
        (nr["short_id"] or nr["node_id"], nr["variable_scope"]) for nr in reply["run"]["node_runs"]
    }
    assert ("publish", f"{run_id}/flaky{_RECOVERY}") in scopes
    assert ("publish", f"{run_id}/flaky{_RECOVERY}_2") in scopes
    publish = [
        nr for nr in reply["run"]["node_runs"] if nr["node_id"] == "publish" and nr["output"]
    ]
    assert sorted(json.loads(nr["output"])["output"] for nr in publish) == [
        "published a patched copy (attempt 1)",
        "published a patched copy (attempt 2)",
    ]


async def test_a_skill_recovery_records_its_final_output_apart_from_the_node_output(
    api, store, project_registry, tmp_path
):
    project, workspace, run_id = await _skill_recovery_run(api, store, project_registry, tmp_path)

    async with await _connect(api) as ws:
        reply = await _send_recv(
            ws, {"type": "runs.get", "run_id": run_id, "project_id": project.id}
        )

    step = next(nr for nr in reply["run"]["node_runs"] if nr["node_id"] == "step")
    assert step["recovery_outputs"] == [
        {"attempt": 1, "output": "the recovery invocation's final answer"}
    ]
    assert step["status"] == "completed"
    main = next(nr for nr in reply["run"]["node_runs"] if nr["node_id"] == "main")
    assert main["recovery_outputs"] == []
    top = _nodes(await _dag(api, project, run_id))
    assert top["step"]["repair_runs"] == []


def _stabilise(captured: dict, replacements: dict[str, str], workspaces: dict[str, str]) -> dict:
    """Pin the random ids, temp paths and wall-clock values of a capture to stable stand-ins."""
    text = json.dumps(captured)
    for random_id, stable_id in replacements.items():
        text = text.replace(random_id, stable_id)
    for path, stand_in in workspaces.items():
        text = text.replace(path, stand_in)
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


async def test_ui_repair_run_fixture_matches_real_wire(api, store, project_registry, tmp_path):
    """The Flutter drill-down's replies are the server's own, never invented."""
    project, workspace, run_id = await _repair_pipeline_run(api, store, project_registry, tmp_path)
    skill_project, skill_workspace, skill_run_id = await _skill_recovery_run(
        api, store, project_registry, tmp_path
    )

    async def _capture(ws, message: dict) -> dict:
        reply = await _send_recv(ws, message)
        return {key: value for key, value in reply.items() if key != "request_id"}

    async with await _connect(api) as ws:
        runs_get = await _capture(
            ws, {"type": "runs.get", "run_id": run_id, "project_id": project.id}
        )
        runs_dag_top = await _capture(
            ws, {"type": "runs.dag", "run_id": run_id, "project_id": project.id}
        )
        repair_runs = _nodes(runs_dag_top)["flaky"]["repair_runs"]
        repair_dags = [
            await _capture(
                ws,
                {
                    "type": "runs.dag",
                    "run_id": run_id,
                    "project_id": project.id,
                    "variable_scope": repair["scope"],
                },
            )
            for repair in repair_runs
        ]
        skill_runs_get = await _capture(
            ws, {"type": "runs.get", "run_id": skill_run_id, "project_id": skill_project.id}
        )

    captured = {
        "runs_get": runs_get,
        "runs_dag_top": runs_dag_top,
        "runs_dag_repair_attempt_1": repair_dags[0],
        "runs_dag_repair_attempt_2": repair_dags[1],
        "runs_get_skill_recovery": skill_runs_get,
    }
    node_run_ids = {}
    for name, reply in (("repair", runs_get), ("skill", skill_runs_get)):
        for index, row in enumerate(reply["run"]["node_runs"]):
            node_run_ids[row["id"]] = f"node-run-{name}-{index}"
    replacements = {
        project.id: "project-repair-1",
        skill_project.id: "project-skill-1",
        runs_get["run"]["pipeline_id"]: "pipeline-repair-1",
        skill_runs_get["run"]["pipeline_id"]: "pipeline-skill-1",
        runs_get["run"]["dag_snapshot_id"]: "snapshot-repair-1",
        skill_runs_get["run"]["dag_snapshot_id"]: "snapshot-skill-1",
        runs_get["run"]["branch_id"]: "branch-repair-1",
        skill_runs_get["run"]["branch_id"]: "branch-skill-1",
        # The longer run-scoped ids first would not matter: every id is a distinct UUID.
        run_id: "run-repair-1",
        skill_run_id: "run-skill-1",
        **node_run_ids,
    }
    captured = _stabilise(
        captured, replacements, {str(workspace): "/workspace", str(skill_workspace): "/workspace"}
    )
    rendered = json.dumps(captured, indent=2, sort_keys=False) + "\n"
    if os.environ.get("REGENERATE_UI_FIXTURES"):
        _FIXTURE_PATH.write_text(rendered)
    assert json.loads(_FIXTURE_PATH.read_text()) == captured
