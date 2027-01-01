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

"""REQ-PLATFORM-075 AC 5: a run refused by startup validation stays listed.

The engine child stamps the run `failed` / `configuration_error` itself
(`pipeline/artalized_pipeline/cli.py::_record_startup_failure`) and exits
non-zero before any node runs. The runner then observes that exit. The run
must still be returned by `runs.list` with its failure classification, still
be broadcast as `failed`, and the runner's own terminal handling must neither
raise nor overwrite what the engine recorded.
"""

# ruff: noqa: F811

import asyncio
import json
import os
import re
from pathlib import Path

from artalized_pipeline.cli import _record_startup_failure
from artalized_pipeline.engine import PipelineStartupError, StartupIssue
from artalized_pipeline.identity import IdentityStore
from artalized_server.pipeline_fn import PipelineSubprocessError
from artalized_server.runner import PipelineRunner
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

_REFUSAL = "node 'classify_intent': model 'haiku' is not among the platform default tiers"


_ISSUES = (
    StartupIssue(_REFUSAL, "use one of haiku, sonnet, opus"),
    StartupIssue(
        "the deployed build 'v0.31.0' is outside the build range '>=0.28.0, <0.29.0'", "redeploy"
    ),
)


def _refusing_engine(run_monitor):
    """A pipeline function that behaves like an engine child refusing at startup.

    It records the refusal through the engine CLI's own `_record_startup_failure`
    against the shared state database, exactly as `artalized-engine run --run-id`
    does, so `runs.get` is exercised against what the engine really writes.
    """

    def _run(pipeline_id, workspace_path, pipeline_config, **kwargs):
        refusal = PipelineStartupError(_REFUSAL, issues=_ISSUES)
        _record_startup_failure(IdentityStore(run_monitor._db_path), kwargs["run_id"], refusal)
        raise PipelineSubprocessError(1, _REFUSAL)

    return _run


async def _refuse_a_run(
    registry, run_monitor, project_registry, tmp_path, nodes=(), edges=()
) -> tuple[str, str, str]:
    workspace = tmp_path / "ws-refused"
    workspace.mkdir()
    project = project_registry.register("refused-proj", str(workspace))
    pipeline = registry.register(str(workspace), "pipeline.yaml", max_retries=0)
    branch = run_monitor.get_or_create_branch(pipeline.id, "main")
    snapshot_id = run_monitor.save_dag_snapshot(pipeline.id, list(nodes), list(edges))
    run = run_monitor.create_run(
        pipeline_id=pipeline.id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snapshot_id,
    )
    runner = PipelineRunner(
        registry,
        pipeline_fn=_refusing_engine(run_monitor),
        run_writer=run_monitor,
        subprocess_mode=True,
    )
    await runner.run(pipeline.id, run_id=run["id"])
    return project.id, pipeline.id, run["id"]


async def test_refused_run_is_listed_as_failed_configuration_error(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    project_id, pipeline_id, run_id = await _refuse_a_run(
        registry, run_monitor, project_registry, tmp_path
    )

    async with await _connect(api) as ws:
        response = await _send_recv(
            ws,
            {"type": "runs.list", "pipeline_id": pipeline_id, "project_id": project_id},
        )

    assert response["type"] == "runs_list"
    assert [run["id"] for run in response["runs"]] == [run_id]
    listed = response["runs"][0]
    assert listed["status"] == "failed"
    assert listed["failure_kind"] == "configuration_error"
    assert listed["failure_reason"] == _REFUSAL


async def test_refused_run_failure_is_broadcast_to_project_subscribers(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    project_id, pipeline_id, run_id = await _refuse_a_run(
        registry, run_monitor, project_registry, tmp_path
    )

    async with await _connect(api) as ws:
        await _send_recv(ws, {"type": "runs.subscribe", "scope": "project", "scope_id": project_id})
        await api._check_run_state_changes()
        pushed = json.loads(await asyncio.wait_for(ws.recv(), timeout=2.0))

    assert pushed["type"] == "run_state_changed"
    assert pushed["run_id"] == run_id
    assert pushed["project_id"] == project_id
    assert pushed["status"] == "failed"
    assert pushed["failure_kind"] == "configuration_error"


async def test_runner_leaves_the_engine_recorded_refusal_untouched(
    run_monitor, store, project_registry, registry, tmp_path
):
    _, _, run_id = await _refuse_a_run(registry, run_monitor, project_registry, tmp_path)

    stored = run_monitor.get_run_raw(run_id)

    assert stored["status"] == "failed"
    assert stored["failure_kind"] == "configuration_error"
    assert stored["failure_reason"] == _REFUSAL


async def test_runs_get_carries_the_refusals_structured_validation_errors(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    project_id, _, run_id = await _refuse_a_run(registry, run_monitor, project_registry, tmp_path)

    async with await _connect(api) as ws:
        response = await _send_recv(
            ws, {"type": "runs.get", "run_id": run_id, "project_id": project_id}
        )

    assert response["type"] == "run"
    assert response["run"]["failure_kind"] == "configuration_error"
    assert response["run"]["validation_errors"] == [
        {"reason": issue.reason, "remedy": issue.remedy} for issue in _ISSUES
    ]


async def test_a_run_without_a_refusal_reports_no_validation_errors(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    workspace = tmp_path / "ws-clean"
    workspace.mkdir()
    project = project_registry.register("clean-proj", str(workspace))
    pipeline = registry.register(str(workspace), "pipeline.yaml", max_retries=0)
    branch = run_monitor.get_or_create_branch(pipeline.id, "main")
    snapshot_id = run_monitor.save_dag_snapshot(pipeline.id, [], [])
    run = run_monitor.create_run(
        pipeline_id=pipeline.id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snapshot_id,
    )

    async with await _connect(api) as ws:
        response = await _send_recv(
            ws, {"type": "runs.get", "run_id": run["id"], "project_id": project.id}
        )

    assert response["run"]["validation_errors"] == []


def test_an_old_runs_table_gains_validation_errors_when_the_monitor_opens(tmp_path):
    import sqlite3

    from artalized_server.run_monitor import RunMonitorStore

    db_path = tmp_path / "state.db"
    RunMonitorStore(db_path=db_path)
    with sqlite3.connect(db_path) as conn:
        conn.execute("ALTER TABLE runs DROP COLUMN validation_errors")

    RunMonitorStore(db_path=db_path)

    with sqlite3.connect(db_path) as conn:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
    assert "validation_errors" in columns


_FIXTURE_PATH = (
    Path(__file__).resolve().parents[2]
    / "server"
    / "artalized_server"
    / "wire_fixtures"
    / "refused_run_wire.json"
)

_REFUSED_NODES = [
    {"id": "classify_intent", "type": "agent", "config": {}},
    {"id": "build", "type": "script", "config": {}},
    {"id": "review", "type": "agent_router", "config": {}},
]
_REFUSED_EDGES = [
    {"source": "classify_intent", "target": "build"},
    {"source": "build", "target": "review"},
]


async def test_runs_dag_serves_the_snapshot_of_a_refused_run_with_no_node_started(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    project_id, _, run_id = await _refuse_a_run(
        registry, run_monitor, project_registry, tmp_path, _REFUSED_NODES, _REFUSED_EDGES
    )

    async with await _connect(api) as ws:
        response = await _send_recv(
            ws, {"type": "runs.dag", "run_id": run_id, "project_id": project_id}
        )

    assert response["type"] == "run_dag", response
    nodes = response["dag"]["nodes"]
    assert [node["id"] for node in nodes] == ["classify_intent", "build", "review"]
    assert [node["run_state"] for node in nodes] == [None, None, None]


async def test_refused_run_ui_fixture_matches_real_wire(
    api, run_monitor, store, project_registry, registry, tmp_path
):
    """The Flutter run-monitor MockServer fixture is the server's own replies.

    A refused run's `runs.get` (with its structured `validation_errors`), its
    `runs.dag` snapshot and the `runs.list` row. Set REGENERATE_UI_FIXTURES=1 to
    rewrite `server/artalized_server/wire_fixtures/refused_run_wire.json`; the default
    run fails when the checked-in fixture has drifted from the wire.
    """
    project_id, pipeline_id, run_id = await _refuse_a_run(
        registry, run_monitor, project_registry, tmp_path, _REFUSED_NODES, _REFUSED_EDGES
    )

    async def _capture(ws, message: dict) -> dict:
        reply = await _send_recv(ws, message)
        return {key: value for key, value in reply.items() if key != "request_id"}

    async with await _connect(api) as ws:
        runs_list = await _capture(
            ws, {"type": "runs.list", "pipeline_id": pipeline_id, "project_id": project_id}
        )
        runs_get = await _capture(
            ws, {"type": "runs.get", "run_id": run_id, "project_id": project_id}
        )
        runs_dag = await _capture(
            ws, {"type": "runs.dag", "run_id": run_id, "project_id": project_id}
        )

    stable_ids = {
        project_id: "project-refused-1",
        pipeline_id: "pipeline-refused-1",
        run_id: "run-refused-1",
        runs_dag["dag"]["dag_snapshot_id"]: "snapshot-refused-1",
        runs_get["run"]["branch_id"]: "branch-refused-1",
    }
    text = json.dumps({"runs_list": runs_list, "runs_get": runs_get, "runs_dag": runs_dag})
    for random_id, stable_id in stable_ids.items():
        if random_id:
            text = text.replace(random_id, stable_id)
    # The run's own clock is not part of the wire shape being pinned.
    text = re.sub(r"\d{4}-\d{2}-\d{2}T[\d:.]+Z", "2026-01-01T00:00:00Z", text)
    captured = json.loads(text)
    rendered = json.dumps(captured, indent=2) + "\n"
    if os.environ.get("REGENERATE_UI_FIXTURES"):
        _FIXTURE_PATH.write_text(rendered)
    assert json.loads(_FIXTURE_PATH.read_text()) == captured
