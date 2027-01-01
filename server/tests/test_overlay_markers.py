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

"""REQ-UI-119: the monitor and the editor read which node configuration a project overlay set.

The seam under test is engine -> run row -> server, and server -> editor: the real `reference`
pack pipeline `example-project-overlay` runs through the real engine under the demo's own
overlay, and the record is read back through the server's `runs.dag` handler; the editor's
`pipeline.read` answers the overlay on disk now. The replies feed the Flutter fixture
`artalized_server/wire_fixtures/overlay_wire.json`, so the client's mock server replays the
server's own replies. Set REGENERATE_UI_FIXTURES=1 to rewrite it from the live handlers; the
default run fails when the checked-in fixture has drifted from the wire.
"""

import asyncio
import json
import os
import re
import shutil
import sqlite3
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.models import storage_key
from artalized_pipeline.pack_resolution import PACK_SOURCE_ENV_VAR
from artalized_pipeline.state import SQLiteStateStore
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

_REPO_ROOT = Path(__file__).resolve().parents[2]
_FIXTURE_PATH = WIRE_FIXTURE_DIR / "overlay_wire.json"
_DEMO_OVERLAY = (
    _REPO_ROOT / "demo" / "fixtures" / "overlays" / "reference" / ("example-project-overlay.yaml")
)
_PACK_PIPELINE = _REPO_ROOT / "packs" / "reference" / "pipelines" / "example-project-overlay.yaml"
_PIPELINE_ADDRESS = "reference:pipelines/example-project-overlay.yaml"
_OVERLAY_RELATIVE = ".artalized/overlays/reference/example-project-overlay.yaml"


@pytest.fixture(autouse=True)
def _isolated_home(tmp_path, monkeypatch):
    """An empty home so the developer's own MCP servers never leak into the workspace."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(_REPO_ROOT / "packs"))


def _workspace(tmp_path: Path, name: str, overlay_text: str | None) -> Path:
    """A workspace configuring the `reference-tools` server, with the demo overlay or another."""
    workspace = tmp_path / name
    workspace.mkdir()
    shutil.copy(_REPO_ROOT / "demo" / "fixtures" / "mcp.json", workspace / ".mcp.json")
    overlays = workspace / ".artalized" / "overlays" / "reference"
    overlays.mkdir(parents=True)
    if overlay_text is not None:
        (overlays / "example-project-overlay.yaml").write_text(overlay_text)
    return workspace


def _snapshot_nodes() -> tuple[list[dict], list[dict]]:
    from artalized_server.run_monitor import parse_pipeline_dag

    return parse_pipeline_dag(_PACK_PIPELINE)


async def _overlay_run(store, project_registry, registry, run_monitor, workspace: Path):
    """Run the reference overlay pipeline through the real engine into the server's database."""
    project = project_registry.register(workspace.name, str(workspace))
    pipeline = registry.register(str(workspace), _PIPELINE_ADDRESS)
    nodes, edges = _snapshot_nodes()
    snapshot_id = run_monitor.save_dag_snapshot(pipeline.id, nodes, edges, {})
    identity_store = IdentityStore(store._db_path)
    branch = identity_store.get_or_create_branch(pipeline.id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline.id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=snapshot_id,
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    engine_state = SQLiteStateStore(workspace / "engine-state.db")
    engine_state.register_pipeline(pipeline.id, str(workspace))

    def agent_writes_its_output(node, *_args, variable_scope, **_kwargs):
        """Stand in for the AI tool: write the contract's one output the way the MCP does."""
        engine_state.set_variable(
            variable_scope,
            f"nodes.{storage_key(node)}.output",
            "processed_output",
            "analysed",
            "string",
        )
        return "analysed", None

    with patch("artalized_pipeline.engine.execute_node", agent_writes_its_output):
        await asyncio.to_thread(
            run_pipeline,
            pipeline.id,
            _PACK_PIPELINE,
            workspace,
            engine_state,
            run_id=run["id"],
            identity_store=identity_store,
        )
    return project, pipeline, run["id"]


async def _dag(api, project, run_id: str) -> dict:
    async with await _connect(api) as ws:
        reply = await _send_recv(
            ws, {"type": "runs.dag", "run_id": run_id, "project_id": project.id}
        )
    assert reply["type"] == "run_dag", reply
    return reply


async def _read(api, workspace: Path, pipeline_config: str = _PIPELINE_ADDRESS) -> dict:
    async with await _connect(api) as ws:
        reply = await _send_recv(
            ws,
            {
                "type": "pipeline.read",
                "workspace": str(workspace),
                "pipeline_config": pipeline_config,
            },
        )
    assert reply["type"] == "pipeline.read_ok", reply
    return reply


def _nodes(reply: dict) -> dict:
    return {node["id"]: node for node in reply["dag"]["nodes"]}


_STEP_CHANGES = [
    {
        "field": "mcp_servers",
        "entry": "mcp_servers",
        "scope": "pipeline",
        "base": None,
        "effective": ["reference-tools"],
    },
    {
        "field": "tools",
        "entry": "tools",
        "scope": "pipeline",
        "base": None,
        "effective": ["Read", "Grep"],
    },
]
_OVERRIDE_CHANGES = [
    _STEP_CHANGES[0],
    {
        "field": "tools",
        "entry": "nodes.override.tools",
        "scope": "node",
        "base": None,
        "effective": ["Read"],
    },
]


async def test_the_run_monitor_marks_the_overlay_changed_nodes_with_the_overlay_the_run_applied(
    api, store, project_registry, registry, run_monitor, tmp_path
):
    workspace = _workspace(tmp_path, "ws-overlay-run", _DEMO_OVERLAY.read_text())
    project, _, run_id = await _overlay_run(
        store, project_registry, registry, run_monitor, workspace
    )

    nodes = _nodes(await _dag(api, project, run_id))

    assert "overlay" not in nodes["begin"]
    assert nodes["step"]["overlay"] == {"file": _OVERLAY_RELATIVE, "changes": _STEP_CHANGES}
    assert nodes["override"]["overlay"] == {"file": _OVERLAY_RELATIVE, "changes": _OVERRIDE_CHANGES}


async def test_the_run_monitor_keeps_showing_the_applied_overlay_after_the_file_is_edited(
    api, store, project_registry, registry, run_monitor, tmp_path
):
    workspace = _workspace(tmp_path, "ws-overlay-edited", _DEMO_OVERLAY.read_text())
    project, _, run_id = await _overlay_run(
        store, project_registry, registry, run_monitor, workspace
    )
    (workspace / _OVERLAY_RELATIVE).write_text("tools:\n  - Bash\n")

    nodes = _nodes(await _dag(api, project, run_id))

    assert nodes["step"]["overlay"]["changes"] == _STEP_CHANGES


async def test_a_run_without_an_overlay_carries_no_marker_on_any_node(
    api, store, project_registry, registry, run_monitor, tmp_path
):
    workspace = _workspace(tmp_path, "ws-no-overlay-run", None)
    project, _, run_id = await _overlay_run(
        store, project_registry, registry, run_monitor, workspace
    )

    nodes = _nodes(await _dag(api, project, run_id))

    assert all("overlay" not in node for node in nodes.values())


async def test_a_run_recorded_before_the_field_changes_existed_marks_nothing(
    api, store, project_registry, registry, run_monitor, tmp_path
):
    workspace = _workspace(tmp_path, "ws-legacy-run", _DEMO_OVERLAY.read_text())
    project, _, run_id = await _overlay_run(
        store, project_registry, registry, run_monitor, workspace
    )
    connection = sqlite3.connect(store._db_path)
    legacy = [
        {"file": _OVERLAY_RELATIVE, "content_hash": "abc", "changed_node_ids": ["step", "override"]}
    ]
    connection.execute(
        "UPDATE runs SET applied_overlays = ? WHERE id = ?", (json.dumps(legacy), run_id)
    )
    connection.commit()
    connection.close()

    nodes = _nodes(await _dag(api, project, run_id))

    assert all("overlay" not in node for node in nodes.values())


async def test_the_editor_read_names_the_overlay_on_disk_now(api, tmp_path):
    workspace = _workspace(tmp_path, "ws-overlay-read", _DEMO_OVERLAY.read_text())

    reply = await _read(api, workspace)

    assert reply["node_overlays"] == {
        "step": {"file": _OVERLAY_RELATIVE, "changes": _STEP_CHANGES},
        "override": {"file": _OVERLAY_RELATIVE, "changes": _OVERRIDE_CHANGES},
    }


async def test_the_editor_read_follows_an_overlay_edit_made_after_the_run(api, tmp_path):
    workspace = _workspace(tmp_path, "ws-overlay-read-edited", "tools:\n  - Bash\n")

    reply = await _read(api, workspace)

    assert sorted(reply["node_overlays"]) == ["override", "step"]
    assert reply["node_overlays"]["step"]["changes"] == [
        {
            "field": "tools",
            "entry": "tools",
            "scope": "pipeline",
            "base": None,
            "effective": ["Bash"],
        }
    ]


async def test_the_editor_read_of_a_pipeline_without_an_overlay_has_no_node_overlays_key(
    api, tmp_path
):
    workspace = _workspace(tmp_path, "ws-read-no-overlay", None)

    reply = await _read(api, workspace)

    assert "node_overlays" not in reply


async def test_the_editor_read_of_an_overlay_the_engine_would_refuse_has_no_node_overlays_key(
    api, tmp_path
):
    workspace = _workspace(
        tmp_path, "ws-read-refused", "nodes:\n  renamed-away:\n    tools:\n      - Read\n"
    )

    reply = await _read(api, workspace)

    assert "node_overlays" not in reply
    assert "yaml" in reply


async def test_a_workspace_pipeline_outside_every_pack_takes_no_overlay_marker(api, tmp_path):
    workspace = _workspace(tmp_path, "ws-read-outside-pack", _DEMO_OVERLAY.read_text())
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir()
    shutil.copy(_PACK_PIPELINE, pipelines / "example-project-overlay.yaml")

    reply = await _read(api, workspace, ".artalized/pipelines/example-project-overlay.yaml")

    assert "node_overlays" not in reply


async def test_reading_a_pipeline_leaves_the_pack_file_and_the_overlay_byte_identical(
    api, tmp_path
):
    workspace = _workspace(tmp_path, "ws-read-bytes", _DEMO_OVERLAY.read_text())
    overlay_path = workspace / _OVERLAY_RELATIVE
    pack_before = _PACK_PIPELINE.read_bytes()
    overlay_before = overlay_path.read_bytes()

    reply = await _read(api, workspace)

    declared = yaml.safe_load(reply["yaml"])["pipeline"]
    assert reply["yaml"].encode() == pack_before
    for overlay_only_key in ("mcp_servers", "instruction_files", "context_sources", "tools"):
        assert overlay_only_key not in declared
        assert all(overlay_only_key not in node for node in declared["nodes"].values())
    assert _PACK_PIPELINE.read_bytes() == pack_before
    assert overlay_path.read_bytes() == overlay_before


_AUTHORED_PIPELINE = """\
pipeline:
  id: authored
  agent_environment: isolated
  nodes:
    begin:
      type: start
      run_lane: main
    step:
      type: agent
      contract: example-analyse
      input:
        text: "${nodes.begin.output}"
"""


async def test_saving_an_authored_pack_pipeline_never_writes_the_overlay_values_into_it(
    api, tmp_path
):
    """The editor's read-edit-save round trip of a pipeline that has an overlay (AC 2)."""
    workspace = _workspace(tmp_path, "ws-save-no-bake", None)
    authored = workspace / ".artalized" / "packs" / "mypack" / "pipelines"
    authored.mkdir(parents=True)
    (authored / "authored.yaml").write_text(_AUTHORED_PIPELINE)
    overlay_path = workspace / ".artalized" / "overlays" / "mypack" / "authored.yaml"
    overlay_path.parent.mkdir(parents=True)
    overlay_path.write_text(_DEMO_OVERLAY.read_text().replace("override", "step"))
    overlay_before = overlay_path.read_bytes()
    address = "mypack:pipelines/authored.yaml"

    read = await _read(api, workspace, address)
    assert read["node_overlays"]["step"]["changes"][0]["effective"] == ["reference-tools"]
    edited = read["yaml"].replace("id: authored", "id: authored-edited")
    assert edited != read["yaml"]
    async with await _connect(api) as ws:
        written = await _send_recv(
            ws,
            {
                "type": "pipeline.write",
                "workspace": str(workspace),
                "pipeline_config": address,
                "yaml": edited,
            },
        )

    assert written["type"] == "pipeline.write_ok", written
    saved = (authored / "authored.yaml").read_text()
    assert saved == edited
    for overlay_only_value in ("reference-tools", "Grep", "mcp_servers", "tools"):
        assert overlay_only_value not in saved
    assert overlay_path.read_bytes() == overlay_before


def _stabilise(captured: dict, replacements: dict[str, str], workspace: Path) -> dict:
    """Pin the random ids, temp paths and wall-clock values of a capture to stable stand-ins."""
    text = json.dumps(captured)
    for random_id, stable_id in replacements.items():
        text = text.replace(random_id, stable_id)
    text = text.replace(str(workspace), "/workspace")
    text = re.sub(r"\d{4}-\d\d-\d\dT[\d:.]+(?:Z|\+00:00)", "2026-04-01T00:00:00Z", text)

    def _zero_durations(value):
        if isinstance(value, dict):
            return {
                key: 0.0 if key == "elapsed_seconds" and v is not None else _zero_durations(v)
                for key, v in value.items()
            }
        if isinstance(value, list):
            return [_zero_durations(v) for v in value]
        return value

    return _zero_durations(json.loads(text))


async def test_ui_overlay_fixture_matches_real_wire(
    api, store, project_registry, registry, run_monitor, tmp_path
):
    """The Flutter overlay-marker replies are the server's own, never invented."""
    workspace = _workspace(tmp_path, "ws-overlay-fixture", _DEMO_OVERLAY.read_text())
    project, pipeline, run_id = await _overlay_run(
        store, project_registry, registry, run_monitor, workspace
    )

    async def _capture(ws, message: dict) -> dict:
        reply = await _send_recv(ws, message)
        return {key: value for key, value in reply.items() if key != "request_id"}

    async with await _connect(api) as ws:
        runs_dag = await _capture(
            ws, {"type": "runs.dag", "run_id": run_id, "project_id": project.id}
        )
        pipeline_read = await _capture(
            ws,
            {
                "type": "pipeline.read",
                "workspace": str(workspace),
                "pipeline_config": _PIPELINE_ADDRESS,
            },
        )
    captured = {"runs_dag": runs_dag, "pipeline_read_ok": pipeline_read}
    replacements = {
        project.id: "project-overlay-1",
        pipeline.id: "pipeline-overlay-1",
        runs_dag["dag"]["dag_snapshot_id"]: "snapshot-overlay-1",
        run_id: "run-overlay-1",
    }
    captured = _stabilise(captured, replacements, workspace)
    rendered = json.dumps(captured, indent=2, sort_keys=False) + "\n"
    if os.environ.get("REGENERATE_UI_FIXTURES"):
        _FIXTURE_PATH.write_text(rendered)
    assert json.loads(_FIXTURE_PATH.read_text()) == captured
