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
"""REQ-BUG-031: opening the skill of a called pipeline's agent node.

A run whose top-level pipeline calls a pipeline of a generated pack that lives in an external
config root. ``skill.read`` for the called pipeline's agent node, naming the run and the node
run, returns that node's ``context.md`` instead of ``Skill not found``.
"""

import json
import sqlite3
from pathlib import Path

import pytest
import websockets

from artalized_pipeline.config_root import bind_config_root, config_root, unbind_config_root
from artalized_pipeline.generated_packs import compute_generation_key, generated_pack_directory
from artalized_pipeline.pack_generator import generating_extensions
from artalized_server.api import WebSocketAPI
from artalized_server.auth import SessionStore, VerifiedIdentity
from artalized_server.pack_resolution import PACK_SOURCE_ENV_VAR
from artalized_server.projects import ProjectRegistry
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.runner import PipelineRunner
from artalized_server.store import SQLiteStateStore

PLATFORM_PACKS = Path(__file__).resolve().parents[3] / "packs"
GENERATED_PACK = "reference-generated"
CONTRACT = "flow.step"
SKILL_BODY = "# Called pipeline skill\n"


class _Verifier:
    def verify(self, id_token: str) -> VerifiedIdentity:
        return VerifiedIdentity(user_sub="test-user", email="test@example.com")


@pytest.fixture
async def server(tmp_path):
    store = SQLiteStateStore(db_path=tmp_path / "state.db")
    store.open()
    sessions = SessionStore(tmp_path / "sessions.db")
    sessions.open()
    instance = WebSocketAPI(
        PipelineRegistry(store),
        store,
        PipelineRunner(PipelineRegistry(store), pipeline_fn=lambda *args, **kwargs: None),
        ProjectRegistry(store),
        object(),
        RunMonitorStore(db_path=tmp_path / "state.db"),
        artalized_root=tmp_path,
        verifier=_Verifier(),
        session_store=sessions,
    )
    await instance.start(host="127.0.0.1", port=0)
    yield instance
    await instance.stop()
    store.close()


@pytest.fixture
def external_workspace(tmp_path, monkeypatch):
    """A workspace whose config root is bound outside it, with a generating extension."""
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(PLATFORM_PACKS))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    configuration = tmp_path / "config"
    configuration.mkdir()
    bind_config_root(workspace, configuration)
    try:
        (configuration / "reference-generator").mkdir()
        (configuration / "reference-generator" / "input.json").write_text("{}")
        (configuration / "dependencies.json").write_text(json.dumps({"packs": ["reference"]}))
        yield workspace, configuration
    finally:
        unbind_config_root(workspace)


def _publish_generated_pack(workspace: Path) -> tuple[str, Path]:
    """Publish the generated pack's key directory under the config root; return key and skill."""
    owner = generating_extensions(workspace)[GENERATED_PACK]
    key = compute_generation_key(workspace, owner)
    key_directory = generated_pack_directory(workspace, GENERATED_PACK, key)
    (key_directory / "pipelines").mkdir(parents=True)
    (key_directory / "pipelines" / "flow.yaml").write_text(
        f"pipeline:\n  id: flow\n  nodes:\n    step:\n      type: agent\n      contract: {CONTRACT}\n"
    )
    (key_directory / "bindings").mkdir()
    (key_directory / "bindings" / "flow.default.binding.yaml").write_text(
        "binding:\n  pipeline: flow\n  profile: default\n  ai_tool: claude\n"
        f"  resolve:\n    {CONTRACT}: {GENERATED_PACK}:flow/step\n"
    )
    skill = key_directory / "nodes" / "flow" / "step" / "context.md"
    skill.parent.mkdir(parents=True)
    skill.write_text(SKILL_BODY, encoding="utf-8")
    return key, skill


def _record_called_run(server, workspace: Path, key: str) -> tuple[str, str]:
    """Record a run of a top-level pipeline that calls the generated pack's pipeline."""
    top = config_root(workspace) / "pipelines" / "top.yaml"
    top.parent.mkdir(parents=True)
    top.write_text("pipeline:\n  id: top\n  nodes: {}\n")
    pipeline_id = server._registry.register(str(workspace), ".artalized/pipelines/top.yaml").id
    nodes = [{"id": "call", "type": "pipeline", "config": {"pipeline": f"{GENERATED_PACK}:flow"}}]
    callee = {
        "nodes": [{"id": "step", "type": "agent", "config": {"contract": CONTRACT}}],
        "edges": [],
        "sub_dags": {},
    }
    monitor = server._run_monitor
    snapshot_id = monitor.save_dag_snapshot(pipeline_id, nodes, [], {"call": callee})
    branch = monitor.get_or_create_branch(pipeline_id, "main")
    run_id = monitor.create_run(pipeline_id, branch["id"], "api", snapshot_id)["id"]
    node_run_id = "node-run-step"
    conn = sqlite3.connect(monitor._db_path)
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, short_id, status, start_timestamp, "
        "variable_scope) VALUES ('node-run-call', ?, 'call', 'call', 'completed', "
        "'2026-01-01T00:00:00Z', ?)",
        (run_id, run_id),
    )
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, short_id, status, start_timestamp, "
        "variable_scope) VALUES (?, ?, 'step', 'step', 'completed', '2026-01-01T00:00:00Z', ?)",
        (node_run_id, run_id, f"{run_id}/call"),
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS run_generated_packs (run_id TEXT NOT NULL, pack TEXT NOT NULL, "
        "extension TEXT NOT NULL, generation_key TEXT NOT NULL, runtime_digests TEXT NOT NULL, "
        "recorded_at TEXT NOT NULL, PRIMARY KEY (run_id, pack))"
    )
    conn.execute(
        "INSERT INTO run_generated_packs VALUES (?, ?, 'reference', ?, '{}', '2026-01-01T00:00:00Z')",
        (run_id, GENERATED_PACK, key),
    )
    conn.commit()
    conn.close()
    return run_id, node_run_id


async def _call(server, message: dict) -> dict:
    port = server._server.sockets[0].getsockname()[1]
    async with websockets.connect(f"ws://127.0.0.1:{port}") as ws:
        await ws.send(json.dumps({"type": "auth", "id_token": "good"}))
        assert json.loads(await ws.recv())["type"] == "auth_ok"
        await ws.send(json.dumps(message))
        return json.loads(await ws.recv())


async def test_skill_read_of_a_called_generated_pack_node_returns_its_context(
    server, external_workspace
):
    workspace, configuration = external_workspace
    key, skill = _publish_generated_pack(workspace)
    run_id, node_run_id = _record_called_run(server, workspace, key)

    reply = await _call(
        server,
        {
            "type": "skill.read",
            "workspace": str(workspace),
            "skill_ref": CONTRACT,
            "run_id": run_id,
            "node_run_id": node_run_id,
        },
    )

    assert reply["type"] == "skill.read_ok", reply
    assert reply["content"] == SKILL_BODY
    assert reply["path"] == str(skill.resolve())
    assert Path(reply["path"]).is_relative_to(configuration.resolve())
    assert reply["read_only"] is True
