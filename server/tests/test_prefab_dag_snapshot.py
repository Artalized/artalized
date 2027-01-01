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

"""REQ-BUG-022: a prefab node carries its resolved type in the DAG snapshot and pipeline.read_ok.

Before the fix `parse_pipeline_dag` read the instance's raw `type` and fell back to
`workflow` for a `prefab:` node, which the client draws as an Agent card.
"""

# ruff: noqa: F811

from pathlib import Path

from artalized_server.run_monitor import parse_pipeline_dag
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

PIPELINE_CONFIG = ".artalized/pipelines/dev.yaml"


def _write_prefab_workspace(workspace: Path, *, translate_extra: str = "") -> None:
    node_dir = workspace / ".artalized" / "extended" / "nodes" / "translate"
    node_dir.mkdir(parents=True)
    (node_dir / "node.yaml").write_text("type: script\nscript: run.sh\n")
    pipeline_path = workspace / PIPELINE_CONFIG
    pipeline_path.parent.mkdir(parents=True, exist_ok=True)
    pipeline_path.write_text(
        "pipeline:\n"
        "  id: dev\n"
        "  nodes:\n"
        "    translate:\n"
        "      prefab: extended/translate\n"
        f"{translate_extra}"
        "    broken:\n"
        "      prefab: missingpack:nothing\n"
        "    malformed:\n"
        '      prefab: "nocolon"\n'
    )


def _node_types(nodes: list[dict]) -> dict[str, str]:
    return {node["id"]: node["type"] for node in nodes}


async def _register_and_snapshot(api, workspace: Path) -> list[dict]:
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "register_pipeline",
                "workspace": str(workspace),
                "pipeline_config": PIPELINE_CONFIG,
            },
        )
    assert resp["type"] == "pipeline_registered"
    snapshot = api._run_monitor.latest_snapshot_for_pipeline(resp["pipeline_id"])
    assert snapshot is not None
    return snapshot["nodes"]


async def test_registration_snapshot_carries_resolved_prefab_type(api, tmp_path):
    workspace = tmp_path / "ws-prefab"
    _write_prefab_workspace(workspace)

    nodes = await _register_and_snapshot(api, workspace)

    assert _node_types(nodes) == {
        "translate": "script",
        "broken": "prefab",
        "malformed": "prefab",
    }


async def test_instance_type_overrides_prefab_type_in_snapshot(api, tmp_path):
    workspace = tmp_path / "ws-prefab-override"
    _write_prefab_workspace(workspace, translate_extra="      type: agent\n")

    nodes = await _register_and_snapshot(api, workspace)

    assert _node_types(nodes)["translate"] == "agent"


async def test_pipeline_read_returns_prefab_types_for_resolved_prefabs_only(api, tmp_path):
    workspace = tmp_path / "ws-prefab-read"
    _write_prefab_workspace(workspace)

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.read",
                "workspace": str(workspace),
                "pipeline_config": PIPELINE_CONFIG,
            },
        )

    assert resp["type"] == "pipeline.read_ok"
    assert "prefab: extended/translate" in resp["yaml"]
    assert resp["prefab_types"] == {"translate": "script"}


async def test_pipeline_read_omits_prefab_types_without_prefab_nodes(api, tmp_path):
    workspace = tmp_path / "ws-no-prefab"
    pipeline_path = workspace / PIPELINE_CONFIG
    pipeline_path.parent.mkdir(parents=True)
    pipeline_path.write_text(
        "pipeline:\n  id: dev\n  nodes:\n    only:\n      type: script\n      script: run.sh\n"
    )

    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws,
            {
                "type": "pipeline.read",
                "workspace": str(workspace),
                "pipeline_config": PIPELINE_CONFIG,
            },
        )

    assert resp["type"] == "pipeline.read_ok"
    assert "prefab_types" not in resp


def test_parse_pipeline_dag_without_workspace_root_keeps_prefab_kind(tmp_path):
    workspace = tmp_path / "ws-unit"
    _write_prefab_workspace(workspace)

    nodes, _edges = parse_pipeline_dag(workspace / PIPELINE_CONFIG)

    assert _node_types(nodes)["translate"] == "prefab"


def test_parse_pipeline_dag_with_workspace_root_resolves_prefab(tmp_path):
    workspace = tmp_path / "ws-unit-resolved"
    _write_prefab_workspace(workspace)

    nodes, _edges = parse_pipeline_dag(workspace / PIPELINE_CONFIG, workspace_root=workspace)

    assert _node_types(nodes) == {
        "translate": "script",
        "broken": "prefab",
        "malformed": "prefab",
    }
