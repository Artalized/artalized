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
"""Server spawn sites and reads honour a workspace's external config root (REQ-CLI-025)."""

import json
import subprocess
from pathlib import Path

import pytest

from artalized_pipeline.config_root import bind_config_root, unbind_config_root
from artalized_server import capability_client
from artalized_server.config_root import engine_config_root_args
from artalized_server.mcp import McpServer
from artalized_server.workspace_config import ConfigState, inspect_artalized_config
from artalized_server.workspace_deployer import SubprocessWorkspaceDeployer


@pytest.fixture
def external_workspace(tmp_path: Path):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    root = tmp_path / "elsewhere" / "cfg"
    root.mkdir(parents=True)
    bind_config_root(workspace, root)
    yield workspace, root
    unbind_config_root(workspace)


@pytest.fixture
def argv_log(monkeypatch):
    calls: list[list[str]] = []

    def fake_run(argv, **kwargs):
        calls.append(list(argv))
        return subprocess.CompletedProcess(argv, 0, stdout="{}", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    return calls


def test_engine_args_empty_for_default_root(tmp_path):
    assert engine_config_root_args(tmp_path) == []


def test_engine_args_name_external_root(external_workspace):
    workspace, root = external_workspace
    assert engine_config_root_args(workspace) == ["--config-root", str(root.resolve())]


def test_deployer_passes_flag_before_subcommand(external_workspace, argv_log, tmp_path):
    workspace, root = external_workspace
    deployer = SubprocessWorkspaceDeployer(artalized_root=tmp_path)

    deployer.base_deploy(workspace)
    deployer.install_packs(workspace, ["alpha"])
    (root / "dependencies.json").write_text('{"packs": ["alpha"]}')
    deployer.install_declared_packs(workspace)

    assert len(argv_log) == 3
    for argv in argv_log:
        assert argv[1:3] == ["--config-root", str(root.resolve())]


def test_deployer_default_root_argv_unchanged(tmp_path, argv_log):
    workspace = tmp_path / "plain"
    workspace.mkdir()
    SubprocessWorkspaceDeployer(artalized_root=tmp_path).base_deploy(workspace)
    assert argv_log == [["artalized-engine", "deploy", str(workspace)]]


def test_capability_invoke_passes_flag(external_workspace, argv_log, monkeypatch):
    workspace, root = external_workspace
    monkeypatch.setattr(capability_client, "resolve_executable", lambda: "engine")
    capability_client.invoke_pack_capability(workspace, "pack", "cap", {})
    assert argv_log[0][:3] == ["engine", "--config-root", str(root.resolve())]


def test_inspect_config_reads_external_root(external_workspace):
    workspace, root = external_workspace
    (workspace / ".artalized").mkdir()
    (workspace / ".artalized" / "stray").write_text("x")
    assert inspect_artalized_config(workspace, "0.1.0").state == ConfigState.MISSING
    (root / "stray").write_text("x")
    assert inspect_artalized_config(workspace, "0.1.0").state == ConfigState.UNDEPLOYED
    (root / "VERSION").write_text("0.1.0\n")
    assert inspect_artalized_config(workspace, "0.1.0").state == ConfigState.CORRUPT


async def test_mcp_paths_resolve_under_external_root(external_workspace, tmp_path):
    workspace, root = external_workspace
    server = McpServer(
        run_id="run-1", node_id="node-1", workspace_root=workspace, db_path=tmp_path / "s.db"
    )
    await server._tool_signal_confidence({"score": 0.5, "reasoning": "x"})
    assert list((root / "runs" / "run-1").rglob("*confidence*"))
    contract = root / "nodes" / "node-1"
    contract.mkdir(parents=True)
    (contract / "contract.json").write_text(json.dumps({"k": 1}))
    server._load_contract()
    assert server._contract == {"k": 1}
