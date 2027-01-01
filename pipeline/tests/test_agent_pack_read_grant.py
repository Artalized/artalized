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

"""REQ-PIPELINE-114: an agent node may read its own pack, and only that, read-only.

A first-party pack is never copied into the workspace, so an agent node whose
bundle comes from one could read the bundle's ``context.md`` through the engine
but no other file the pack ships (the authoring handbook the optimizer is told to
read). The grant is the node's own pack directory: read-only in the sandbox
policy, named to the CLI with ``--add-dir``, and exported as
``ARTALIZED_PACK_ROOT``. A workspace-local node gets none of it.
"""

from pathlib import Path

import pytest

from artalized_pipeline.models import NodeType, PipelineConfig, PipelineNode
from artalized_pipeline.pack_resolution import PACK_SOURCE_ENV_VAR
from artalized_pipeline.runner import (
    PACK_ROOT_ENV_VAR,
    _agent_extension_policy,
    _agent_pack_read_root,
    execute_agent_node,
)
from tests._helpers import patched_agent_spawn

MODEL_MAPPING = {"sonnet": "claude-sonnet-x"}


def _write_pack(pack_source: Path, name: str) -> Path:
    """Write a platform pack with one node bundle and a sibling handbook file."""
    pack_root = pack_source / name
    bundle = pack_root / "nodes" / "worker"
    bundle.mkdir(parents=True)
    (bundle / "context.md").write_text("Read $ARTALIZED_PACK_ROOT/docs/handbook.md\n")
    docs = pack_root / "docs"
    docs.mkdir()
    (docs / "handbook.md").write_text("rules\n")
    return pack_root


@pytest.fixture
def pack_source(tmp_path, monkeypatch) -> Path:
    source = tmp_path / "platform-packs"
    source.mkdir()
    monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(source))
    return source


@pytest.fixture
def workspace(tmp_path) -> Path:
    root = tmp_path / "workspace"
    root.mkdir()
    return root


def _dispatch(workspace: Path, skill: str | None) -> tuple[list[str], object]:
    """Run an agent node through ``execute_agent_node``; return the spawned argv and policy."""
    node = PipelineNode(id="step", type=NodeType.AGENT, skill=skill, prompt="do the work")
    config = PipelineConfig(id="test-pipe", ai_tool="claude", nodes=[])
    with patched_agent_spawn() as spawn:
        execute_agent_node(node, config, workspace, MODEL_MAPPING, "pipe-1")
    argv, policy = spawn.call_args[0][:2]
    return argv, policy


class TestPackReadRoot:
    def test_a_pack_bundle_resolves_to_its_own_pack_directory(self, pack_source, workspace):
        alpha = _write_pack(pack_source, "alpha")
        _write_pack(pack_source, "beta")

        assert _agent_pack_read_root(workspace, "alpha:worker") == alpha.resolve()

    def test_the_root_is_the_pack_never_the_tree_that_holds_the_packs(self, pack_source, workspace):
        _write_pack(pack_source, "alpha")

        root = _agent_pack_read_root(workspace, "alpha:worker")

        assert root != pack_source.resolve()
        assert root.parent == pack_source.resolve()

    def test_a_workspace_local_bundle_gets_nothing(self, pack_source, workspace):
        bundle = workspace / ".artalized" / "nodes" / "local"
        bundle.mkdir(parents=True)
        (bundle / "context.md").write_text("instructions\n")

        assert _agent_pack_read_root(workspace, "local") is None

    def test_an_installed_pack_inside_the_workspace_gets_nothing(self, pack_source, workspace):
        _write_pack(workspace / ".artalized" / "packs-fetched", "gamma")

        assert _agent_pack_read_root(workspace, "gamma:worker") is None

    def test_an_inline_prompt_node_has_no_bundle_and_so_no_pack(self, pack_source, workspace):
        assert _agent_pack_read_root(workspace, None) is None


class TestAgentPolicy:
    def test_the_pack_root_is_read_only_in_the_policy(self, pack_source, workspace):
        alpha = _write_pack(pack_source, "alpha").resolve()

        policy = _agent_extension_policy(
            workspace_root=workspace,
            exec_cwd=workspace,
            ai_tool="claude",
            pipeline_id="test-pipe",
            readable_paths=(alpha,),
            run_id="test-run",
        )

        assert alpha in policy.readable_paths
        assert alpha not in policy.writable_paths
        assert not any(path.is_relative_to(alpha) for path in policy.writable_paths)

    def test_a_dispatched_pack_node_reads_its_own_pack_only(self, pack_source, workspace):
        alpha = _write_pack(pack_source, "alpha").resolve()
        beta = _write_pack(pack_source, "beta").resolve()

        _, policy = _dispatch(workspace, "alpha:worker")

        assert alpha in policy.readable_paths
        assert beta not in policy.readable_paths
        assert pack_source.resolve() not in policy.readable_paths
        assert alpha not in policy.writable_paths

    def test_a_dispatched_pack_node_learns_the_pack_root_from_its_environment(
        self, pack_source, workspace
    ):
        alpha = _write_pack(pack_source, "alpha").resolve()

        _, policy = _dispatch(workspace, "alpha:worker")

        assert policy.env[PACK_ROOT_ENV_VAR] == str(alpha)

    def test_a_workspace_local_node_gains_no_read_path_and_no_variable(
        self, pack_source, workspace
    ):
        _write_pack(pack_source, "alpha")
        bundle = workspace / ".artalized" / "nodes" / "local"
        bundle.mkdir(parents=True)
        (bundle / "context.md").write_text("instructions\n")
        _, baseline = _dispatch(workspace, None)

        _, policy = _dispatch(workspace, "local")

        assert policy.readable_paths == baseline.readable_paths
        assert PACK_ROOT_ENV_VAR not in policy.env


class TestAgentCommand:
    def test_a_pack_node_carries_add_dir_for_its_own_pack(self, pack_source, workspace):
        alpha = _write_pack(pack_source, "alpha").resolve()
        _write_pack(pack_source, "beta")

        argv, _ = _dispatch(workspace, "alpha:worker")

        assert argv.count("--add-dir") == 1
        assert argv[argv.index("--add-dir") + 1] == str(alpha)

    def test_the_pack_directory_is_denied_to_the_file_editing_tools(self, pack_source, workspace):
        alpha = _write_pack(pack_source, "alpha").resolve()

        argv, _ = _dispatch(workspace, "alpha:worker")

        rules = argv[argv.index("--disallowedTools") + 1].split(",")
        assert rules == [f"Write(/{alpha}/**)", f"Edit(/{alpha}/**)", f"NotebookEdit(/{alpha}/**)"]

    def test_a_workspace_local_node_carries_neither_flag(self, pack_source, workspace):
        _write_pack(pack_source, "alpha")
        bundle = workspace / ".artalized" / "nodes" / "local"
        bundle.mkdir(parents=True)
        (bundle / "context.md").write_text("instructions\n")

        argv, _ = _dispatch(workspace, "local")

        assert "--add-dir" not in argv
        assert "--disallowedTools" not in argv

    def test_an_inline_prompt_node_carries_neither_flag(self, pack_source, workspace):
        argv, _ = _dispatch(workspace, None)

        assert "--add-dir" not in argv
        assert "--disallowedTools" not in argv
