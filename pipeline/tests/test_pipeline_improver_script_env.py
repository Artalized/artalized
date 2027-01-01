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

"""The improver's script nodes receive the real-run opt-ins and config dir (REQ-PLATFORM-074).

Sentinel values are set only inside each test's own environment; the real
operator opt-ins are never set or read here. The engine validates the two
opt-in names it owns, so their sentinels are the valid values that differ from
what an unset variable resolves to (``enforced`` sandbox, ``denied`` session).
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from artalized_pipeline.engine import load_pipeline_config
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.node_capabilities import NODE_CREDENTIAL_ALLOWLIST, NodeCapabilities
from artalized_pipeline.runner import execute_script_node
from artalized_pipeline.sandbox import sandbox_available

_REPO_ROOT = Path(__file__).resolve().parents[2]
_PIPELINE_PATH = _REPO_ROOT / "packs" / "artalized" / "pipelines" / "pipeline-improver.yaml"

_REAL_RUN_VARIABLES = (
    "ARTALIZED_SANDBOX",
    "ARTALIZED_SANDBOX_OAUTH_SESSION",
    "CLAUDE_CONFIG_DIR",
)
# The platform allowlist as it stood before this requirement added the three names.
_ALLOWLIST_BEFORE = (
    "GH_TOKEN",
    "GITHUB_TOKEN",
    "GIT_ASKPASS",
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "NO_PROXY",
    "SSH_AUTH_SOCK",
)
_MEASURING_NODES = ("baseline", "measure", "decide")

requires_sandbox = pytest.mark.skipif(
    not sandbox_available(),
    reason="host lacks a usable bubblewrap sandbox",
)


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    root = tmp_path / "workspace"
    root.mkdir()
    return root


@pytest.fixture
def clean_environment(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    for name in _REAL_RUN_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


def _improver_node_capabilities(node_id: str) -> NodeCapabilities:
    raw = yaml.safe_load(_PIPELINE_PATH.read_text(encoding="utf-8"))
    declared = raw["pipeline"]["nodes"][node_id]["capabilities"]
    # The executable grant is left out: it needs a regular (non-editable) engine
    # install, which says nothing about the environment this module covers.
    return NodeCapabilities(credentials=tuple(declared["credentials"]))


def _probe_node(node_id: str) -> PipelineNode:
    """A script node carrying the improver node's own declared capabilities."""
    names = " ".join(_REAL_RUN_VARIABLES)
    return PipelineNode(
        id=f"probe-{node_id}",
        type=NodeType.SCRIPT,
        script=f'for name in {names}; do eval "value=\\${{$name-absent}}"; echo "$name=[$value]"; done',
        capabilities=_improver_node_capabilities(node_id),
    )


class TestAllowlistAndDeclarations:
    def test_the_allowlist_gains_only_the_three_variables(self) -> None:
        # REQ-CLI-035 later added `ARTALIZED_SERVER_URL` for the supervision pipeline; it is not
        # one of the improver's three.
        added = set(NODE_CREDENTIAL_ALLOWLIST) - set(_ALLOWLIST_BEFORE) - {"ARTALIZED_SERVER_URL"}
        assert added == set(_REAL_RUN_VARIABLES)
        assert set(_ALLOWLIST_BEFORE) <= set(NODE_CREDENTIAL_ALLOWLIST)

    @pytest.mark.parametrize("node_id", _MEASURING_NODES)
    def test_the_measuring_nodes_declare_exactly_the_three_variables(self, node_id: str) -> None:
        declared = _improver_node_capabilities(node_id).credentials
        assert sorted(declared) == sorted(_REAL_RUN_VARIABLES)

    def test_the_pipeline_loads_with_the_declarations(self) -> None:
        config = load_pipeline_config(_PIPELINE_PATH)
        by_id = {node.id: node for node in config.nodes}
        for node_id in _MEASURING_NODES:
            assert set(by_id[node_id].capabilities.credentials) == set(_REAL_RUN_VARIABLES)

    def test_no_other_improver_node_declares_a_credential(self) -> None:
        config = load_pipeline_config(_PIPELINE_PATH)
        holders = {
            node.id
            for node in config.nodes
            if node.capabilities is not None and node.capabilities.credentials
        }
        assert holders == set(_MEASURING_NODES)


@requires_sandbox
class TestReachesTheScriptNode:
    """The path the engine worker takes for a script node, not only the allowlist function."""

    @pytest.mark.parametrize("node_id", _MEASURING_NODES)
    def test_set_values_reach_the_node_process(
        self, workspace: Path, clean_environment: pytest.MonkeyPatch, node_id: str
    ) -> None:
        clean_environment.setenv("ARTALIZED_SANDBOX", "enforced")
        clean_environment.setenv("ARTALIZED_SANDBOX_OAUTH_SESSION", "denied")
        clean_environment.setenv("CLAUDE_CONFIG_DIR", "/sentinel/claude-config")

        output = execute_script_node(_probe_node(node_id), workspace)

        assert "ARTALIZED_SANDBOX=[enforced]" in output
        assert "ARTALIZED_SANDBOX_OAUTH_SESSION=[denied]" in output
        assert "CLAUDE_CONFIG_DIR=[/sentinel/claude-config]" in output

    @pytest.mark.parametrize("node_id", _MEASURING_NODES)
    def test_unset_values_are_absent_from_the_node_process(
        self, workspace: Path, clean_environment: pytest.MonkeyPatch, node_id: str
    ) -> None:
        output = execute_script_node(_probe_node(node_id), workspace)

        for name in _REAL_RUN_VARIABLES:
            assert f"{name}=[absent]" in output

    def test_only_the_set_variable_is_passed(
        self, workspace: Path, clean_environment: pytest.MonkeyPatch
    ) -> None:
        clean_environment.setenv("CLAUDE_CONFIG_DIR", "/sentinel/claude-config")

        output = execute_script_node(_probe_node("measure"), workspace)

        assert "CLAUDE_CONFIG_DIR=[/sentinel/claude-config]" in output
        assert "ARTALIZED_SANDBOX=[absent]" in output
        assert "ARTALIZED_SANDBOX_OAUTH_SESSION=[absent]" in output

    def test_a_node_without_the_declaration_never_receives_them(
        self, workspace: Path, clean_environment: pytest.MonkeyPatch
    ) -> None:
        clean_environment.setenv("ARTALIZED_SANDBOX", "enforced")
        node = _probe_node("measure")
        node.capabilities = None

        output = execute_script_node(node, workspace)

        assert "ARTALIZED_SANDBOX=[absent]" in output
