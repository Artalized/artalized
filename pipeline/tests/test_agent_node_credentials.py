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

"""An ``agent`` node may declare ``capabilities.credentials`` and nothing else.

REQ-EXTENSION-110 D-3/D-4: a credential such as ``GH_TOKEN`` reaches an agent
execution only through the node's own declaration, conveyed through the same
``convey(..., load_capability_policy())`` intersection a ``script`` node uses.
It is never added to the enumerated ``_AGENT_CREDENTIAL_ENV_GRANTS`` injection,
so an agent node that declares nothing stays credential-free.
"""

import os
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from artalized_pipeline import runner
from artalized_pipeline.assistant_backends.base import AgentInvocation
from artalized_pipeline.assistant_backends.claude_code import (
    _AGENT_CREDENTIAL_ENV_GRANTS,
    ClaudeCodeBackend,
)
from artalized_pipeline.engine import _parse_node, _validate_node_capabilities
from artalized_pipeline.models import NodeType, PipelineConfig
from artalized_pipeline.node_capabilities import (
    NODE_CAPABILITY_CREDENTIALS_ENV_VAR,
    NodeCapabilities,
)

_FAKE_TOKEN = "fake-token-not-a-real-credential"


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    root = tmp_path / "workspace"
    root.mkdir()
    return root


def _node_errors(node_id: str, node_type: str, capabilities: dict) -> list[str]:
    raw: dict = {"type": node_type, "capabilities": capabilities}
    if node_type == "agent":
        raw["prompt"] = "do the work"
    elif node_type == "agent_router":
        raw.update({"prompt": "decide", "branches": {"a": "x"}})
    node = _parse_node(node_id, raw)
    errors: list[str] = []
    _validate_node_capabilities(node, errors)
    return errors


def _agent_policy(workspace: Path, capabilities: NodeCapabilities | None, **extra):
    return runner._agent_extension_policy(
        workspace_root=workspace,
        exec_cwd=workspace,
        ai_tool="claude",
        pipeline_id="test-pipeline",
        node_capabilities=capabilities,
        node_id="the-node",
        **extra,
        run_id="test-run",
    )


class TestValidator:
    def test_agent_may_declare_credentials(self):
        assert _node_errors("a", "agent", {"credentials": ["GH_TOKEN"]}) == []

    def test_agent_refuses_network(self):
        errors = _node_errors("a", "agent", {"network": True})

        assert len(errors) == 1
        assert "node 'a'" in errors[0]
        assert "'network' is already granted to every agent execution" in errors[0]

    def test_agent_refuses_executables(self):
        errors = _node_errors("a", "agent", {"executables": ["gh"]})

        assert len(errors) == 1
        assert "'executables' is script-only" in errors[0]

    def test_agent_refuses_each_disallowed_key_alongside_credentials(self):
        errors = _node_errors(
            "a", "agent", {"credentials": ["GH_TOKEN"], "network": True, "executables": ["gh"]}
        )

        assert len(errors) == 2

    @pytest.mark.parametrize("node_type", ["agent_router"])
    def test_other_ai_node_types_still_refuse_credentials(self, node_type):
        errors = _node_errors("n", node_type, {"credentials": ["GH_TOKEN"]})

        assert len(errors) == 1
        assert (
            "'capabilities' is only declarable on 'script' nodes "
            "(and, for 'credentials' and 'repositories' only, on 'agent' nodes)"
        ) in errors[0]
        assert "for 'credentials' only" not in errors[0]

    def test_a_credential_outside_the_allowlist_is_refused_at_parse(self):
        with pytest.raises(ValueError, match="not on the platform allowlist"):
            _node_errors("a", "agent", {"credentials": ["ROOT_PASSWORD"]})


class TestAgentPolicyEnvironment:
    def test_a_declared_credential_reaches_the_policy_env(self, workspace, monkeypatch):
        monkeypatch.setenv("GH_TOKEN", _FAKE_TOKEN)

        policy = _agent_policy(workspace, NodeCapabilities(credentials=("GH_TOKEN",)))

        assert policy.env["GH_TOKEN"] == _FAKE_TOKEN

    def test_an_agent_node_declaring_nothing_receives_no_gh_token(self, workspace, monkeypatch):
        monkeypatch.setenv("GH_TOKEN", _FAKE_TOKEN)

        policy = _agent_policy(workspace, None)

        assert "GH_TOKEN" not in policy.env

    def test_gh_token_is_not_part_of_the_enumerated_agent_grant(self):
        assert "GH_TOKEN" not in _AGENT_CREDENTIAL_ENV_GRANTS

    def test_operator_policy_narrows_an_agent_declaration(self, workspace, monkeypatch, capsys):
        monkeypatch.setenv("GH_TOKEN", _FAKE_TOKEN)
        monkeypatch.setenv(NODE_CAPABILITY_CREDENTIALS_ENV_VAR, "NO_PROXY")

        policy = _agent_policy(workspace, NodeCapabilities(credentials=("GH_TOKEN",)))

        assert "GH_TOKEN" not in policy.env
        warning = capsys.readouterr().err
        assert "node 'the-node'" in warning
        assert "credential GH_TOKEN (withheld by operator policy)" in warning

    def test_authentication_comes_from_the_env_var_not_a_path_shim(
        self, workspace, monkeypatch, tmp_path
    ):
        shim_dir = tmp_path / "shims"
        shim_dir.mkdir()
        (shim_dir / "gh").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        monkeypatch.setenv("GH_TOKEN", _FAKE_TOKEN)
        monkeypatch.setenv("PATH", f"{shim_dir}{os.pathsep}{os.environ['PATH']}")

        granted = _agent_policy(workspace, NodeCapabilities(credentials=("GH_TOKEN",)))
        ungranted = _agent_policy(workspace, None)

        for policy in (granted, ungranted):
            assert "gh" not in policy.executables
            assert str(shim_dir) not in policy.env.get("PATH", "")
        assert granted.executables == ungranted.executables


class TestAgentCallSite:
    def _run_and_capture_policy_arguments(self, workspace, node, monkeypatch) -> dict:
        captured: dict = {}

        class _Stop(Exception):
            pass

        def _spy(**kwargs):
            captured.update(kwargs)
            raise _Stop

        monkeypatch.setattr(runner, "_agent_extension_policy", _spy)
        invocation = AgentInvocation(
            node=node,
            pipeline_config=PipelineConfig(id="p", nodes=[node]),
            workspace_root=workspace,
            model_mapping={},
            pipeline_id="p",
            exec_cwd=workspace,
            effective_variable_scope="p",
            registry=MagicMock(),
        )
        with pytest.raises(_Stop):
            ClaudeCodeBackend().run_agent_node(invocation)
        return captured

    def test_the_agent_node_capabilities_reach_the_policy_builder(self, workspace, monkeypatch):
        node = _parse_node(
            "gh-agent",
            {
                "type": "agent",
                "prompt": "do the work",
                "capabilities": {"credentials": ["GH_TOKEN"]},
            },
        )

        captured = self._run_and_capture_policy_arguments(workspace, node, monkeypatch)

        assert captured["node_capabilities"] == NodeCapabilities(credentials=("GH_TOKEN",))
        assert captured["node_id"] == "gh-agent"

    def test_an_agent_node_declaring_nothing_passes_no_request(self, workspace, monkeypatch):
        node = _parse_node("plain-agent", {"type": "agent", "prompt": "do the work"})

        captured = self._run_and_capture_policy_arguments(workspace, node, monkeypatch)

        assert captured["node_capabilities"] is None


class TestFailedNodeDiagnosticSummary:
    @staticmethod
    def _summary_after_the_step(workspace: Path) -> tuple[str, ...]:
        _agent_policy(
            workspace, NodeCapabilities(credentials=("GH_TOKEN",)), node_run_id="node-run"
        )
        return runner.granted_capability_summary(
            NodeType.AGENT,
            workspace,
            None,
            "p",
            conveyed_credentials=runner.take_conveyed_credentials("node-run"),
        )

    def test_a_conveyed_agent_credential_is_listed(self, workspace, monkeypatch):
        monkeypatch.setenv("GH_TOKEN", _FAKE_TOKEN)

        assert self._summary_after_the_step(workspace) == ("network", "credential:GH_TOKEN")

    def test_a_withheld_credential_is_not_listed(self, workspace, monkeypatch):
        monkeypatch.setenv("GH_TOKEN", _FAKE_TOKEN)
        monkeypatch.setenv(NODE_CAPABILITY_CREDENTIALS_ENV_VAR, "NO_PROXY")

        assert self._summary_after_the_step(workspace) == ("network",)
