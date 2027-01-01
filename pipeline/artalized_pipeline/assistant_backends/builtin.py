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

"""Built-in stand-in backends: ``noop``, ``scripted`` and ``artalized-mock-agent``.

Runner-owned services (``_execute_mock_agent``, the scripted fixture helpers) are
looked up on the ``runner`` module at call time so tests that monkeypatch them
keep working.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from ..models import OutputDelivery
from ..node_support import parse_branch_key
from .base import (
    AgentInvocation,
    AgentRouterInvocation,
    AssistantBackend,
    BackendCapabilities,
)

NOOP_BACKEND_NAME = "noop"
SCRIPTED_BACKEND_NAME = "scripted"
MOCK_AGENT_BACKEND_NAME = "artalized-mock-agent"


class NoopBackend(AssistantBackend):
    """Runs nothing: empty agent output, first declared branch for agent_router."""

    name = NOOP_BACKEND_NAME
    capabilities = BackendCapabilities(
        records_sessions=False,
        requires_agent_directory=True,
        supports_session_control=False,
        execution="in_process",
    )

    def run_agent_node(self, inv: AgentInvocation) -> tuple[str, str | None]:
        return ("", None)

    def run_agent_router_node(self, inv: AgentRouterInvocation) -> str:
        return inv.branch_keys[0]


class ScriptedBackend(AssistantBackend):
    """In-process e2e stub driven by per-pipeline fixtures."""

    name = SCRIPTED_BACKEND_NAME
    capabilities = BackendCapabilities(
        records_sessions=False,
        requires_agent_directory=False,
        supports_session_control=False,
        execution="in_process",
    )

    def run_agent_node(self, inv: AgentInvocation) -> tuple[str, str | None]:
        from .. import runner

        scripted_output = runner._scripted_fixture(inv.pipeline_id).agent_output(inv.node.id)
        if inv.node.output_delivery == OutputDelivery.FINAL_MESSAGE:
            # REQ-PIPELINE-116: the outputs travel in the final message, so a
            # JSON-object fixture is returned as the structured block a real
            # agent would end with instead of being seeded as write_output rows.
            return (runner._scripted_final_message(scripted_output), None)
        runner._seed_scripted_agent_output(
            inv.node,
            scripted_output,
            inv.effective_variable_scope,
            inv.db_path,
            storage_key_override=inv.mcp_node_id,
        )
        return (scripted_output, None)

    def run_agent_router_node(self, inv: AgentRouterInvocation) -> str:
        from .. import runner

        return runner._scripted_fixture(inv.pipeline_id).agent_router_route(
            inv.node.id, inv.branch_keys
        )


class MockAgentBackend(AssistantBackend):
    """The ``artalized-mock-agent`` CLI: scripted, YAML-driven mock workflows."""

    name = MOCK_AGENT_BACKEND_NAME
    capabilities = BackendCapabilities(
        records_sessions=False,
        requires_agent_directory=False,
        supports_session_control=False,
        execution="subprocess",
    )

    def run_agent_node(self, inv: AgentInvocation) -> tuple[str, str | None]:
        from .. import runner

        return runner._execute_mock_agent(
            node=inv.node,
            pipeline_id=inv.pipeline_id,
            workspace_root=inv.exec_cwd,
            upstream_input=inv.upstream_input,
            node_run_id=inv.node_run_id,
            db_path=inv.db_path,
            streaming=inv.pipeline_config.streaming,
            run_id=inv.run_id,
            registry=inv.registry,
            variable_scope=inv.effective_variable_scope,
            mcp_node_id=inv.mcp_node_id,
            invocation_kind=inv.invocation_kind,
            named_inputs=inv.named_inputs,
        )

    def run_agent_router_node(self, inv: AgentRouterInvocation) -> str:
        from .. import runner

        output, _ = runner._execute_mock_agent(
            node=inv.node,
            pipeline_id=inv.pipeline_id,
            workspace_root=inv.exec_cwd,
            upstream_input=inv.upstream_input,
            node_run_id=inv.node_run_id,
            run_id=inv.run_id,
            db_path=inv.db_path,
            variable_scope=inv.effective_variable_scope,
            invocation_kind=inv.invocation_kind,
        )
        return parse_branch_key(output, inv.branch_keys)

    def validate_binding(self, config: Any, workspace_root: Path, errors: list[str]) -> None:
        from .. import engine
        from ..binding import (
            BindingValidationError,
            describe_missing_artifact,
            mock_workflow_exists,
            parse_pack_workflow,
        )

        for node in engine._contract_nodes(config):
            reference = node.skill
            if not reference:
                continue
            try:
                mock_marker, agent_name = parse_pack_workflow(reference)
            except BindingValidationError as exc:
                errors.append(str(exc))
                continue
            if mock_marker != "mock":
                # Mock agent only resolves ``mock:<name>`` references.
                errors.append(
                    f"binding contract '{node.contract}' resolves to "
                    f"'{reference}' but ai_tool 'artalized-mock-agent' requires "
                    f"'mock:<agent-name>' references"
                )
                continue
            if not mock_workflow_exists(workspace_root, agent_name, node.pack):
                errors.append(
                    f"binding contract '{node.contract}' resolves to "
                    f"'{reference}' but the mock agent file is missing: "
                    + describe_missing_artifact("mock-workflows", f"{agent_name}.yaml", node.pack)
                )
