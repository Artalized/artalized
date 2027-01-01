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

"""Engine-controlled agent sessions: fork from a base, isolated environment, declared tools."""

from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.assistant_backends.claude_code import _isolation_requested
from artalized_pipeline.engine import (
    PipelineStartupError,
    _require_fork_base_session,
    load_pipeline_config,
    validate_pipeline_startup,
)
from artalized_pipeline.models import (
    AgentEnvironment,
    ContextMode,
    NodeType,
    PipelineConfig,
    PipelineNode,
)
from artalized_pipeline.runner import NodeExecutionError, _build_llm_command


def _pipeline(tmp_path: Path, nodes: dict, **pipeline_fields) -> Path:
    h.write_contract(tmp_path, "c.impl")
    h.write_model_mapping(tmp_path)
    return h.write_pipeline(tmp_path, h.minimal_pipeline(nodes, **pipeline_fields))


def _agent(**fields) -> dict:
    return {"type": "agent", "contract": "c.impl", **fields}


class TestForkParsing:
    def test_fork_with_a_named_base_is_parsed(self, tmp_path):
        path = _pipeline(
            tmp_path,
            {
                "base": _agent(),
                "forked": _agent(
                    context="fork",
                    base_session="base",
                    input={"upstream_output": "${nodes.base.output}"},
                ),
            },
        )

        forked = next(n for n in load_pipeline_config(path).nodes if n.id == "forked")

        assert forked.context == ContextMode.FORK
        assert forked.base_session == "base"

    def test_fork_is_refused_on_a_node_type_that_invokes_no_ai_tool(self, tmp_path):
        path = _pipeline(
            tmp_path, {"step": {"type": "script", "script": "run.sh", "context": "fork"}}
        )

        with pytest.raises(PipelineStartupError, match="'context: fork' is only valid"):
            load_pipeline_config(path)


class TestForkValidation:
    def test_forks_of_one_base_from_concurrent_branches_are_accepted(self, tmp_path):
        """Forking copies the base, so concurrent forks cannot race to extend it --
        unlike `shared`, whose concurrent use of one base stays refused."""
        path = _pipeline(
            tmp_path,
            {
                "base": _agent(),
                "spread": {
                    "type": "fan-out",
                    "items": ["one", "two"],
                    "input": {"upstream_output": "${nodes.base.output}"},
                },
                "branch": _agent(
                    context="fork",
                    base_session="base",
                    input={"upstream_output": "${nodes.spread.output}"},
                ),
            },
        )

        validate_pipeline_startup(tmp_path, path)

    def test_a_branch_fork_without_a_named_base_is_refused(self, tmp_path):
        """Its only upstream is the fan-out node, which records no session."""
        path = _pipeline(
            tmp_path,
            {
                "base": _agent(),
                "spread": {
                    "type": "fan-out",
                    "items": ["one", "two"],
                    "input": {"upstream_output": "${nodes.base.output}"},
                },
                "branch": _agent(
                    context="fork", input={"upstream_output": "${nodes.spread.output}"}
                ),
            },
        )

        with pytest.raises(PipelineStartupError, match="no upstream node records a session"):
            validate_pipeline_startup(tmp_path, path)

    def test_a_fork_with_no_upstream_and_no_base_is_refused(self, tmp_path):
        path = _pipeline(tmp_path, {"lonely": _agent(context="fork")})

        with pytest.raises(PipelineStartupError, match="has no base to fork"):
            validate_pipeline_startup(tmp_path, path)

    def test_a_fork_whose_base_is_not_upstream_is_refused(self, tmp_path):
        path = _pipeline(
            tmp_path,
            {
                "first": _agent(),
                "unrelated": _agent(),
                "forked": _agent(
                    context="fork",
                    base_session="unrelated",
                    input={"upstream_output": "${nodes.first.output}"},
                ),
            },
        )

        with pytest.raises(PipelineStartupError, match="is not an upstream ancestor"):
            validate_pipeline_startup(tmp_path, path)


class TestForkAtRunTime:
    def _fork_node(self) -> PipelineNode:
        return PipelineNode(
            id="forked", type=NodeType.AGENT, context=ContextMode.FORK, base_session="base"
        )

    def test_a_fork_whose_base_recorded_no_session_fails_naming_the_base(self):
        with pytest.raises(NodeExecutionError, match="'base' recorded no session"):
            _require_fork_base_session(self._fork_node(), "base", None, "claude")

    def test_a_fork_with_a_recorded_base_session_proceeds(self):
        _require_fork_base_session(self._fork_node(), "base", "session-123", "claude")

    def test_other_context_modes_never_require_a_base_session(self):
        for context in (ContextMode.FRESH, ContextMode.SHARED):
            _require_fork_base_session(
                PipelineNode(id="n", type=NodeType.AGENT, context=context), None, None, "claude"
            )

    def test_a_stand_in_ai_tool_records_no_session_so_a_fork_proceeds_without_one(self):
        """Mock, scripted and noop tools run no real session, so a stubbed run of a
        forking pipeline must still pass -- the missing id is expected there."""
        for ai_tool in ("artalized-mock-agent", "scripted", "noop"):
            _require_fork_base_session(self._fork_node(), "base", None, ai_tool)


class TestAgentEnvironmentParsing:
    def test_the_environment_defaults_to_isolated(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent()})

        config = load_pipeline_config(path)

        assert config.agent_environment == AgentEnvironment.ISOLATED
        assert config.agent_environment_declared is False

    def test_an_explicit_environment_is_recorded_as_declared(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent()}, agent_environment="isolated")

        assert load_pipeline_config(path).agent_environment_declared is True

    def test_an_ambient_environment_with_a_reason_is_parsed(self, tmp_path):
        path = _pipeline(
            tmp_path,
            {"step": _agent()},
            agent_environment="ambient",
            agent_environment_reason="  Dispatches a project subagent.  ",
        )

        config = load_pipeline_config(path)

        assert config.agent_environment == AgentEnvironment.AMBIENT
        assert config.agent_environment_reason == "Dispatches a project subagent."

    def test_an_ambient_environment_without_a_reason_is_refused_naming_the_pipeline(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent()}, agent_environment="ambient")

        with pytest.raises(
            PipelineStartupError,
            match="pipeline 'test-pipeline': 'agent_environment: ambient' requires an "
            "'agent_environment_reason'",
        ):
            load_pipeline_config(path)

    @pytest.mark.parametrize("reason", ["", "   ", 7])
    def test_an_ambient_environment_with_an_empty_reason_is_refused(self, tmp_path, reason):
        path = _pipeline(
            tmp_path,
            {"step": _agent()},
            agent_environment="ambient",
            agent_environment_reason=reason,
        )

        with pytest.raises(PipelineStartupError, match="must be a non-empty string"):
            load_pipeline_config(path)

    @pytest.mark.parametrize("environment_fields", [{}, {"agent_environment": "isolated"}])
    def test_a_reason_beside_an_isolated_or_undeclared_environment_is_refused(
        self, tmp_path, environment_fields
    ):
        path = _pipeline(
            tmp_path,
            {"step": _agent()},
            agent_environment_reason="Nothing to explain.",
            **environment_fields,
        )

        with pytest.raises(
            PipelineStartupError,
            match="'agent_environment_reason' is only valid alongside 'agent_environment: ambient'",
        ):
            load_pipeline_config(path)

    def test_an_isolated_environment_is_parsed(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent()}, agent_environment="isolated")

        assert load_pipeline_config(path).agent_environment == AgentEnvironment.ISOLATED

    def test_an_unknown_environment_is_refused(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent()}, agent_environment="sandboxed")

        with pytest.raises(PipelineStartupError, match="'agent_environment' must be one of"):
            load_pipeline_config(path)


class TestDeclaredToolsParsing:
    def test_a_tool_list_is_parsed(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent(tools=["Bash", "Read"])})

        assert load_pipeline_config(path).nodes[0].tools == ("Bash", "Read")

    def test_an_omitted_tool_list_keeps_the_default_set(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent()})

        assert load_pipeline_config(path).nodes[0].tools is None

    def test_tools_are_refused_on_a_node_type_that_invokes_no_ai_tool(self, tmp_path):
        path = _pipeline(
            tmp_path, {"step": {"type": "script", "script": "run.sh", "tools": ["Bash"]}}
        )

        with pytest.raises(PipelineStartupError, match="'tools' is only valid"):
            load_pipeline_config(path)

    def test_a_non_list_tool_declaration_is_refused(self, tmp_path):
        path = _pipeline(tmp_path, {"step": _agent(tools="Bash")})

        with pytest.raises(PipelineStartupError, match="must be a list of non-empty tool names"):
            load_pipeline_config(path)


class TestCommandFlags:
    def _command(self, **overrides) -> list[str]:
        arguments = {
            "ai_tool": "claude",
            "skill": None,
            "model_id": None,
            "context": ContextMode.FRESH,
            "additional_context": None,
            "predecessor_session_id": None,
            "mcp_config_path": Path("/tmp/mcp.json"),
            "inline_prompt": "do the work",
        }
        arguments.update(overrides)
        return _build_llm_command(**arguments)

    def test_a_fork_resumes_the_base_as_a_new_session(self):
        command = self._command(context=ContextMode.FORK, predecessor_session_id="base-session")

        resume_index = command.index("--resume")
        assert command[resume_index + 1] == "base-session"
        assert "--fork-session" in command

    def test_a_shared_node_continues_the_base_session_itself(self):
        command = self._command(context=ContextMode.SHARED, predecessor_session_id="base-session")

        assert "--resume" in command
        assert "--fork-session" not in command

    def test_a_fork_does_not_repeat_the_pipeline_context_its_base_already_holds(self):
        command = self._command(
            context=ContextMode.FORK,
            predecessor_session_id="base-session",
            pipeline_context="PIPELINE CONTEXT",
        )

        assert "PIPELINE CONTEXT" not in command[command.index("-p") + 1]

    def test_isolation_loads_no_settings_and_no_mcp_server_beyond_the_engines(self):
        command = self._command(isolate=True)

        setting_sources_index = command.index("--setting-sources")
        assert command[setting_sources_index + 1] == ""
        assert "--strict-mcp-config" in command

    def test_a_config_that_resolves_to_ambient_adds_no_isolation_flags(self):
        command = self._command()

        assert "--setting-sources" not in command
        assert "--strict-mcp-config" not in command

    def test_declared_tools_are_the_only_built_ins_and_are_pre_allowed(self):
        command = self._command(tools=("Bash", "Read"))

        assert command[command.index("--tools") + 1] == "Bash,Read"
        allowed = command[command.index("--allowedTools") + 1].split(",")
        assert {"Bash", "Read"} <= set(allowed)

    def test_isolation_on_an_ai_tool_without_equivalent_flags_is_refused(self):
        with pytest.raises(NodeExecutionError, match="only 'claude' does"):
            self._command(ai_tool="some-other-cli", isolate=True)


class TestTheIsolatedDefaultAtRunTime:
    """REQ-PIPELINE-117: isolation is the default, so stand-in tools must not be asked for it."""

    @staticmethod
    def _config(**fields) -> PipelineConfig:
        return PipelineConfig(id="p", nodes=[], **fields)

    def test_an_undeclared_environment_requests_isolation_on_a_session_control_tool(self):
        assert _isolation_requested(self._config(), supports_session_control=True) is True

    def test_an_undeclared_environment_requests_nothing_of_a_tool_without_session_control(self):
        assert _isolation_requested(self._config(), supports_session_control=False) is False

    def test_an_explicit_isolated_environment_is_requested_even_of_a_tool_that_cannot_isolate(self):
        config = self._config(agent_environment_declared=True)

        assert _isolation_requested(config, supports_session_control=False) is True

    def test_an_ambient_environment_never_requests_isolation(self):
        config = self._config(
            agent_environment=AgentEnvironment.AMBIENT,
            agent_environment_declared=True,
            agent_environment_reason="Needs a skill.",
        )

        assert _isolation_requested(config, supports_session_control=True) is False

    def test_an_undeclared_pipeline_on_a_real_tool_without_session_control_is_refused(
        self, tmp_path
    ):
        path = _real_tool_pipeline(tmp_path, "other-cli")

        with h.register_cli_double("other-cli"):
            with pytest.raises(
                PipelineStartupError,
                match="pipeline 'test-pipeline': ai_tool 'other-cli' cannot isolate agent nodes.*"
                "declare 'agent_environment: ambient' with an 'agent_environment_reason'",
            ):
                validate_pipeline_startup(tmp_path, path)

    def test_an_ambient_declaration_with_a_reason_starts_on_a_tool_without_session_control(
        self, tmp_path
    ):
        path = _real_tool_pipeline(
            tmp_path,
            "other-cli",
            agent_environment="ambient",
            agent_environment_reason="Its node runs a /skill slash command.",
        )

        with h.register_cli_double("other-cli"):
            validate_pipeline_startup(tmp_path, path)

    @pytest.mark.parametrize("ai_tool", ["noop", "scripted"])
    def test_an_undeclared_pipeline_starts_on_a_stand_in_tool(self, tmp_path, ai_tool):
        path = _real_tool_pipeline(tmp_path, ai_tool)

        validate_pipeline_startup(tmp_path, path)

    def test_an_undeclared_pipeline_starts_on_the_claude_tool(self, tmp_path):
        path = _real_tool_pipeline(tmp_path, "claude")

        validate_pipeline_startup(tmp_path, path)


def _real_tool_pipeline(workspace: Path, ai_tool: str, **pipeline_fields) -> Path:
    h.write_contract(workspace, "c.impl")
    h.write_model_mapping(workspace)
    h.write_binding(workspace, "test-pipeline", "default", {"c.impl": "c.impl"}, ai_tool=ai_tool)
    return h.write_pipeline(workspace, h.minimal_pipeline({"step": _agent()}, **pipeline_fields))
