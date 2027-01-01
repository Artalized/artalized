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

import asyncio
import inspect
import json
import sqlite3
import sys
import time
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from artalized_pipeline import runner as _runner
from artalized_pipeline.assistant_backends import claude_code
from artalized_pipeline.engine import load_pipeline_config
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.models import (
    ContextMode,
    NodeType,
    PipelineConfig,
    PipelineNode,
    ScriptOutputsConfig,
    WatchCondition,
    WatchNodeConfig,
)
from artalized_pipeline.node_support import (
    build_agent_router_prompt,
    compose_agent_router_prompt,
    parse_branch_key,
)
from artalized_pipeline.output_schema import OutputField
from artalized_pipeline.pack_resolution import PACK_SOURCE_ENV_VAR, pack_address
from artalized_pipeline.runner import (
    _MAX_INTERPOLATED_PROMPT_CHARS,
    EMPTY_INTERPOLATED_VALUE_TEXT,
    HUMAN_WAIT_MCP_TIMEOUT_MS,
    InterpolatedInputTooLargeError,
    NodeExecutionError,
    ScriptedFixture,
    _build_io_manifest,
    _build_llm_command,
    _ChunkSink,
    _evaluate_jsonpath,
    _execute_mock_agent,
    _extract_session_id,
    _extract_stream_json_session_id,
    _handle_dialog_pause,
    _load_node_bundle_context,
    _match_output_file,
    _match_return_code,
    _match_stdout,
    _monitor_dialog_dir,
    _node_tmp_dir,
    _record_node_run_pid,
    _render_stream_json_event,
    _stream_agent_json,
    _wait_for_condition,
    build_mcp_config,
    clear_scripted_fixture,
    execute_agent_node,
    execute_agent_router_node,
    execute_node,
    execute_script_node,
    execute_watch_node,
    register_scripted_fixture,
    resolve_interpolated_inputs,
    write_mcp_config_file,
)
from artalized_pipeline.sandbox import SandboxPolicy
from artalized_pipeline.state import SQLiteStateStore
from artalized_pipeline.stream import OutputChunk, StreamRegistry
from artalized_pipeline.when_expr import parse_when_expression
from tests._helpers import patched_agent_spawn
from tests.e2e.harness import ScriptedHitlResolver

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_config(ai_tool: str = "claude") -> PipelineConfig:
    return PipelineConfig(id="test-pipe", ai_tool=ai_tool, nodes=[])


def _write_contract_json(workspace_root: Path, name: str, body: dict | None = None) -> Path:
    """Write a minimal contract JSON file so `load_contract` resolves it.

    REQ-PIPELINE-061: `execute_agent_node` now resolves a contract-based
    node's declared output keys via `load_contract` (mirroring
    `engine._resolve_node_output_schema`) to build the AC-002 write_output
    directive, so any test that drives a contract-based agent node through
    `execute_agent_node` needs a real contract file on disk.
    """
    contracts_dir = workspace_root / ".artalized" / "contracts"
    contracts_dir.mkdir(parents=True, exist_ok=True)
    contract_path = contracts_dir / f"{name}.json"
    contract_path.write_text(json.dumps(body if body is not None else {"name": name}))
    return contract_path


def _make_workflow_node(
    node_id: str = "analyze",
    skill: str = "acme.review",
    model: str | None = None,
    context: ContextMode = ContextMode.FRESH,
    additional_context: str | None = None,
    pack: str | None = None,
    contract: str | None = None,
    input_map: dict[str, str] | None = None,
) -> PipelineNode:
    return PipelineNode(
        id=node_id,
        type=NodeType.AGENT,
        skill=skill,
        model=model,
        context=context,
        additional_context=additional_context,
        pack=pack,
        contract=contract,
        input_map=input_map or {},
    )


def _mock_run(returncode: int = 0, stdout: str = "", stderr: str = "") -> MagicMock:
    result = MagicMock()
    result.returncode = returncode
    result.stdout = stdout
    result.stderr = stderr
    return result


def _mock_async_proc(
    returncode: int = 0,
    stdout_lines: list[str] | None = None,
    stderr_lines: list[str] | None = None,
) -> MagicMock:
    """Build a mock asyncio subprocess process for execute_script_node tests.

    Each entry in stdout_lines / stderr_lines is yielded as a bytes line by
    the mock readline coroutine, followed by a b"" sentinel to signal EOF.
    """
    stdout_bytes = [ln.encode() for ln in (stdout_lines or [])] + [b""]
    stderr_bytes = [ln.encode() for ln in (stderr_lines or [])] + [b""]

    stdout_iter = iter(stdout_bytes)
    stderr_iter = iter(stderr_bytes)

    async def _stdout_readline() -> bytes:
        return next(stdout_iter, b"")

    async def _stderr_readline() -> bytes:
        return next(stderr_iter, b"")

    proc = MagicMock()
    proc.returncode = returncode
    proc.stdout = MagicMock()
    proc.stdout.readline = _stdout_readline
    proc.stderr = MagicMock()
    proc.stderr.readline = _stderr_readline
    proc.wait = AsyncMock(return_value=returncode)
    return proc


def _patch_agent_spawn(returncode: int = 0, stdout: str = "", stderr: str = ""):
    """Patch the sandbox spawn an agent node's stream-json parser runs through.

    Every agent invocation is parsed by the one stream parser, so an agent test
    supplies the tool's stdout as lines on a mock process; ``call_args[0][0]``
    of the patch is the argv the engine built.
    """
    proc = _mock_async_proc(
        returncode=returncode,
        stdout_lines=stdout.splitlines(keepends=True),
        stderr_lines=stderr.splitlines(keepends=True),
    )
    proc.pid = None
    return patch(
        "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
    )


# ---------------------------------------------------------------------------
# TC-006: MCP Server Auto-Wiring (AC-005)
# ---------------------------------------------------------------------------


class TestBuildMcpConfig:
    def test_structure_matches_claude_code_schema(self):
        config = build_mcp_config("run-123", "analyze-uuid", "/tmp/state.db")

        assert "mcpServers" in config
        server = config["mcpServers"]["artalized"]
        assert "command" in server
        assert "args" in server
        assert "env" in server

    def test_env_vars_carry_run_id_node_id_db_path_and_variable_scope(self):
        """REQ-PIPELINE-033 AC-001/AC-002: the spawn's entire node-identifying
        contract is exactly these env vars."""
        config = build_mcp_config("run-abc", "node-uuid-1", "/tmp/state.db")

        env = config["mcpServers"]["artalized"]["env"]
        assert env == {
            "ARTALIZED_RUN_ID": "run-abc",
            "ARTALIZED_NODE_ID": "node-uuid-1",
            "ARTALIZED_DB_PATH": "/tmp/state.db",
            "ARTALIZED_VARIABLE_SCOPE": "run-abc",
        }

    def test_variable_scope_defaults_to_run_id(self):
        """A top-level run's variable scope IS its run id, so an unscoped
        caller must still get a usable ARTALIZED_VARIABLE_SCOPE."""
        config = build_mcp_config("run-abc", "node-1", "/tmp/state.db")
        env = config["mcpServers"]["artalized"]["env"]
        assert env["ARTALIZED_VARIABLE_SCOPE"] == env["ARTALIZED_RUN_ID"]

    def test_explicit_variable_scope_does_not_change_the_run_id(self):
        """bug-006: a sub-run namespaces `run_variables` per invocation while
        keeping the parent's real run id -- the two must not be collapsed, or
        the MCP writes where the engine does not read (and `node_runs` lookups
        by run id break)."""
        config = build_mcp_config(
            "run-abc",
            "node-1",
            "/tmp/state.db",
            variable_scope="run-abc/sub",
        )
        env = config["mcpServers"]["artalized"]["env"]
        assert env["ARTALIZED_RUN_ID"] == "run-abc"
        assert env["ARTALIZED_VARIABLE_SCOPE"] == "run-abc/sub"

    def test_no_identity_bearing_args(self):
        """AC-002: no other env var or CLI argument identifies the node --
        the args list carries no --pipeline-id/--node-id/--node-run-id/
        --db-path, only the non-identity --interactive mode flag."""
        config = build_mcp_config("run-1", "node-1", "/tmp/state.db", interactive=True)
        args = config["mcpServers"]["artalized"]["args"]
        assert args == ["--interactive"]

    def test_different_nodes_produce_different_configs(self):
        config_a = build_mcp_config("run-1", "node-a", "/tmp/state.db")
        config_b = build_mcp_config("run-1", "node-b", "/tmp/state.db")

        assert config_a != config_b

    def test_interactive_flag_absent_by_default(self):
        config = build_mcp_config("run-1", "node-1", "/tmp/state.db")
        assert "--interactive" not in config["mcpServers"]["artalized"]["args"]

    def test_interactive_flag_added_when_true(self):
        config = build_mcp_config("run-1", "node-1", "/tmp/state.db", interactive=True)
        assert "--interactive" in config["mcpServers"]["artalized"]["args"]

    def test_non_interactive_does_not_add_flag(self):
        config = build_mcp_config("run-1", "node-1", "/tmp/state.db", interactive=False)
        assert "--interactive" not in config["mcpServers"]["artalized"]["args"]

    def test_db_path_defaults_when_not_provided(self):
        # ARTALIZED_DB_PATH must always be set (AC-001); a caller that never
        # tracks an explicit path still gets a working spawn via the same
        # default server/artalized_server/mcp.py falls back to.
        config = build_mcp_config("run-1", "node-1", None)
        env = config["mcpServers"]["artalized"]["env"]
        assert env["ARTALIZED_DB_PATH"].endswith(".artalized/state.db")


class TestBuildMcpConfigInteractive:
    def test_interactive_flag_adds_interactive_arg(self):
        config = build_mcp_config("pipe-1", "ask", interactive=True)
        args = config["mcpServers"]["artalized"]["args"]
        assert "--interactive" in args

    def test_a_human_wait_outlasts_the_ai_tools_idle_limit(self):
        config = build_mcp_config("pipe-1", "ask", interactive=True)

        assert config["mcpServers"]["artalized"]["timeout"] == HUMAN_WAIT_MCP_TIMEOUT_MS

    def test_non_interactive_omits_interactive_arg(self):
        config = build_mcp_config("pipe-1", "ask", interactive=False)
        args = config["mcpServers"]["artalized"]["args"]
        assert "--interactive" not in args


class TestWriteMcpConfigFile:
    def test_file_written_and_readable(self, tmp_path):
        config = build_mcp_config(
            "pipe-1", "step", interactive=True, extra_servers={"jira": {"command": "jira-mcp"}}
        )
        path = write_mcp_config_file(config, tmp_path, Path("/run/tools.sock"))

        servers = json.loads(path.read_text())["mcpServers"]
        assert servers["jira"] == {"command": "jira-mcp"}
        assert servers["artalized"]["command"] == sys.executable
        assert servers["artalized"]["args"][-1] == "/run/tools.sock"
        assert servers["artalized"]["timeout"] == HUMAN_WAIT_MCP_TIMEOUT_MS

    def test_the_step_learns_nothing_about_the_database(self, tmp_path):
        config = build_mcp_config("pipe-1", "step", tmp_path / "private" / "state.db")
        path = write_mcp_config_file(config, tmp_path, Path("/run/tools.sock"))

        assert "state.db" not in path.read_text()
        assert "env" not in json.loads(path.read_text())["mcpServers"]["artalized"]


class TestNodeTmpDir:
    """REQ-PIPELINE-033 AC-006: per-invocation tmp dir lifecycle."""

    def test_creates_and_removes_directory_on_success(self):
        captured_dir = None
        with _node_tmp_dir("run-1", "node-1") as tmp_dir:
            captured_dir = tmp_dir
            assert tmp_dir.is_dir()
            assert tmp_dir == _runner.run_scratch_root() / "run-1" / "node-1"

        assert not captured_dir.exists()

    def test_removes_directory_even_when_body_raises(self):
        captured_dir = None
        with pytest.raises(NodeExecutionError):
            with _node_tmp_dir("run-2", "node-2") as tmp_dir:
                captured_dir = tmp_dir
                assert tmp_dir.is_dir()
                raise NodeExecutionError("boom")

        assert not captured_dir.exists()

    def test_cleanup_failure_is_logged_not_raised(self, capsys):
        """A cleanup OSError must not mask the body's real outcome (AC-006:
        'cleanup failure is logged but does not affect run status')."""
        with patch("artalized_pipeline.runner.shutil.rmtree", side_effect=OSError("disk gone")):
            with _node_tmp_dir("run-3", "node-3") as tmp_dir:
                result = "node succeeded"

        assert result == "node succeeded"
        captured = capsys.readouterr()
        assert "failed to clean up MCP tmp dir" in captured.err

        # Manual cleanup since the patched rmtree didn't actually remove it.
        import shutil as _shutil

        _shutil.rmtree(tmp_dir, ignore_errors=True)


# ---------------------------------------------------------------------------
# TC-007: Logical Model Name Resolution (AC-006)
# ---------------------------------------------------------------------------


class TestBuildLlmCommand:
    def test_basic_command_structure(self, tmp_path):
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
        )

        assert cmd[0] == "claude"
        assert "--mcp-config" in cmd
        assert str(mcp_path) in cmd

    def test_model_flag_included_when_provided(self, tmp_path):
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="s.r",
            model_id="claude-sonnet-5-5",
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
        )

        assert "--model" in cmd
        assert "claude-sonnet-5-5" in cmd

    def test_no_model_flag_when_model_id_absent(self, tmp_path):
        # AC-004: a node with no resolved model passes no --model override, so
        # the AI tool falls back to its own default model.
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="s.r",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
        )

        assert "--model" not in cmd

    def test_resume_flag_for_shared_context_with_session_id(self, tmp_path):
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="s.impl",
            model_id=None,
            context=ContextMode.SHARED,
            additional_context=None,
            predecessor_session_id="sess-abc",
            mcp_config_path=mcp_path,
        )

        assert "--resume" in cmd
        assert "sess-abc" in cmd

    def test_no_resume_for_fresh_context(self, tmp_path):
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="s.r",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id="sess-old",
            mcp_config_path=mcp_path,
        )

        assert "--resume" not in cmd

    def test_skill_and_context_in_prompt(self, tmp_path):
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context="Focus on security",
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
        )

        assert "-p" in cmd
        prompt_idx = cmd.index("-p") + 1
        prompt = cmd[prompt_idx]
        assert "/acme.review" in prompt
        assert "Focus on security" in prompt

    def test_qualified_skill_strips_pack_prefix_for_slash_command(self, tmp_path):
        # A qualified `<pack>:<node>` reference addresses the contract's
        # namespace; the slash command invokes the bare node name because
        # the workflow file lives at `.claude/workflows/<node>.md`.
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme:implement",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
        )

        prompt_idx = cmd.index("-p") + 1
        prompt = cmd[prompt_idx]
        assert "/implement" in prompt
        assert "acme:implement" not in prompt
        assert ":" not in prompt.split("/", 1)[1].split()[0]

    def test_interactive_directive_appended_when_interactive(self, tmp_path):
        # REQ-PIPELINE-048 AC-005: interactive agent prompt carries the dialogue
        # guidance. REQ-PIPELINE-115 AC-004: the exact-id advertisement is gone;
        # the tool is made callable by the MCP config, not by this prompt.
        from artalized_pipeline.runner import _INTERACTIVE_AGENT_DIRECTIVE

        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.guide",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context="Greet the user",
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            interactive=True,
        )

        prompt = cmd[cmd.index("-p") + 1]
        assert _INTERACTIVE_AGENT_DIRECTIVE in prompt
        assert "mcp__artalized__" not in prompt
        assert "Greet the user" in prompt

    def test_non_interactive_prompt_has_no_directive(self, tmp_path):
        # REQ-PIPELINE-048 AC-005: a non-interactive agent node is unchanged.
        # REQ-PIPELINE-061 AC-004: no interactive-tool advertisement is emitted
        # for a non-interactive node.
        from artalized_pipeline.runner import _INTERACTIVE_AGENT_DIRECTIVE

        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        baseline = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context="Focus on security",
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
        )
        explicit_off = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context="Focus on security",
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            interactive=False,
        )

        assert baseline == explicit_off
        prompt = baseline[baseline.index("-p") + 1]
        assert _INTERACTIVE_AGENT_DIRECTIVE not in prompt
        assert "mcp__artalized__human_input" not in prompt

    def test_declared_outputs_are_briefed_once_by_the_io_manifest(self, tmp_path):
        # REQ-PIPELINE-118 AC-004: the I/O manifest's Outputs section already
        # tells the node to write every declared key, so the engine adds no
        # second output directive to the prompt. Driven through the real run
        # path so the test fails if any block restating the obligation returns.
        node = PipelineNode(
            id="decide",
            type=NodeType.AGENT,
            prompt="Decide.",
            output_schema={
                "decision": OutputField(type="string"),
                "summary": OutputField(type="string"),
            },
        )

        with _patch_agent_spawn(stdout="") as mock:
            execute_agent_node(node, _make_config(), tmp_path, {}, "pipe-1")

        prompt = _prompt_from(mock.call_args[0][0])
        assert "`decision`" in prompt
        assert "`summary`" in prompt
        assert "Write every key below in ONE `write_output` call" in prompt
        assert "declared output key(s)" not in prompt
        assert "output-writing tool" not in prompt

    def test_build_command_has_no_output_directive_parameter(self):
        # REQ-PIPELINE-118 AC-004: removed outright, not kept behind a flag.
        assert "output_keys" not in inspect.signature(_build_llm_command).parameters
        assert not hasattr(claude_code, "_output_tool_directive")

    def test_no_output_block_absent_when_no_outputs_declared(self, tmp_path):
        # REQ-PIPELINE-061 AC-003: a node with no declared output keys never
        # advertises write_output -- it stays deferred, no schema tokens spent.
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
        )

        prompt = cmd[cmd.index("-p") + 1]
        assert "mcp__artalized__write_output" not in prompt

    def test_engine_mcp_tools_pre_allowed(self, tmp_path):
        # bug-008: -p mode denies un-allowed MCP tools without any approval
        # prompt and Artalized has no permission UI, so every built command
        # must pre-allow the engine-shipped artalized MCP server's tools.
        from artalized_pipeline.runner import _ENGINE_MCP_ALLOWED_TOOLS

        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
        )

        assert "--allowedTools" in cmd
        assert cmd[cmd.index("--allowedTools") + 1] == _ENGINE_MCP_ALLOWED_TOOLS
        assert _ENGINE_MCP_ALLOWED_TOOLS == "mcp__artalized"

    def test_engine_mcp_tools_pre_allowed_when_interactive(self, tmp_path):
        # bug-008: the interactive directive demands the human_input tool, so
        # the same command must grant it — the server-level rule covers
        # mcp__artalized__human_input along with all other engine tools.
        from artalized_pipeline.runner import _ENGINE_MCP_ALLOWED_TOOLS

        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.guide",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            interactive=True,
        )

        assert "--allowedTools" in cmd
        assert cmd[cmd.index("--allowedTools") + 1] == _ENGINE_MCP_ALLOWED_TOOLS


# ---------------------------------------------------------------------------
# TC-008: Node Context Modes (AC-007)
# ---------------------------------------------------------------------------


class TestContextModeInExecution:
    def test_fresh_context_does_not_pass_resume(self, tmp_path):
        node = PipelineNode(
            id="step",
            type=NodeType.AGENT,
            skill="s.r",
            context=ContextMode.FRESH,
        )
        config = _make_config()

        with _patch_agent_spawn(stdout="") as mock_run:
            execute_agent_node(
                node, config, tmp_path, {}, "pipe-1", predecessor_session_id="sess-old"
            )

        cmd_used = mock_run.call_args[0][0]
        assert "--resume" not in cmd_used

    def test_shared_context_passes_predecessor_session(self, tmp_path):
        node = PipelineNode(
            id="step",
            type=NodeType.AGENT,
            skill="s.impl",
            context=ContextMode.SHARED,
        )
        config = _make_config()

        with _patch_agent_spawn(stdout="") as mock_run:
            execute_agent_node(
                node, config, tmp_path, {}, "pipe-1", predecessor_session_id="sess-xyz"
            )

        cmd_used = mock_run.call_args[0][0]
        assert "--resume" in cmd_used
        assert "sess-xyz" in cmd_used


# ---------------------------------------------------------------------------
# TC-003 / TC-004 / TC-005: Node Executors
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# TC-001: script node uses asyncio subprocess (AC-001)
# ---------------------------------------------------------------------------


class TestExecuteScriptNode:
    def test_successful_script_returns_combined_output(self, tmp_path):
        node = PipelineNode(id="build", type=NodeType.SCRIPT, script="echo hello")
        proc = _mock_async_proc(stdout_lines=["hello\n"])

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            output = execute_script_node(node, tmp_path)

        assert "hello" in output

    def test_subprocess_run_is_not_called(self, tmp_path):
        node = PipelineNode(id="build", type=NodeType.SCRIPT, script="echo ok")
        proc = _mock_async_proc(stdout_lines=["ok\n"])

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            with patch("artalized_pipeline.runner.run_extension") as mock_sync:
                execute_script_node(node, tmp_path)

        mock_sync.assert_not_called()

    def test_invocation_uses_bin_sh_dash_c(self, tmp_path):
        node = PipelineNode(id="build", type=NodeType.SCRIPT, script="echo hello")
        proc = _mock_async_proc(stdout_lines=["hello\n"])

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ) as mock_exec:
            execute_script_node(node, tmp_path)

        argv = mock_exec.call_args[0][0]
        assert argv == ["/bin/sh", "-c", "echo hello"]

    def test_upstream_input_piped_to_script_stdin(self, tmp_path):
        # REQ-SERVER-016 follow-on: script nodes receive the upstream output
        # via stdin so demo scripts can read it (`sys.stdin.read()`) without
        # any CLI-arg ceremony. This is the same model HITL nodes use, just
        # via stdin rather than file paths.
        node = PipelineNode(id="build", type=NodeType.SCRIPT, script="cat")
        proc = _mock_async_proc(stdout_lines=["upstream payload\n"])
        proc.stdin.drain = AsyncMock()

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            execute_script_node(node, tmp_path, upstream_input="upstream payload")

        proc.stdin.write.assert_called_once_with(b"upstream payload")
        proc.stdin.drain.assert_awaited_once()
        proc.stdin.close.assert_called_once()

    def test_no_upstream_input_still_closes_stdin(self, tmp_path):
        # Scripts that ignore stdin must still see EOF; the executor closes
        # stdin even when no upstream data was provided (e.g. first node
        # after a start, or shell-literal commands like `echo hello`).
        node = PipelineNode(id="build", type=NodeType.SCRIPT, script="echo hi")
        proc = _mock_async_proc(stdout_lines=["hi\n"])
        proc.stdin.drain = AsyncMock()

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            execute_script_node(node, tmp_path, upstream_input=None)

        proc.stdin.write.assert_not_called()
        proc.stdin.drain.assert_not_awaited()
        proc.stdin.close.assert_called_once()

    def test_stderr_included_in_combined_output(self, tmp_path):
        node = PipelineNode(id="build", type=NodeType.SCRIPT, script="cmd")
        proc = _mock_async_proc(stdout_lines=["out\n"], stderr_lines=["err\n"])

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            output = execute_script_node(node, tmp_path)

        assert "out" in output
        assert "err" in output

    def test_nonzero_exit_raises(self, tmp_path):
        node = PipelineNode(id="build", type=NodeType.SCRIPT, script="exit 1")
        proc = _mock_async_proc(returncode=1, stderr_lines=["error\n"])

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            with pytest.raises(NodeExecutionError) as exc_info:
                execute_script_node(node, tmp_path)

        assert "build" in str(exc_info.value)
        assert "code 1" in str(exc_info.value)

    def test_workspace_root_passed_as_cwd(self, tmp_path):
        node = PipelineNode(id="build", type=NodeType.SCRIPT, script="pwd")
        proc = _mock_async_proc()

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ) as mock_exec:
            execute_script_node(node, tmp_path)

        policy = mock_exec.call_args[0][1]
        assert policy.exec_cwd == tmp_path.resolve()


class TestExecuteScriptNodeAdditionalContext:
    """Deliver a script node's resolved additional_context to the subprocess via
    the ``ARTALIZED_ADDITIONAL_CONTEXT`` env var (REQ-PIPELINE-049).

    Resolution happens upstream in the engine, so ``node.additional_context`` is
    already the concrete value at this layer; these tests assert the delivery
    channel itself. Real subprocesses are used where the assertion is about what
    the script actually observes; a mocked subprocess is used to assert the env
    map handed to ``create_subprocess_exec`` precisely.
    """

    def test_additional_context_delivered_via_env_var(self, tmp_path):
        # AC-001: a literal additional_context reaches the executed subprocess.
        node = PipelineNode(
            id="ctx",
            type=NodeType.SCRIPT,
            script='printf "%s" "$ARTALIZED_ADDITIONAL_CONTEXT"',
            additional_context="literal-ctx-payload",
        )

        output = execute_script_node(node, tmp_path)

        assert output == "literal-ctx-payload"

    def test_upstream_input_and_additional_context_both_available(self, tmp_path):
        # AC-003: stdin stays reserved for upstream_input; additional_context is
        # delivered on its own channel. Both are readable in the same run without
        # either clobbering the other.
        node = PipelineNode(
            id="ctx",
            type=NodeType.SCRIPT,
            script='printf "stdin=%s|ctx=%s" "$(cat)" "$ARTALIZED_ADDITIONAL_CONTEXT"',
            additional_context="the-context",
        )

        output = execute_script_node(node, tmp_path, upstream_input="the-stdin")

        assert output == "stdin=the-stdin|ctx=the-context"

    def test_no_additional_context_env_var_absent_in_subprocess(self, tmp_path, monkeypatch):
        # AC-001: when the field is absent the variable is never injected, so the
        # script observes it as unset (execution byte-for-byte unchanged).
        monkeypatch.delenv("ARTALIZED_ADDITIONAL_CONTEXT", raising=False)
        node = PipelineNode(
            id="plain",
            type=NodeType.SCRIPT,
            script='printf "%s" "${ARTALIZED_ADDITIONAL_CONTEXT-UNSET}"',
        )

        output = execute_script_node(node, tmp_path)

        assert output == "UNSET"

    def test_additional_context_passed_in_subprocess_env(self, tmp_path):
        # Precise wiring: the resolved value is placed on the subprocess env map
        # under the documented key.
        node = PipelineNode(
            id="ctx",
            type=NodeType.SCRIPT,
            script="echo x",
            additional_context="resolved-value",
        )
        proc = _mock_async_proc(stdout_lines=["x\n"])

        with patch(
            "artalized_pipeline.runner.spawn_extension",
            new_callable=AsyncMock,
            return_value=proc,
        ) as mock_exec:
            execute_script_node(node, tmp_path)

        policy = mock_exec.call_args[0][1]
        assert policy.env["ARTALIZED_ADDITIONAL_CONTEXT"] == "resolved-value"

    def test_absent_additional_context_leaves_env_uninjected(self, tmp_path):
        # A plain script declares no additional_context, so the engine injects
        # nothing on its behalf: the policy carries only the variables set
        # unconditionally for every script node -- the REQ-PIPELINE-034
        # AC-001 invocation channels (ARTALIZED_INPUT_FILE /
        # ARTALIZED_OUTPUT_FILE), the workspace root anchor (bug-022) and
        # run/node identity, so extension code can scope per-run state
        # without inventing its own key, and the resolved config root (REQ-CLI-025) -- and the script sees the sandbox
        # baseline otherwise.
        node = PipelineNode(id="plain", type=NodeType.SCRIPT, script="echo x")
        proc = _mock_async_proc(stdout_lines=["x\n"])

        with patch(
            "artalized_pipeline.runner.spawn_extension",
            new_callable=AsyncMock,
            return_value=proc,
        ) as mock_exec:
            execute_script_node(node, tmp_path)

        policy = mock_exec.call_args[0][1]
        assert "ARTALIZED_ADDITIONAL_CONTEXT" not in policy.env
        assert policy.env["ARTALIZED_WORKSPACE_ROOT"] == str(tmp_path.resolve())
        assert policy.env["ARTALIZED_NODE_ID"] == "plain"
        # A run id is generated when the caller supplies none, so assert it is
        # present and non-empty rather than pinning the value.
        assert policy.env["ARTALIZED_RUN_ID"]
        # An ungranted node also receives the git-signing refusal shim through
        # the GIT_CONFIG_* channel (REQ-SECURITY-011); those keys are expected
        # and everything else must stay within the unconditional set.
        git_config_keys = {
            key
            for key in policy.env
            if key == "GIT_CONFIG_COUNT" or key.startswith(("GIT_CONFIG_KEY_", "GIT_CONFIG_VALUE_"))
        }
        assert set(policy.env) - git_config_keys == {
            "ARTALIZED_INPUT_FILE",
            "ARTALIZED_OUTPUT_FILE",
            "ARTALIZED_WORKSPACE_ROOT",
            "ARTALIZED_RUN_ID",
            "ARTALIZED_NODE_ID",
            "ARTALIZED_RETRY_BUDGET_RUN_ID",
            "ARTALIZED_CONFIG_ROOT",
        }, "a plain script must receive nothing beyond the unconditional set and the signing shim"


# ---------------------------------------------------------------------------
# TC-002: output chunks tagged with run_id and node_run_id (AC-002)
# ---------------------------------------------------------------------------


class TestExecuteScriptNodeStreaming:
    def test_chunks_emitted_to_registry(self, tmp_path):
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="cmd")
        proc = _mock_async_proc(stdout_lines=["line1\n", "line2\n"])
        registry = StreamRegistry()
        received: list[OutputChunk] = []
        registry.subscribe("run-1", "node-1", received.append)

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            execute_script_node(
                node, tmp_path, run_id="run-1", node_run_id="node-1", registry=registry
            )

        assert len(received) == 2
        assert received[0].text == "line1\n"
        assert received[1].text == "line2\n"

    def test_chunks_carry_correct_run_and_node_run_ids(self, tmp_path):
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="cmd")
        proc = _mock_async_proc(stdout_lines=["data\n"])
        registry = StreamRegistry()
        received: list[OutputChunk] = []
        registry.subscribe("my-run", "my-node", received.append)

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            execute_script_node(
                node, tmp_path, run_id="my-run", node_run_id="my-node", registry=registry
            )

        assert received[0].run_id == "my-run"
        assert received[0].node_run_id == "my-node"

    def test_stdout_chunks_tagged_with_stdout_stream(self, tmp_path):
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="cmd")
        proc = _mock_async_proc(stdout_lines=["out\n"], stderr_lines=[])
        registry = StreamRegistry()
        received: list[OutputChunk] = []
        registry.subscribe("r", "n", received.append)

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            execute_script_node(node, tmp_path, run_id="r", node_run_id="n", registry=registry)

        assert all(c.stream == "stdout" for c in received)

    def test_stderr_chunks_tagged_with_stderr_stream(self, tmp_path):
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="cmd")
        proc = _mock_async_proc(stdout_lines=[], stderr_lines=["err\n"])
        registry = StreamRegistry()
        received: list[OutputChunk] = []
        registry.subscribe("r", "n", received.append)

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            execute_script_node(node, tmp_path, run_id="r", node_run_id="n", registry=registry)

        assert all(c.stream == "stderr" for c in received)

    def test_no_registry_does_not_raise(self, tmp_path):
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="cmd")
        proc = _mock_async_proc(stdout_lines=["ok\n"])

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            output = execute_script_node(node, tmp_path)

        assert "ok" in output


# ---------------------------------------------------------------------------
# TC-003: delivery order and isolation under concurrent runs (AC-003)
# ---------------------------------------------------------------------------


class TestExecuteScriptNodeStreamingOrder:
    def test_chunks_arrive_in_emission_order(self, tmp_path):
        lines = [f"line{i}\n" for i in range(10)]
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="cmd")
        proc = _mock_async_proc(stdout_lines=lines)
        registry = StreamRegistry()
        received: list[str] = []
        registry.subscribe("r", "n", lambda c: received.append(c.text))

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            execute_script_node(node, tmp_path, run_id="r", node_run_id="n", registry=registry)

        assert received == lines

    def test_separate_run_keys_are_isolated(self, tmp_path):
        # Two sequential runs with different (run_id, node_run_id) pairs must
        # not deliver chunks across subscriber boundaries. Thread-safety of the
        # registry itself is covered by test_stream.py::TestStreamRegistryThreadSafety.
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="cmd")
        registry = StreamRegistry()
        bucket_a: list[OutputChunk] = []
        bucket_b: list[OutputChunk] = []

        registry.subscribe("run-a", "node-a", bucket_a.append)
        registry.subscribe("run-b", "node-b", bucket_b.append)

        proc_a = _mock_async_proc(stdout_lines=["a\n"] * 5)
        proc_b = _mock_async_proc(stdout_lines=["b\n"] * 5)

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc_a
        ):
            execute_script_node(
                node, tmp_path, run_id="run-a", node_run_id="node-a", registry=registry
            )

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc_b
        ):
            execute_script_node(
                node, tmp_path, run_id="run-b", node_run_id="node-b", registry=registry
            )

        assert all(c.run_id == "run-a" and c.node_run_id == "node-a" for c in bucket_a)
        assert all(c.run_id == "run-b" and c.node_run_id == "node-b" for c in bucket_b)
        assert len(bucket_a) == 5
        assert len(bucket_b) == 5


# ---------------------------------------------------------------------------
# TC-004: subscription lifecycle — clean termination (AC-004)
# ---------------------------------------------------------------------------


class TestExecuteScriptNodeSubscriptionLifecycle:
    def test_no_chunks_delivered_after_unsubscribe(self, tmp_path):
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="cmd")
        proc = _mock_async_proc(stdout_lines=["line\n"])
        registry = StreamRegistry()
        received: list[OutputChunk] = []

        unsub = registry.subscribe("r", "n", received.append)
        unsub()

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            execute_script_node(node, tmp_path, run_id="r", node_run_id="n", registry=registry)

        assert received == []

    def test_registry_has_no_subscribers_after_clear(self, tmp_path):
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="cmd")
        proc = _mock_async_proc(stdout_lines=["line\n"])
        registry = StreamRegistry()
        received: list[OutputChunk] = []

        registry.subscribe("r", "n", received.append)
        registry.clear("r", "n")

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            execute_script_node(node, tmp_path, run_id="r", node_run_id="n", registry=registry)

        assert received == []


def test_an_agent_that_leaves_its_question_open_fails_and_closes_it(tmp_path):
    db_path = tmp_path / "state.db"
    TestInteractiveNodeDialogueGate()._make_db(db_path)
    store = IdentityStore(db_path)
    branch = store.create_branch("pipe-A", "main")
    run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
    node_run_id = store.create_node_run(run["id"], "ask")["id"]
    TestInteractiveNodeDialogueGate()._insert_interaction(db_path, node_run_id)
    store.transition_node_run(node_run_id, "hitl_needed")
    node = PipelineNode(id="ask", type=NodeType.AGENT, prompt="Ask", interactive=True)

    with pytest.raises(NodeExecutionError, match="still unanswered"):
        _runner._raise_on_agent_failure(node, 0, "", "", db_path, node_run_id)

    # The node run can record its failure, and nothing is left to answer.
    store.transition_node_run(node_run_id, "failed")
    conn = sqlite3.connect(db_path)
    assert conn.execute("SELECT status FROM hitl_items").fetchall() == [("resolved",)]
    conn.close()


# ---------------------------------------------------------------------------
# bug-012: _ChunkSink resumes its seq counter across AC-008 retry attempts
# that reuse the same node_run_id, instead of colliding on a fresh seq=0.
# ---------------------------------------------------------------------------


class TestChunkSinkRetrySeqResumption:
    def _make_store(self, tmp_path) -> tuple[IdentityStore, str, str]:
        store = IdentityStore(tmp_path / "state.db")
        branch = store.create_branch("pipe-A", "main")
        run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
        node_run = store.create_node_run(run["id"], "agent-node")
        return store, run["id"], node_run["id"]

    def test_fresh_sink_starts_at_zero(self, tmp_path):
        store, run_id, node_run_id = self._make_store(tmp_path)
        sink = _ChunkSink(store, run_id, node_run_id)

        sink.append("first")

        chunks = store.list_output_chunks(node_run_id)
        assert [c["seq"] for c in chunks] == [0]

    def test_second_sink_for_same_node_run_id_resumes_seq(self, tmp_path):
        """Simulates a retried attempt: a new _ChunkSink is built for the
        SAME node_run_id after a prior attempt already persisted chunks."""
        store, run_id, node_run_id = self._make_store(tmp_path)
        first_attempt = _ChunkSink(store, run_id, node_run_id)
        first_attempt.append("attempt-1 line-1")
        first_attempt.append("attempt-1 line-2")

        second_attempt = _ChunkSink(store, run_id, node_run_id)
        second_attempt.append("attempt-2 line-1")

        chunks = store.list_output_chunks(node_run_id)
        assert [c["seq"] for c in chunks] == [0, 1, 2]
        assert [c["content"] for c in chunks] == [
            "attempt-1 line-1",
            "attempt-1 line-2",
            "attempt-2 line-1",
        ]

    def test_second_sink_does_not_raise_integrity_error(self, tmp_path):
        """Before the fix, a same-node_run_id retry's first append collided
        with seq=0 already written by the prior attempt; the collision was
        swallowed as a stderr warning, silently dropping the chunk."""
        store, run_id, node_run_id = self._make_store(tmp_path)
        _ChunkSink(store, run_id, node_run_id).append("attempt-1")

        second_attempt = _ChunkSink(store, run_id, node_run_id)
        second_attempt.append("attempt-2")

        # Both chunks persisted -- no silent drop via the swallowed-exception path.
        assert len(store.list_output_chunks(node_run_id)) == 2


class TestInteractiveScriptNode:
    """AC-002 / AC-006: interactive script with dialog channel."""

    def _make_db(self, db_path: Path) -> None:
        import sqlite3 as _sq

        conn = _sq.connect(str(db_path))
        conn.execute(
            "CREATE TABLE IF NOT EXISTS hitl_items "
            "(id TEXT, pipeline_id TEXT, content TEXT, status TEXT, response TEXT,"
            " created_at TEXT, updated_at TEXT, run_id TEXT, node_run_id TEXT,"
            " node_label TEXT, turn_index INTEGER NOT NULL DEFAULT 0,"
            " content_blocks TEXT, reprompt INTEGER NOT NULL DEFAULT 0, recommended TEXT, recommended_reason TEXT)"
        )
        conn.execute("CREATE TABLE IF NOT EXISTS node_runs (id TEXT, status TEXT)")
        conn.execute("CREATE TABLE IF NOT EXISTS pipelines (id TEXT, workspace_path TEXT)")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS runs (id TEXT, pipeline_id TEXT, parent_run_id TEXT)"
        )
        conn.commit()
        conn.close()

    def test_non_interactive_script_receives_no_dialog_dir(self, tmp_path):
        # AC-006 scenario 1: non-interactive script unchanged.
        node = PipelineNode(id="n", type=NodeType.SCRIPT, script="echo hello", interactive=False)
        result = execute_script_node(node, tmp_path)
        assert "hello" in result

    def test_interactive_script_single_question(self, tmp_path):
        # AC-006 scenario 2: interactive script asks one question.
        db = tmp_path / "state.db"
        self._make_db(db)
        # Script writes request.json then reads response.json
        script = (
            'printf \'{"prompt": "Continue?", "type": "text"}\' > "$ARTALIZED_DIALOG_DIR/request.json"; '
            'until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.05; done; '
            "python3 -c \"import json,os; f=os.environ['ARTALIZED_DIALOG_DIR']+'/response.json'; "
            "d=json.load(open(f)); os.unlink(f); print(d['response'])\""
        )
        node = PipelineNode(id="ask", type=NodeType.SCRIPT, script=script, interactive=True)
        resolver = ScriptedHitlResolver(db, ["yes"])
        resolver.start()
        try:
            result = execute_script_node(node, tmp_path, db_path=db)
        finally:
            resolver.stop()
        assert "yes" in result

    def test_a_failed_dialog_monitor_fails_the_node_instead_of_hanging(self, tmp_path):
        """The monitor is the script's only path to a human; once it raises (here,
        a state DB without the tables it reads), the node must fail naming the
        cause rather than leave the script waiting for an answer forever."""
        db = tmp_path / "state.db"
        sqlite3.connect(str(db)).close()
        script = (
            'printf \'{"prompt": "Continue?", "type": "text"}\' > "$ARTALIZED_DIALOG_DIR/request.json"; '
            'until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.05; done'
        )
        node = PipelineNode(id="ask", type=NodeType.SCRIPT, script=script, interactive=True)

        started = time.monotonic()
        with pytest.raises(NodeExecutionError, match="dialog monitor failed"):
            execute_script_node(node, tmp_path, db_path=db)

        assert time.monotonic() - started < 30

    def test_choice_prompt_rejects_non_member_and_reprompts(self, tmp_path):
        """bug-012: a type:choice prompt rejects a value not in `choices` and
        re-prompts; the invalid value is never accepted and passed downstream.
        The resolver answers 'hmm' (invalid) then 'yes' (valid) — the script
        receives only 'yes'."""
        db = tmp_path / "state.db"
        self._make_db(db)
        script = (
            'printf \'{"prompt": "Approve? (yes/no)", "type": "choice", '
            '"choices": ["yes", "no"]}\' > "$ARTALIZED_DIALOG_DIR/request.json"; '
            'until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.05; done; '
            "python3 -c \"import json,os; f=os.environ['ARTALIZED_DIALOG_DIR']+'/response.json'; "
            "d=json.load(open(f)); os.unlink(f); print(d['response'])\""
        )
        node = PipelineNode(id="gate", type=NodeType.SCRIPT, script=script, interactive=True)
        # 'hmm' is not a member of choices → must be rejected + re-prompted;
        # 'yes' is then accepted.
        resolver = ScriptedHitlResolver(db, ["hmm", "yes"])
        resolver.start()
        try:
            result = execute_script_node(node, tmp_path, db_path=db)
        finally:
            resolver.stop()
        # The script saw the valid 'yes', never the invalid 'hmm'.
        assert result.strip() == "yes", (
            f"choice prompt must reject 'hmm' and deliver only the valid "
            f"'yes'; got {result!r} (bug-012)"
        )

    def test_choice_prompt_offers_its_choices_to_the_client(self, tmp_path):
        """A request that names its options in `choices` alone carries them as a `choice` block,
        the only place a client lists them and the server checks `selected_choice` against."""
        db = tmp_path / "state.db"
        self._make_db(db)
        script = (
            'printf \'{"prompt": "Approve?", "type": "choice", '
            '"choices": ["yes", "no"]}\' > "$ARTALIZED_DIALOG_DIR/request.json"; '
            'until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.05; done'
        )
        node = PipelineNode(id="gate", type=NodeType.SCRIPT, script=script, interactive=True)
        resolver = ScriptedHitlResolver(db, ["yes"])
        resolver.start()
        try:
            execute_script_node(node, tmp_path, db_path=db)
        finally:
            resolver.stop()
        conn = sqlite3.connect(str(db))
        try:
            stored = conn.execute("SELECT content_blocks FROM hitl_items").fetchone()[0]
        finally:
            conn.close()
        assert json.loads(stored) == [{"type": "choice", "options": ["yes", "no"]}]

    def test_reasked_turn_records_the_reprompt_flag(self, tmp_path):
        """REQ-CLI-035 AC-002: the first ask of a choice prompt records reprompt=0 and
        the turn re-asked after a refused answer records reprompt=1, as a structured
        column rather than text a client must match."""
        db = tmp_path / "state.db"
        self._make_db(db)
        script = (
            'printf \'{"prompt": "Approve? (yes/no)", "type": "choice", '
            '"choices": ["yes", "no"]}\' > "$ARTALIZED_DIALOG_DIR/request.json"; '
            'until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.05; done'
        )
        node = PipelineNode(id="gate", type=NodeType.SCRIPT, script=script, interactive=True)
        resolver = ScriptedHitlResolver(db, ["hmm", "yes"])
        resolver.start()
        try:
            execute_script_node(node, tmp_path, db_path=db)
        finally:
            resolver.stop()
        conn = sqlite3.connect(str(db))
        try:
            flags = [
                row[0]
                for row in conn.execute("SELECT reprompt FROM hitl_items ORDER BY turn_index")
            ]
        finally:
            conn.close()
        assert flags == [0, 1]

    def test_choice_prompt_accepts_valid_member_immediately(self, tmp_path):
        """A valid choice answer is accepted on the first turn (no re-prompt)."""
        db = tmp_path / "state.db"
        self._make_db(db)
        script = (
            'printf \'{"prompt": "Approve? (yes/no)", "type": "choice", '
            '"choices": ["yes", "no"]}\' > "$ARTALIZED_DIALOG_DIR/request.json"; '
            'until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.05; done; '
            "python3 -c \"import json,os; f=os.environ['ARTALIZED_DIALOG_DIR']+'/response.json'; "
            "d=json.load(open(f)); os.unlink(f); print(d['response'])\""
        )
        node = PipelineNode(id="gate", type=NodeType.SCRIPT, script=script, interactive=True)
        resolver = ScriptedHitlResolver(db, ["no"])
        resolver.start()
        try:
            result = execute_script_node(node, tmp_path, db_path=db)
        finally:
            resolver.stop()
        assert result.strip() == "no"

    def test_interactive_script_multiple_questions(self, tmp_path):
        # AC-006 scenario 3: interactive script asks multiple questions.
        db = tmp_path / "state.db"
        self._make_db(db)
        script = (
            # First question
            'printf \'{"prompt": "Q1?", "type": "text"}\' > "$ARTALIZED_DIALOG_DIR/request.json"; '
            'until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.05; done; '
            "python3 -c \"import json,os; f=os.environ['ARTALIZED_DIALOG_DIR']+'/response.json'; "
            "d=json.load(open(f)); os.unlink(f); print('A1:'+d['response'])\" ; "
            # Second question
            'printf \'{"prompt": "Q2?", "type": "text"}\' > "$ARTALIZED_DIALOG_DIR/request.json"; '
            'until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.05; done; '
            "python3 -c \"import json,os; f=os.environ['ARTALIZED_DIALOG_DIR']+'/response.json'; "
            "d=json.load(open(f)); os.unlink(f); print('A2:'+d['response'])\""
        )
        node = PipelineNode(id="ask2", type=NodeType.SCRIPT, script=script, interactive=True)

        # The shared resolver answers the two prompts in declared order.
        resolver = ScriptedHitlResolver(db, ["answer1", "answer2"])
        resolver.start()
        try:
            result = execute_script_node(node, tmp_path, db_path=db)
        finally:
            resolver.stop()
        assert "A1:answer1" in result
        assert "A2:answer2" in result


class TestInteractiveAgentNode:
    """AC-003 / AC-006: interactive agent receives human_input tool via --interactive MCP arg."""

    def test_interactive_agent_mcp_config_includes_interactive_flag(self, tmp_path):
        # AC-006 scenario 4: verify --interactive is passed for interactive agent nodes.
        # node_run_id is no longer a build_mcp_config arg (REQ-PIPELINE-033
        # AC-002: derived server-side from (run_id, node_id) instead).
        config = build_mcp_config("run-1", "agent-node", "/tmp/state.db", interactive=True)
        args = config["mcpServers"]["artalized"]["args"]
        assert "--interactive" in args

    def test_non_interactive_agent_omits_flag(self, tmp_path):
        # AC-006 scenario 5: non-interactive agent does not get --interactive.
        config = build_mcp_config("run-1", "agent-node", "/tmp/state.db", interactive=False)
        assert "--interactive" not in config["mcpServers"]["artalized"]["args"]

    def test_interactive_agent_injects_directive_into_prompt(self, tmp_path):
        # REQ-PIPELINE-048: execute_agent_node forwards node.interactive so the
        # human_input directive reaches the agent prompt.
        from artalized_pipeline.runner import _INTERACTIVE_AGENT_DIRECTIVE

        node = PipelineNode(
            id="ask",
            type=NodeType.AGENT,
            skill="acme.guide",
            context=ContextMode.FRESH,
            interactive=True,
        )
        config = _make_config()

        with _patch_agent_spawn(stdout="") as mock_run:
            execute_agent_node(node, config, tmp_path, {}, "pipe-1", node_run_id="nr-1")

        cmd_used = mock_run.call_args[0][0]
        prompt = cmd_used[cmd_used.index("-p") + 1]
        assert _INTERACTIVE_AGENT_DIRECTIVE in prompt

    def test_non_streaming_agent_forwards_stderr_only_when_registry_provided(self, tmp_path):
        # REQ-PIPELINE-048 AC-003: agent stdout/stderr stream as OutputChunks so
        # text keeps flowing across human_input pauses.
        node = PipelineNode(
            id="ask",
            type=NodeType.AGENT,
            skill="acme.guide",
            context=ContextMode.FRESH,
            interactive=True,
        )
        config = _make_config()
        registry = StreamRegistry()
        received: list[OutputChunk] = []
        registry.subscribe("run-1", "nr-1", received.append)

        proc = _mock_async_proc(
            stdout_lines=["thinking...\n", "done\n"],
            stderr_lines=["warn\n"],
        )
        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            output, _ = execute_agent_node(
                node,
                config,
                tmp_path,
                {},
                "pipe-1",
                node_run_id="nr-1",
                run_id="run-1",
                registry=registry,
            )

        # A binding that does not stream forwards no live stdout (the tool is
        # still parsed as stream-json), but stderr lines keep flowing.
        texts = [c.text for c in received]
        assert texts == ["warn\n"]
        assert {c.stream for c in received} == {"stderr"}
        # A tool that printed no JSON event falls back to its raw output.
        assert "thinking..." in output and "done" in output and "warn" in output

    def test_non_interactive_agent_node_no_interactive_tool_advertisement(self, tmp_path):
        # REQ-PIPELINE-061 AC-004: a non-interactive agent node's spawn command
        # never names the human-input tool.
        node = PipelineNode(
            id="analyze",
            type=NodeType.AGENT,
            skill="acme.review",
            context=ContextMode.FRESH,
            interactive=False,
        )
        config = _make_config()

        with _patch_agent_spawn(stdout="") as mock_run:
            execute_agent_node(node, config, tmp_path, {}, "pipe-1", node_run_id="nr-1")

        cmd_used = mock_run.call_args[0][0]
        prompt = cmd_used[cmd_used.index("-p") + 1]
        assert "mcp__artalized__human_input" not in prompt


class TestOutputToolAdvertisement:
    """REQ-PIPELINE-061 AC-002/AC-003 / REQ-PIPELINE-115 AC-004: output-key guidance."""

    def test_contract_based_node_advertises_declared_output_keys(self, tmp_path):
        # A contract-based agent node's schema lives in the contract JSON file
        # (engine._resolve_node_output_schema's own source), not on the node
        # object itself -- execute_agent_node must resolve it the same way.
        _write_contract_json(
            tmp_path,
            "reviewer",
            {"name": "reviewer", "output": {"decision": {"type": "string"}}},
        )
        node = PipelineNode(
            id="review",
            type=NodeType.AGENT,
            contract="reviewer",
            context=ContextMode.FRESH,
        )
        config = _make_config()

        with _patch_agent_spawn(stdout="") as mock_run:
            execute_agent_node(node, config, tmp_path, {}, "pipe-1", node_run_id="nr-1")

        cmd_used = mock_run.call_args[0][0]
        prompt = cmd_used[cmd_used.index("-p") + 1]
        assert "mcp__artalized__" not in prompt
        assert "`decision`" in prompt

    def test_contract_with_no_declared_outputs_advertises_nothing(self, tmp_path):
        # Mirrors the demo chat contract (packs/artalized/contracts/chat.json):
        # no 'output' key declared -- write_output stays deferred.
        from artalized_pipeline.runner import _INTERACTIVE_AGENT_DIRECTIVE

        _write_contract_json(tmp_path, "chat", {"name": "chat"})
        node = PipelineNode(
            id="chat",
            type=NodeType.AGENT,
            contract="chat",
            interactive=True,
            context=ContextMode.FRESH,
        )
        config = _make_config()

        with _patch_agent_spawn(stdout="") as mock_run:
            execute_agent_node(node, config, tmp_path, {}, "pipe-1", node_run_id="nr-1")

        cmd_used = mock_run.call_args[0][0]
        prompt = cmd_used[cmd_used.index("-p") + 1]
        assert "mcp__artalized__" not in prompt
        # The node is still interactive, so the dialogue guidance is present.
        assert _INTERACTIVE_AGENT_DIRECTIVE in prompt

    def test_inline_prompt_node_advertises_declared_output_keys(self, tmp_path):
        # REQ-PIPELINE-036 AC-004: an inline-prompt node (no contract) declares
        # its schema directly on the node via `outputs:`.
        node = PipelineNode(
            id="summarize",
            type=NodeType.AGENT,
            prompt="Summarize the input.",
            output_schema={"summary": OutputField(type="string")},
            context=ContextMode.FRESH,
        )
        config = _make_config()

        with _patch_agent_spawn(stdout="") as mock_run:
            execute_agent_node(node, config, tmp_path, {}, "pipe-1", node_run_id="nr-1")

        cmd_used = mock_run.call_args[0][0]
        prompt = cmd_used[cmd_used.index("-p") + 1]
        assert "mcp__artalized__" not in prompt
        assert "`summary`" in prompt
        # bug-001: an inline-prompt node has no contract at all -- the
        # directive text must not claim one declared the outputs.
        assert "contract" not in prompt.lower()


class TestChatDemoToolAdvertisement:
    """REQ-PIPELINE-061 AC-005: the demo chat pipeline no longer shows a failed
    tool lookup before the first dialogue turn.

    Verified against the real demo artifacts (`packs/artalized/pipelines/chat.yaml`
    and its `chat` contract), not a hand-rolled fixture -- resolved through the
    same platform-pack-source mechanism `demo/setup.sh` relies on, so this
    exercises the actual node configuration the demo runs.
    """

    _REPO_ROOT = Path(__file__).resolve().parents[2]

    def test_chat_node_prompt_keeps_dialogue_guidance_without_tool_id(self, tmp_path, monkeypatch):
        from artalized_pipeline.runner import _INTERACTIVE_AGENT_DIRECTIVE

        pack_source = self._REPO_ROOT / "packs"
        monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))

        pipeline_path = pack_source / "artalized" / "pipelines" / "chat.yaml"
        pipeline_config = load_pipeline_config(pipeline_path)
        chat_node = next(n for n in pipeline_config.nodes if n.id == "chat")

        # The real demo pipeline's chat node is interactive with no declared
        # output schema -- exactly the shape that produced the failed
        # `select:human_input` lookup this requirement fixes.
        assert chat_node.interactive is True
        assert chat_node.contract == "chat"
        # REQ-PLATFORM-046: `load_pipeline_config` parses the raw node --
        # startup binding resolution (not exercised here) is what normally
        # normalizes `contract` to its pack-qualified form and sets `pack`.
        # Stand in for that resolution directly, since this test drives
        # `execute_agent_node` on its own.
        chat_node.contract = "artalized:chat"
        chat_node.pack = "artalized"

        config = replace(pipeline_config, ai_tool="claude")
        with _patch_agent_spawn(stdout="") as mock_run:
            execute_agent_node(
                chat_node,
                config,
                tmp_path,
                {"sonnet": "claude-sonnet-5-5"},
                "chat",
                node_run_id="nr-1",
            )

        cmd_used = mock_run.call_args[0][0]
        prompt = cmd_used[cmd_used.index("-p") + 1]
        # REQ-PIPELINE-115 AC-004: the interactive guidance stays, the id goes.
        assert _INTERACTIVE_AGENT_DIRECTIVE in prompt
        assert "mcp__artalized__" not in prompt


class TestInteractiveNodeDialogueGate:
    """bug-009: an interactive agent node must not report success when the
    human dialogue never opened (e.g. the human_input tool call was denied
    or the agent never made it)."""

    def _make_db(self, db_path: Path) -> None:
        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "CREATE TABLE IF NOT EXISTS hitl_items "
            "(id TEXT, pipeline_id TEXT, content TEXT, status TEXT, response TEXT,"
            " created_at TEXT, updated_at TEXT, run_id TEXT, node_run_id TEXT,"
            " node_label TEXT, turn_index INTEGER NOT NULL DEFAULT 0,"
            " content_blocks TEXT, reprompt INTEGER NOT NULL DEFAULT 0, recommended TEXT, recommended_reason TEXT)"
        )
        conn.commit()
        conn.close()
        IdentityStore(db_path)

    def _make_interactive_node(self) -> PipelineNode:
        return PipelineNode(
            id="ask",
            type=NodeType.AGENT,
            skill="acme.guide",
            context=ContextMode.FRESH,
            interactive=True,
        )

    def _insert_interaction(self, db_path: Path, node_run_id: str) -> None:
        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "INSERT INTO hitl_items "
            "(id, pipeline_id, content, status, response, created_at,"
            " updated_at, run_id, node_run_id, node_label, turn_index) "
            "VALUES ('item-1', 'pipe-1', 'q?', 'resolved', 'a', 't', 't',"
            " 'run-1', ?, 'q?', 0)",
            (node_run_id,),
        )
        conn.commit()
        conn.close()

    def test_interactive_node_fails_when_no_dialogue_opened(self, tmp_path):
        # The subprocess exits cleanly but zero human_input interactions were
        # opened during the run: the node must fail with an explanation, not
        # report a green success for a dialogue that never happened.
        db_path = tmp_path / "state.db"
        self._make_db(db_path)
        node = self._make_interactive_node()
        config = _make_config()

        with _patch_agent_spawn(stdout="hello there"):
            with pytest.raises(NodeExecutionError) as exc_info:
                execute_agent_node(
                    node,
                    config,
                    tmp_path,
                    {},
                    "pipe-1",
                    node_run_id="nr-1",
                    run_id="run-1",
                    db_path=db_path,
                )

        assert "without opening a human dialogue" in str(exc_info.value)
        assert "human_input" in str(exc_info.value)

    def _make_variables_table(self, db_path: Path) -> None:
        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "CREATE TABLE IF NOT EXISTS run_variables "
            "(run_id TEXT, scope TEXT, key TEXT, value TEXT, type TEXT, written_at TEXT,"
            " PRIMARY KEY (run_id, scope, key))"
        )
        conn.commit()
        conn.close()

    def _write_not_needed(self, db_path: Path, value: str) -> None:
        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "INSERT INTO run_variables VALUES ('run-1', 'nodes.ask.output', "
            "'INTERACTION_NOT_NEEDED', ?, 'boolean', 't')",
            (value,),
        )
        conn.commit()
        conn.close()

    def _run_without_dialogue(self, tmp_path: Path, db_path: Path) -> None:
        _runner._raise_on_agent_failure(
            self._make_interactive_node(),
            0,
            "validated",
            "",
            db_path,
            "nr-1",
            run_id="run-1",
            output_scope="nodes.ask.output",
        )

    def test_declared_not_needed_interaction_completes_without_a_dialogue(self, tmp_path):
        # REQ-EXTENSION-081 AC-001/AC-002: a node that wrote
        # INTERACTION_NOT_NEEDED=true declared there was nothing to decide.
        db_path = tmp_path / "state.db"
        self._make_db(db_path)
        self._make_variables_table(db_path)
        self._write_not_needed(db_path, "true")

        self._run_without_dialogue(tmp_path, db_path)

    def test_silent_skip_still_fails_when_the_flag_is_absent_or_false(self, tmp_path):
        db_path = tmp_path / "state.db"
        self._make_db(db_path)
        self._make_variables_table(db_path)

        with pytest.raises(NodeExecutionError, match="without opening a human dialogue"):
            self._run_without_dialogue(tmp_path, db_path)

        self._write_not_needed(db_path, "false")
        with pytest.raises(NodeExecutionError, match="without opening a human dialogue"):
            self._run_without_dialogue(tmp_path, db_path)

    @pytest.mark.parametrize(
        "node_id", ["phase_2_planning", "phase_4_test_validation", "folded_validation"]
    )
    def test_implement_interactive_nodes_honour_the_not_needed_flag(self, tmp_path, node_id):
        # REQ-EXTENSION-081: planning (require_plan_approval off) and both
        # validation routes open no dialogue; only a true flag excuses that.
        db_path = tmp_path / "state.db"
        self._make_db(db_path)
        self._make_variables_table(db_path)
        node = PipelineNode(
            id=node_id,
            type=NodeType.AGENT,
            skill="acme.implement",
            context=ContextMode.SHARED,
            interactive=True,
        )
        scope = f"nodes.{node_id}.output"

        def run_node() -> None:
            _runner._raise_on_agent_failure(
                node, 0, "done", "", db_path, "nr-1", run_id="run-1", output_scope=scope
            )

        with pytest.raises(NodeExecutionError, match="without opening a human dialogue"):
            run_node()

        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "INSERT INTO run_variables VALUES ('run-1', ?, 'INTERACTION_NOT_NEEDED', 'false',"
            " 'boolean', 't')",
            (scope,),
        )
        conn.commit()
        with pytest.raises(NodeExecutionError, match="without opening a human dialogue"):
            run_node()

        conn.execute(
            "UPDATE run_variables SET value = 'true' WHERE scope = ?"
            " AND key = 'INTERACTION_NOT_NEEDED'",
            (scope,),
        )
        conn.commit()
        conn.close()
        run_node()

    def test_interactive_node_succeeds_when_dialogue_opened(self, tmp_path):
        # One or more human_input turns were recorded for the node run: the
        # clean exit is a genuine success.
        db_path = tmp_path / "state.db"
        self._make_db(db_path)
        self._insert_interaction(db_path, "nr-1")
        node = self._make_interactive_node()
        config = _make_config()

        with _patch_agent_spawn(stdout="thanks, done"):
            output, _ = execute_agent_node(
                node,
                config,
                tmp_path,
                {},
                "pipe-1",
                node_run_id="nr-1",
                run_id="run-1",
                db_path=db_path,
            )

        assert "thanks, done" in output

    def test_interactions_of_other_node_runs_do_not_count(self, tmp_path):
        # An interaction recorded for a different node run must not satisfy
        # this node's dialogue gate.
        db_path = tmp_path / "state.db"
        self._make_db(db_path)
        self._insert_interaction(db_path, "nr-OTHER")
        node = self._make_interactive_node()
        config = _make_config()

        with patch("artalized_pipeline.runner.run_extension", return_value=_mock_run(stdout="hi")):
            with pytest.raises(NodeExecutionError):
                execute_agent_node(
                    node,
                    config,
                    tmp_path,
                    {},
                    "pipe-1",
                    node_run_id="nr-1",
                    run_id="run-1",
                    db_path=db_path,
                )

    def test_non_interactive_node_unaffected(self, tmp_path):
        # A non-interactive node never opens a dialogue by design; the gate
        # must not apply.
        db_path = tmp_path / "state.db"
        self._make_db(db_path)
        node = PipelineNode(
            id="plain",
            type=NodeType.AGENT,
            skill="acme.review",
            context=ContextMode.FRESH,
            interactive=False,
        )
        config = _make_config()

        with _patch_agent_spawn(stdout="done"):
            output, _ = execute_agent_node(
                node,
                config,
                tmp_path,
                {},
                "pipe-1",
                node_run_id="nr-1",
                run_id="run-1",
                db_path=db_path,
            )

        assert "done" in output

    def test_interactive_node_without_db_path_skips_gate(self, tmp_path):
        # Direct invocations without a state DB (unit-test style call sites)
        # cannot observe interactions; the gate degrades to a no-op rather
        # than failing on missing infrastructure.
        node = self._make_interactive_node()
        config = _make_config()

        with _patch_agent_spawn(stdout="ok"):
            output, _ = execute_agent_node(
                node,
                config,
                tmp_path,
                {},
                "pipe-1",
                node_run_id="nr-1",
            )

        assert "ok" in output


class TestExecuteWorkflowNode:
    def test_invokes_ai_tool_with_mcp_config(self, tmp_path):
        node = _make_workflow_node()
        config = _make_config()

        with _patch_agent_spawn(stdout="done") as mock:
            execute_agent_node(node, config, tmp_path, {}, "pipe-1")

        cmd = mock.call_args[0][0]
        assert "claude" in cmd
        assert "--mcp-config" in cmd

    def test_mcp_config_references_run_and_node_ids(self, tmp_path):
        # REQ-PIPELINE-033 AC-001/AC-002: identity travels via env vars, not
        # CLI args. No explicit run_id is passed, so it defaults to
        # pipeline_id (the engine defaults the same way when run_pipeline is
        # called without a run_id).
        node = _make_workflow_node(node_id="review-step")
        config = _make_config()
        captured_configs: list[dict] = []

        original_write = __import__(
            "artalized_pipeline.runner", fromlist=["write_mcp_config_file"]
        ).write_mcp_config_file

        def capturing_write(cfg: dict, *places: Path) -> Path:
            captured_configs.append(cfg)
            return original_write(cfg, *places)

        with _patch_agent_spawn(stdout=""):
            with patch(
                "artalized_pipeline.runner.write_mcp_config_file", side_effect=capturing_write
            ):
                execute_agent_node(node, config, tmp_path, {}, "my-pipeline")

        assert len(captured_configs) == 1
        env = captured_configs[0]["mcpServers"]["artalized"]["env"]
        assert env["ARTALIZED_RUN_ID"] == "my-pipeline"
        assert env["ARTALIZED_NODE_ID"] == "review-step"

    def test_mcp_node_id_env_var_uses_uuid_not_short_id(self, tmp_path):
        """REQ-PIPELINE-033 AC-001a: when a node declares a `uuid:` sibling,
        ARTALIZED_NODE_ID carries that stable UUID, not the author's short
        dict-key id -- the identical distinction REQ-PIPELINE-029 already
        enforces for state-store keys (see TestStorageKeyUuid), now also
        applied to the MCP spawn's env var."""
        node = PipelineNode(
            id="review-step",
            type=NodeType.AGENT,
            skill="acme.review",
            uuid="8b577157-cb51-44ec-b3f2-e688fd440a1e",
        )
        config = _make_config()
        captured_configs: list[dict] = []

        original_write = __import__(
            "artalized_pipeline.runner", fromlist=["write_mcp_config_file"]
        ).write_mcp_config_file

        def capturing_write(cfg: dict, *places: Path) -> Path:
            captured_configs.append(cfg)
            return original_write(cfg, *places)

        with _patch_agent_spawn(stdout=""):
            with patch(
                "artalized_pipeline.runner.write_mcp_config_file", side_effect=capturing_write
            ):
                execute_agent_node(node, config, tmp_path, {}, "my-pipeline")

        env = captured_configs[0]["mcpServers"]["artalized"]["env"]
        assert env["ARTALIZED_NODE_ID"] == "8b577157-cb51-44ec-b3f2-e688fd440a1e"
        assert env["ARTALIZED_NODE_ID"] != "review-step"

    def test_model_id_resolved_and_passed(self, tmp_path):
        node = _make_workflow_node(model="sonnet")
        config = _make_config()
        mapping = {"sonnet": "claude-sonnet-5-5"}

        with _patch_agent_spawn(stdout="") as mock:
            execute_agent_node(node, config, tmp_path, mapping, "pipe-1")

        cmd = mock.call_args[0][0]
        assert "--model" in cmd
        assert "claude-sonnet-5-5" in cmd

    def test_no_model_field_passes_no_model_override(self, tmp_path):
        # AC-004: a node without a `model` field skips alias resolution entirely
        # and passes no --model to the CLI, even when a mapping is available.
        node = _make_workflow_node(model=None)
        config = _make_config()
        mapping = {"sonnet": "claude-sonnet-5-5"}

        with _patch_agent_spawn(stdout="") as mock:
            execute_agent_node(node, config, tmp_path, mapping, "pipe-1")

        cmd = mock.call_args[0][0]
        assert "--model" not in cmd

    def test_nonzero_exit_raises(self, tmp_path):
        node = _make_workflow_node()
        config = _make_config()

        with patch(
            "artalized_pipeline.runner.run_extension",
            return_value=_mock_run(returncode=1, stderr="fatal"),
        ):
            with pytest.raises(NodeExecutionError) as exc_info:
                execute_agent_node(node, config, tmp_path, {}, "pipe-1")

        assert "analyze" in str(exc_info.value)

    def test_session_id_extracted_from_output(self, tmp_path):
        node = _make_workflow_node()
        config = _make_config()

        with _patch_agent_spawn(stdout="Session ID: sess-789\nsome output"):
            _, session_id = execute_agent_node(node, config, tmp_path, {}, "pipe-1")

        assert session_id == "sess-789"

    def test_noop_ai_tool_returns_empty_output_without_subprocess(self, tmp_path):
        # The noop ai_tool is a fixture marker for unit tests that validate
        # API/schema behaviour, not execution. It returns empty output without
        # spawning a subprocess.
        node = _make_workflow_node(skill="noop:echo")
        config = _make_config(ai_tool="noop")

        with patch("artalized_pipeline.runner.run_extension") as mock_run:
            output, session_id = execute_agent_node(
                node,
                config,
                tmp_path,
                {},
                "pipe-1",
                upstream_input="user-described change",
            )

        assert output == ""
        assert session_id is None
        mock_run.assert_not_called()

    def test_noop_ai_tool_empty_upstream_returns_empty_string(self, tmp_path):
        # First node after a start has no upstream output yet; noop must
        # still succeed (returning "" so the downstream consumer gets a
        # deterministic, non-error payload).
        node = _make_workflow_node(skill="noop:echo")
        config = _make_config(ai_tool="noop")

        with patch("artalized_pipeline.runner.run_extension") as mock_run:
            output, session_id = execute_agent_node(
                node,
                config,
                tmp_path,
                {},
                "pipe-1",
                upstream_input=None,
            )

        assert output == ""
        assert session_id is None
        mock_run.assert_not_called()


# ---------------------------------------------------------------------------
# TC-005: Logic Node — Built-in Conditional Check (AC-004)
# ---------------------------------------------------------------------------


class TestBuildLogicPrompt:
    def test_contains_question_and_options(self):
        prompt = build_agent_router_prompt("Is it ready?", ["yes", "no"])

        assert "Is it ready?" in prompt
        assert '"yes"' in prompt
        assert '"no"' in prompt

    def test_exactly_one_instruction_in_prompt(self):
        prompt = build_agent_router_prompt("Ready?", ["go", "wait", "abort"])

        assert "EXACTLY ONE" in prompt


class TestComposeLogicPrompt:
    """The one logic-prompt layout every backend sends: context, then inputs, then the question."""

    def test_orders_context_inputs_then_question(self):
        prompt = compose_agent_router_prompt(
            "Ready?",
            ["go", "wait"],
            resolved_inputs={"draft": "bonjour", "a": "1"},
            pipeline_context="CTX",
        )

        assert prompt == "CTX\n\na: 1\ndraft: bonjour\n\n" + build_agent_router_prompt(
            "Ready?", ["go", "wait"]
        )

    def test_omits_absent_context_and_inputs(self):
        prompt = compose_agent_router_prompt(
            "Ready?", ["go"], resolved_inputs={}, pipeline_context=None
        )

        assert prompt == build_agent_router_prompt("Ready?", ["go"])


class TestParseBranchKey:
    def test_returns_matching_key(self):
        assert parse_branch_key("yes", ["yes", "no"]) == "yes"
        assert parse_branch_key("no", ["yes", "no"]) == "no"

    def test_partial_match_in_longer_output(self):
        assert parse_branch_key("The answer is: yes\n", ["yes", "no"]) == "yes"

    def test_raises_when_no_key_found(self):
        with pytest.raises(NodeExecutionError):
            parse_branch_key("maybe later", ["yes", "no"])

    def test_exact_match_takes_priority_over_substring(self):
        assert parse_branch_key("yes_with_caveat", ["yes", "yes_with_caveat"]) == "yes_with_caveat"


class TestExecuteLogicNode:
    def test_returns_chosen_branch_key(self, tmp_path):
        node = PipelineNode(
            id="check",
            type=NodeType.AGENT_ROUTER,
            additional_context="Are there issues?",
        )
        config = _make_config()

        with patch("artalized_pipeline.runner.run_extension", return_value=_mock_run(stdout="yes")):
            result = execute_agent_router_node(node, config, tmp_path, {}, "pipe-1", ["yes", "no"])

        assert result == "yes"

    def test_logic_node_uses_built_in_check_not_external_skill(self, tmp_path):
        """Logic nodes do not need a skill field — they use the built-in check workflow."""
        node = PipelineNode(
            id="check",
            type=NodeType.AGENT_ROUTER,
            additional_context="Ready?",
        )
        config = _make_config()

        with patch(
            "artalized_pipeline.runner.run_extension", return_value=_mock_run(stdout="go")
        ) as mock:
            result = execute_agent_router_node(node, config, tmp_path, {}, "pipe-1", ["go", "wait"])

        assert result == "go"
        cmd = mock.call_args[0][0]
        assert "/None" not in " ".join(cmd)  # no skill reference injected

    def test_subprocess_runs_in_workspace_root(self, tmp_path):
        node = PipelineNode(
            id="check",
            type=NodeType.AGENT_ROUTER,
            additional_context="Ready?",
        )
        config = _make_config()

        with patch(
            "artalized_pipeline.runner.run_extension", return_value=_mock_run(stdout="yes")
        ) as mock:
            execute_agent_router_node(node, config, tmp_path, {}, "pipe-1", ["yes", "no"])

        policy = mock.call_args[0][1]
        assert policy.exec_cwd == tmp_path.resolve()

    def test_logic_node_pre_allows_engine_mcp_tools(self, tmp_path):
        # bug-008: the logic node's raw CLI invocation must carry the same
        # engine-tool pre-allowance as _build_llm_command.
        from artalized_pipeline.runner import _ENGINE_MCP_ALLOWED_TOOLS

        node = PipelineNode(
            id="check",
            type=NodeType.AGENT_ROUTER,
            additional_context="Ready?",
        )
        config = _make_config()

        with patch(
            "artalized_pipeline.runner.run_extension", return_value=_mock_run(stdout="yes")
        ) as mock:
            execute_agent_router_node(node, config, tmp_path, {}, "pipe-1", ["yes", "no"])

        cmd = mock.call_args[0][0]
        assert "--allowedTools" in cmd
        assert cmd[cmd.index("--allowedTools") + 1] == _ENGINE_MCP_ALLOWED_TOOLS

    def test_nonzero_exit_raises(self, tmp_path):
        node = PipelineNode(
            id="check",
            type=NodeType.AGENT_ROUTER,
            additional_context="q?",
        )
        config = _make_config()

        with patch("artalized_pipeline.runner.run_extension", return_value=_mock_run(returncode=1)):
            with pytest.raises(NodeExecutionError):
                execute_agent_router_node(node, config, tmp_path, {}, "pipe-1", ["y"])

    def test_empty_branch_keys_raises(self, tmp_path):
        node = PipelineNode(
            id="check",
            type=NodeType.AGENT_ROUTER,
            additional_context="q?",
        )
        config = _make_config()

        with pytest.raises(NodeExecutionError) as exc_info:
            execute_agent_router_node(node, config, tmp_path, {}, "pipe-1", [])

        assert "no downstream consumers" in str(exc_info.value)

    def test_noop_ai_tool_picks_first_branch_key(self, tmp_path):
        # REQ-SERVER-016 follow-on: the demo YAML's logic node uses
        # `ai_tool: noop` (skill `noop:pass`); the engine deterministically
        # selects branch_keys[0] so the demo's happy path runs unattended.
        node = PipelineNode(
            id="decide",
            type=NodeType.AGENT_ROUTER,
            additional_context="Approved?",
        )
        config = _make_config(ai_tool="noop")

        with patch("artalized_pipeline.runner.run_extension") as mock_run:
            result = execute_agent_router_node(
                node,
                config,
                tmp_path,
                {},
                "pipe-1",
                ["approved", "rejected"],
            )

        assert result == "approved"
        mock_run.assert_not_called()

    def test_noop_ai_tool_still_requires_branch_keys(self, tmp_path):
        # The empty-branch-keys guard runs before the noop short-circuit so
        # the existing validation still catches misconfigured logic nodes.
        node = PipelineNode(
            id="decide",
            type=NodeType.AGENT_ROUTER,
            additional_context="q?",
        )
        config = _make_config(ai_tool="noop")

        with pytest.raises(NodeExecutionError) as exc_info:
            execute_agent_router_node(node, config, tmp_path, {}, "pipe-1", [])

        assert "no downstream consumers" in str(exc_info.value)


# ---------------------------------------------------------------------------
# execute_node dispatcher
# ---------------------------------------------------------------------------


class TestExecuteNode:
    def test_dispatches_to_script_executor(self, tmp_path):
        node = PipelineNode(id="a", type=NodeType.SCRIPT, script="echo ok")
        config = _make_config()

        with patch("artalized_pipeline.runner.execute_script_node", return_value="ok") as mock:
            result, session_id = execute_node(node, config, tmp_path, {}, "pipe-1")

        mock.assert_called_once()
        assert result == "ok"
        assert session_id is None

    def test_dispatches_to_workflow_executor(self, tmp_path):
        node = _make_workflow_node()
        config = _make_config()

        with patch(
            "artalized_pipeline.runner.execute_agent_node", return_value=("done", None)
        ) as mock:
            result, session_id = execute_node(node, config, tmp_path, {}, "pipe-1")

        mock.assert_called_once()
        assert result == "done"

    def test_dispatches_to_logic_executor(self, tmp_path):
        node = PipelineNode(
            id="check",
            type=NodeType.AGENT_ROUTER,
            additional_context="q?",
        )
        config = _make_config()

        with patch("artalized_pipeline.runner.execute_agent_router_node", return_value="y") as mock:
            result, session_id = execute_node(
                node, config, tmp_path, {}, "pipe-1", branch_keys=["y", "n"]
            )

        mock.assert_called_once()
        assert result == "y"
        assert session_id is None


# ---------------------------------------------------------------------------
# REQ-PIPELINE-027: Interactive node tests (AC-006)
# ---------------------------------------------------------------------------


class TestInteractiveScriptDialogChannel:
    """Unit tests for the interactive script dialog channel (AC-002, AC-006)."""

    def _make_db(self, tmp_path: Path) -> Path:
        """Create a minimal SQLite DB for dialog tests."""
        import sqlite3 as _sqlite3

        db = tmp_path / "state.db"
        conn = _sqlite3.connect(str(db))
        conn.execute(
            "CREATE TABLE IF NOT EXISTS hitl_items "
            "(id TEXT, pipeline_id TEXT, content TEXT, status TEXT, response TEXT,"
            " created_at TEXT, updated_at TEXT, run_id TEXT, node_run_id TEXT, node_label TEXT,"
            " turn_index INTEGER NOT NULL DEFAULT 0, content_blocks TEXT, reprompt INTEGER NOT NULL DEFAULT 0, recommended TEXT, recommended_reason TEXT)"
        )
        conn.execute("CREATE TABLE IF NOT EXISTS node_runs (id TEXT, status TEXT)")
        conn.execute("CREATE TABLE IF NOT EXISTS pipelines (id TEXT, workspace_path TEXT)")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS runs (id TEXT, pipeline_id TEXT, parent_run_id TEXT)"
        )
        conn.execute("INSERT INTO pipelines VALUES (?, ?)", ("pipe-1", str(tmp_path.resolve())))
        conn.commit()
        conn.close()
        return db

    def test_non_interactive_script_unchanged(self, tmp_path):
        """AC-006: non-interactive script runs without ARTALIZED_DIALOG_DIR."""
        node = PipelineNode(
            id="check",
            type=NodeType.SCRIPT,
            script="printenv ARTALIZED_DIALOG_DIR || echo 'no dialog dir'",
            interactive=False,
        )
        result = execute_script_node(node, tmp_path)
        assert "no dialog dir" in result

    def test_interactive_script_receives_dialog_dir(self, tmp_path):
        """AC-006: interactive script receives ARTALIZED_DIALOG_DIR env var."""
        db = self._make_db(tmp_path)
        node = PipelineNode(
            id="ask",
            type=NodeType.SCRIPT,
            script='echo "dialog:$ARTALIZED_DIALOG_DIR" && exit 0',
            interactive=True,
        )
        result = execute_script_node(node, tmp_path, db_path=db)
        assert "dialog:" in result

    def test_interactive_script_asks_one_question(self, tmp_path):
        """AC-006: interactive script asking one question completes with response."""
        db = self._make_db(tmp_path)

        node = PipelineNode(
            id="ask",
            type=NodeType.SCRIPT,
            script=(
                'printf \'{"prompt": "Continue?", "type": "text"}\' > '
                '"$ARTALIZED_DIALOG_DIR/request.json"\n'
                'until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.05; done\n'
                'python3 -c "import json,os; '
                "f=os.environ['ARTALIZED_DIALOG_DIR']+'/response.json'; "
                "d=json.load(open(f)); os.unlink(f); print(d['response'])\""
            ),
            interactive=True,
        )

        resolver = ScriptedHitlResolver(db, ["yes"])
        resolver.start()
        try:
            result = execute_script_node(node, tmp_path, db_path=db)
        finally:
            resolver.stop()

        assert "yes" in result

    def test_interactive_script_content_blocks_persist_to_hitl_item(self, tmp_path):
        """REQ-SERVER-009: a request.json `content_blocks` list is threaded through to
        the `hitl_items` row untouched, alongside the legacy `prompt`/`type` fields
        that continue to drive this file-protocol re-prompt loop unchanged."""
        db = self._make_db(tmp_path)

        node = PipelineNode(
            id="ask_choice",
            type=NodeType.SCRIPT,
            script=(
                'printf \'{"prompt": "Where to go?", "type": "text", '
                '"content_blocks": [{"type": "choice", "options": '
                '[{"label": "Mountains", "value": "mountains"}, '
                '{"label": "Beach", "value": "beach"}]}]}\' > '
                '"$ARTALIZED_DIALOG_DIR/request.json"\n'
                'until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.05; done\n'
                'python3 -c "import json,os; '
                "f=os.environ['ARTALIZED_DIALOG_DIR']+'/response.json'; "
                "d=json.load(open(f)); os.unlink(f); print(d['response'])\""
            ),
            interactive=True,
        )

        resolver = ScriptedHitlResolver(db, ["beach"])
        resolver.start()
        try:
            result = execute_script_node(node, tmp_path, db_path=db)
        finally:
            resolver.stop()

        assert "beach" in result

        import json as _json
        import sqlite3 as _sqlite3

        conn = _sqlite3.connect(str(db))
        try:
            row = conn.execute(
                "SELECT content_blocks FROM hitl_items ORDER BY created_at LIMIT 1"
            ).fetchone()
        finally:
            conn.close()
        assert row is not None
        stored_blocks = _json.loads(row[0])
        assert stored_blocks == [
            {
                "type": "choice",
                "options": [
                    {"label": "Mountains", "value": "mountains"},
                    {"label": "Beach", "value": "beach"},
                ],
            }
        ]

    def test_interactive_script_asks_multiple_questions(self, tmp_path):
        """AC-006: interactive script asking multiple questions in one run."""
        db = self._make_db(tmp_path)

        node = PipelineNode(
            id="ask_multi",
            type=NodeType.SCRIPT,
            script=(
                # First question
                'printf \'{"prompt": "Q1?", "type": "text"}\' > '
                '"$ARTALIZED_DIALOG_DIR/request.json"\n'
                'until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.05; done\n'
                'A1=$(python3 -c "import json,os; '
                "f=os.environ['ARTALIZED_DIALOG_DIR']+'/response.json'; "
                "d=json.load(open(f)); os.unlink(f); print(d['response'])\")\n"
                # Second question
                'printf \'{"prompt": "Q2?", "type": "text"}\' > '
                '"$ARTALIZED_DIALOG_DIR/request.json"\n'
                'until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.05; done\n'
                'A2=$(python3 -c "import json,os; '
                "f=os.environ['ARTALIZED_DIALOG_DIR']+'/response.json'; "
                "d=json.load(open(f)); os.unlink(f); print(d['response'])\")\n"
                'echo "$A1 $A2"'
            ),
            interactive=True,
        )

        # The shared resolver answers the two prompts in declared order.
        resolver = ScriptedHitlResolver(db, ["answer1", "answer2"])
        resolver.start()
        try:
            result = execute_script_node(node, tmp_path, db_path=db)
        finally:
            resolver.stop()

        assert "answer1" in result
        assert "answer2" in result


class TestDialogPauseTimeoutRemoval:
    """bug-003: regression coverage for the dialog-pause timeout removal
    (commit 142d19e6), mirroring the coverage added for the mcp.py
    human_input twin (server/tests/test_mcp.py).
    """

    # The old hardcoded deadline (`_DIALOG_DEFAULT_TIMEOUT`, seconds) that
    # commit 142d19e6 removed. Retained here only as a reference point for
    # "well past the old threshold" assertions -- the constant itself no
    # longer exists in `src.runner`.
    _FORMER_TIMEOUT_SECONDS = 600

    def _make_db(self, tmp_path: Path) -> Path:
        """Create a minimal SQLite DB with the tables the dialog-pause path touches."""
        db = tmp_path / "state.db"
        conn = sqlite3.connect(str(db))
        conn.execute(
            "CREATE TABLE IF NOT EXISTS hitl_items "
            "(id TEXT, pipeline_id TEXT, content TEXT, status TEXT, response TEXT,"
            " created_at TEXT, updated_at TEXT, run_id TEXT, node_run_id TEXT, node_label TEXT,"
            " turn_index INTEGER NOT NULL DEFAULT 0, content_blocks TEXT, reprompt INTEGER NOT NULL DEFAULT 0, recommended TEXT, recommended_reason TEXT)"
        )
        conn.execute("CREATE TABLE IF NOT EXISTS node_runs (id TEXT, status TEXT)")
        conn.execute("CREATE TABLE IF NOT EXISTS pipelines (id TEXT, workspace_path TEXT)")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS runs (id TEXT, pipeline_id TEXT, parent_run_id TEXT)"
        )
        conn.execute("INSERT INTO pipelines VALUES (?, ?)", ("pipe-1", str(tmp_path.resolve())))
        conn.execute("INSERT INTO node_runs VALUES (?, ?)", ("nr-1", "running"))
        conn.commit()
        conn.close()
        return db

    def test_dialog_default_timeout_constant_removed(self):
        """bug-003: no fixed deadline may bound a dialog-pause wait."""
        from artalized_pipeline import runner as runner_module

        assert not hasattr(runner_module, "_DIALOG_DEFAULT_TIMEOUT")

    def test_handle_dialog_pause_waits_past_former_timeout_threshold(self, tmp_path):
        """bug-003: `_handle_dialog_pause` must not raise/time out even after
        the old 600s default would have fired many times over (simulated via
        a tiny poll interval). The wait only ends on resolution or
        cancellation -- never an elapsed-time deadline.
        """
        db = self._make_db(tmp_path)

        async def scenario() -> None:
            with patch("artalized_pipeline.runner._DIALOG_ITEM_POLL_INTERVAL", 0.01):
                task = asyncio.create_task(
                    _handle_dialog_pause(
                        dialog_dir=tmp_path,
                        request_data={"prompt": "No one answers yet", "type": "text"},
                        node_id="ask",
                        run_id="run-1",
                        node_run_id="nr-1",
                        db_path=db,
                        workspace_root=tmp_path,
                    )
                )

                # Let many poll cycles elapse -- far more than the old 600s
                # threshold would have tolerated at the old 2.0s poll
                # interval (300 cycles); at the patched 0.01s interval that
                # many cycles pass in ~3s of wall clock. The task must still
                # be pending, never having raised NodeExecutionError.
                await asyncio.sleep(0.5)
                assert not task.done(), "dialog pause must not time out while unresolved"

                conn = sqlite3.connect(str(db))
                try:
                    status = conn.execute(
                        "SELECT status FROM node_runs WHERE id = 'nr-1'"
                    ).fetchone()[0]
                finally:
                    conn.close()
                assert status == "hitl_needed"

                # Resolve the open turn so the task can complete cleanly.
                conn = sqlite3.connect(str(db))
                try:
                    conn.execute(
                        "UPDATE hitl_items SET status = 'resolved', response = 'still here'"
                    )
                    conn.commit()
                finally:
                    conn.close()

                await asyncio.wait_for(task, timeout=5)

        asyncio.run(scenario())

    def test_monitor_dialog_dir_cancel_unwinds_cleanly(self, tmp_path):
        """bug-003: cancelling the monitor task while `_handle_dialog_pause`
        is in-flight (mid-wait for a human response) must unwind cleanly --
        the `CancelledError` is swallowed by the caller (mirroring
        `_run_interactive_script`'s cancellation handling) and no lingering
        task or unhandled exception results.
        """
        db = self._make_db(tmp_path)
        request_path = tmp_path / "request.json"
        request_path.write_text(
            json.dumps({"prompt": "Never answered", "type": "text"}), encoding="utf-8"
        )

        async def scenario() -> None:
            with (
                patch("artalized_pipeline.runner._DIALOG_POLL_INTERVAL", 0.01),
                patch("artalized_pipeline.runner._DIALOG_ITEM_POLL_INTERVAL", 0.01),
            ):
                never_done_script_task: asyncio.Future = asyncio.get_event_loop().create_future()
                monitor_task = asyncio.create_task(
                    _monitor_dialog_dir(
                        dialog_dir=tmp_path,
                        node_id="ask",
                        run_id="run-1",
                        node_run_id="nr-1",
                        db_path=db,
                        workspace_root=tmp_path,
                        script_task=never_done_script_task,
                    )
                )

                # Wait until the monitor has picked up request.json and
                # transitioned the node-run into the in-flight human-response
                # wait (hitl_needed), i.e. it is blocked inside
                # `_handle_dialog_pause`'s inner poll loop.
                for _ in range(200):
                    conn = sqlite3.connect(str(db))
                    try:
                        status = conn.execute(
                            "SELECT status FROM node_runs WHERE id = 'nr-1'"
                        ).fetchone()[0]
                    finally:
                        conn.close()
                    if status == "hitl_needed":
                        break
                    await asyncio.sleep(0.01)
                assert status == "hitl_needed", "monitor never reached the dialog-pause wait"

                monitor_task.cancel()
                try:
                    await asyncio.wait_for(monitor_task, timeout=5)
                except asyncio.CancelledError:
                    pass

                assert monitor_task.cancelled() or monitor_task.done()
                never_done_script_task.cancel()

        asyncio.run(scenario())


class TestInteractiveAgentMcpConfig:
    """Unit tests for interactive agent human_input tool injection (AC-003, AC-006)."""

    def _make_interactive_agent_node(self, node_id: str = "ask_agent") -> PipelineNode:
        return PipelineNode(
            id=node_id,
            type=NodeType.AGENT,
            contract="test-agent",
            interactive=True,
        )

    def _make_non_interactive_agent_node(self, node_id: str = "ask_agent") -> PipelineNode:
        return PipelineNode(
            id=node_id,
            type=NodeType.AGENT,
            contract="test-agent",
            interactive=False,
        )

    def test_interactive_agent_mcp_config_includes_interactive_flag(self):
        """AC-006: interactive agent node passes --interactive to MCP server."""
        node = self._make_interactive_agent_node()
        config = build_mcp_config("run-1", node.id, "/tmp/state.db", interactive=node.interactive)
        assert "--interactive" in config["mcpServers"]["artalized"]["args"]

    def test_non_interactive_agent_mcp_config_excludes_interactive_flag(self):
        """AC-006: non-interactive agent node does not pass --interactive to MCP server."""
        node = self._make_non_interactive_agent_node()
        config = build_mcp_config("run-1", node.id, "/tmp/state.db", interactive=node.interactive)
        assert "--interactive" not in config["mcpServers"]["artalized"]["args"]

    def test_execute_agent_node_passes_interactive_to_mcp_config(self, tmp_path):
        """AC-006: execute_agent_node builds MCP config with --interactive for interactive nodes."""
        _write_contract_json(tmp_path, "test-agent", {"name": "test-agent", "input": "in"})
        node = self._make_interactive_agent_node()
        config = PipelineConfig(id="pipe-1", ai_tool="_noop", nodes=[node])

        captured_configs = []

        def _fake_build_mcp_config(
            run_id,
            node_id,
            db_path=None,
            *,
            interactive=False,
            variable_scope=None,
            workspace_root=None,
            extra_servers=None,
            always_load_tools=(),
        ):
            captured_configs.append({"interactive": interactive, "db_path": db_path})
            return build_mcp_config(
                run_id,
                node_id,
                db_path,
                interactive=interactive,
                variable_scope=variable_scope,
                always_load_tools=always_load_tools,
            )

        with patch(
            "artalized_pipeline.runner.build_mcp_config", side_effect=_fake_build_mcp_config
        ):
            with _patch_agent_spawn(stdout=""):
                execute_agent_node(node, config, tmp_path, {}, "pipe-1")

        assert any(c["interactive"] for c in captured_configs)

    def test_execute_agent_node_non_interactive_no_flag(self, tmp_path):
        """AC-006: execute_agent_node builds MCP config without --interactive for non-interactive."""
        _write_contract_json(tmp_path, "test-agent", {"name": "test-agent", "input": "in"})
        node = self._make_non_interactive_agent_node()
        config = PipelineConfig(id="pipe-1", ai_tool="_noop", nodes=[node])

        captured_configs = []

        def _fake_build_mcp_config(
            run_id,
            node_id,
            db_path=None,
            *,
            interactive=False,
            variable_scope=None,
            workspace_root=None,
            extra_servers=None,
            always_load_tools=(),
        ):
            captured_configs.append({"interactive": interactive, "db_path": db_path})
            return build_mcp_config(
                run_id,
                node_id,
                db_path,
                interactive=interactive,
                variable_scope=variable_scope,
                always_load_tools=always_load_tools,
            )

        with patch(
            "artalized_pipeline.runner.build_mcp_config", side_effect=_fake_build_mcp_config
        ):
            with _patch_agent_spawn(stdout=""):
                execute_agent_node(node, config, tmp_path, {}, "pipe-1")

        assert not any(c["interactive"] for c in captured_configs)


# ---------------------------------------------------------------------------
# Session ID extraction
# ---------------------------------------------------------------------------


class TestExtractSessionId:
    def test_extracts_session_id_from_output(self):
        output = "Some output line\nSession ID: sess-abc123\nMore output"
        assert _extract_session_id(output) == "sess-abc123"

    def test_returns_none_when_absent(self):
        assert _extract_session_id("Just regular output") is None

    def test_returns_none_for_empty_string(self):
        assert _extract_session_id("") is None


# ---------------------------------------------------------------------------
# REQ-PIPELINE-011: Per-pipeline scoped context injection
# ---------------------------------------------------------------------------


def _prompt_from(cmd: list[str]) -> str:
    """Extract the ``-p`` prompt payload from a built command list."""
    assert "-p" in cmd, f"command has no -p flag: {cmd}"
    return cmd[cmd.index("-p") + 1]


class TestBuildLlmCommandPipelineContext:
    """AC-002, AC-003, AC-004, AC-005 for the prompt-assembly layer."""

    def test_fresh_session_prepends_pipeline_context(self, tmp_path):
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            pipeline_context="Project vocabulary: node, contract, workflow.",
        )

        prompt = _prompt_from(cmd)
        assert prompt.startswith("Project vocabulary: node, contract, workflow.")
        assert "/acme.review" in prompt

    def test_shared_session_with_predecessor_skips_pipeline_context(self, tmp_path):
        # AC-003: the resumed session already contains pipeline context; the
        # runner must not re-inject it into the prompt.
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.implement",
            model_id=None,
            context=ContextMode.SHARED,
            additional_context="node-specific hint",
            predecessor_session_id="sess-from-prev",
            mcp_config_path=mcp_path,
            pipeline_context="Project vocabulary: node, contract, workflow.",
        )

        prompt = _prompt_from(cmd)
        assert "Project vocabulary" not in prompt
        assert "--resume" in cmd
        assert "sess-from-prev" in cmd
        assert "node-specific hint" in prompt

    def test_shared_without_predecessor_still_injects_pipeline_context(self, tmp_path):
        # A node marked context: shared that runs first in its chain has no
        # session to resume, so the CLI starts a new session. Pipeline context
        # must be injected (this is effectively a fresh session).
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.SHARED,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            pipeline_context="Project vocabulary.",
        )

        prompt = _prompt_from(cmd)
        assert prompt.startswith("Project vocabulary.")
        assert "--resume" not in cmd

    def test_additive_layering_with_additional_context(self, tmp_path):
        # AC-004: both layers appear, in order pipeline_context ->
        # /skill -> additional_context.
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context="Focus on auth paths",
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            pipeline_context="Project scope: backend service.",
        )

        prompt = _prompt_from(cmd)
        ctx_idx = prompt.index("Project scope: backend service.")
        skill_idx = prompt.index("/acme.review")
        extra_idx = prompt.index("Focus on auth paths")
        assert ctx_idx < skill_idx < extra_idx

    def test_no_pipeline_context_preserves_baseline_behavior(self, tmp_path):
        # AC-007 equivalent at the command layer: when no pipeline_context is
        # provided, the prompt is identical to the pre-REQ-PIPELINE-011 shape.
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context="Focus on auth",
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            pipeline_context=None,
        )

        prompt = _prompt_from(cmd)
        assert prompt == "/acme.review\n\nFocus on auth"

    def test_empty_pipeline_context_string_is_not_injected(self, tmp_path):
        # An empty-string pipeline_context (empty sibling file) must not add a
        # stray blank leading section to the prompt.
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            pipeline_context="",
        )

        prompt = _prompt_from(cmd)
        assert prompt == "/acme.review"

    def test_raw_concatenation_no_delimiter_markers(self, tmp_path):
        # AC-005: pipeline context is injected raw; no engine-added delimiter
        # lines surround it.
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            pipeline_context="Project context body.",
        )

        prompt = _prompt_from(cmd)
        assert "--- Pipeline Context ---" not in prompt
        assert "<pipeline_context>" not in prompt
        assert "[PIPELINE CONTEXT]" not in prompt


class TestExecuteWorkflowNodePipelineContext:
    def test_pipeline_context_from_config_flows_into_prompt(self, tmp_path):
        node = _make_workflow_node()
        config = PipelineConfig(
            id="test-pipe",
            ai_tool="claude",
            nodes=[],
            pipeline_context="Shared project scope.",
        )

        with _patch_agent_spawn(stdout="") as mock:
            execute_agent_node(node, config, tmp_path, {}, "pipe-1")

        cmd = mock.call_args[0][0]
        prompt = _prompt_from(cmd)
        assert prompt.startswith("Shared project scope.")

    def test_no_pipeline_context_yields_baseline_prompt(self, tmp_path):
        node = _make_workflow_node(additional_context="only node hint")
        config = _make_config()

        with _patch_agent_spawn(stdout="") as mock:
            execute_agent_node(node, config, tmp_path, {}, "pipe-1")

        cmd = mock.call_args[0][0]
        prompt = _prompt_from(cmd)
        assert prompt == "/acme.review\n\nonly node hint"


class TestExecuteLogicNodePipelineContext:
    def test_pipeline_context_prepended_to_logic_prompt(self, tmp_path):
        node = PipelineNode(
            id="check",
            type=NodeType.AGENT_ROUTER,
            additional_context="Are there issues?",
        )
        config = PipelineConfig(
            id="pipe",
            ai_tool="claude",
            nodes=[],
            pipeline_context="Project vocabulary: X, Y, Z.",
        )

        with patch(
            "artalized_pipeline.runner.run_extension",
            return_value=_mock_run(stdout="yes"),
        ) as mock:
            execute_agent_router_node(node, config, tmp_path, {}, "pipe-1", ["yes", "no"])

        cmd = mock.call_args[0][0]
        prompt = _prompt_from(cmd)
        assert prompt.startswith("Project vocabulary: X, Y, Z.")
        assert "Are there issues?" in prompt
        assert "EXACTLY ONE" in prompt

    def test_logic_shared_mode_with_predecessor_skips_pipeline_context(self, tmp_path):
        node = PipelineNode(
            id="check",
            type=NodeType.AGENT_ROUTER,
            context=ContextMode.SHARED,
            additional_context="Ready?",
        )
        config = PipelineConfig(
            id="pipe",
            ai_tool="claude",
            nodes=[],
            pipeline_context="Project vocabulary.",
        )

        with patch(
            "artalized_pipeline.runner.run_extension",
            return_value=_mock_run(stdout="go"),
        ) as mock:
            execute_agent_router_node(
                node,
                config,
                tmp_path,
                {},
                "pipe-1",
                ["go", "wait"],
                predecessor_session_id="sess-prev",
            )

        cmd = mock.call_args[0][0]
        prompt = _prompt_from(cmd)
        assert "Project vocabulary" not in prompt
        assert "--resume" in cmd

    def test_logic_shared_without_predecessor_still_injects_pipeline_context(self, tmp_path):
        # Symmetric to the same-named _build_llm_command case: a logic node
        # marked context: shared with no predecessor (first node in its
        # chain) is effectively a fresh session — pipeline context MUST be
        # injected so the resumed downstream sees it.
        node = PipelineNode(
            id="check",
            type=NodeType.AGENT_ROUTER,
            context=ContextMode.SHARED,
            additional_context="Ready?",
        )
        config = PipelineConfig(
            id="pipe",
            ai_tool="claude",
            nodes=[],
            pipeline_context="Project vocabulary.",
        )

        with patch(
            "artalized_pipeline.runner.run_extension",
            return_value=_mock_run(stdout="go"),
        ) as mock:
            execute_agent_router_node(
                node,
                config,
                tmp_path,
                {},
                "pipe-1",
                ["go", "wait"],
                predecessor_session_id=None,
            )

        cmd = mock.call_args[0][0]
        prompt = _prompt_from(cmd)
        assert prompt.startswith("Project vocabulary.")
        assert "--resume" not in cmd


# ---------------------------------------------------------------------------
# REQ-PIPELINE-007: execute_watch_node — mid-pipeline pause/resume (AC-004)
# ---------------------------------------------------------------------------


def _make_watch_node(
    ctype: str = "git.commit",
    branch: str = "main",
) -> PipelineNode:
    return PipelineNode(
        id="gate",
        type=NodeType.WATCH,
        watch_config=WatchNodeConfig(
            condition=WatchCondition(type=ctype),
            run_lane=branch,
        ),
    )


class TestWaitForCondition:
    def test_raises_not_implemented(self):
        cond = WatchCondition(type="git.commit")
        with pytest.raises(NodeExecutionError, match="git.commit"):
            _wait_for_condition(cond)


class TestExecuteWatchNode:
    """TC-004: mid-pipeline watch blocks and resumes when condition fires (AC-004)."""

    def test_returns_event_data_and_no_session(self):
        node = _make_watch_node()
        with patch("artalized_pipeline.runner._wait_for_condition", return_value="commit:abc123"):
            output, session_id = execute_watch_node(node)
        assert output == "commit:abc123"
        assert session_id is None

    def test_passes_condition_to_wait_function(self):
        node = _make_watch_node(ctype="fs.change")
        captured = []

        def _capture(cond):
            captured.append(cond)
            return "event"

        with patch("artalized_pipeline.runner._wait_for_condition", side_effect=_capture):
            execute_watch_node(node)

        assert len(captured) == 1
        assert captured[0].type == "fs.change"

    def test_propagates_node_execution_error(self):
        node = _make_watch_node()
        with patch(
            "artalized_pipeline.runner._wait_for_condition",
            side_effect=NodeExecutionError("handler failed"),
        ):
            with pytest.raises(NodeExecutionError, match="handler failed"):
                execute_watch_node(node)

    def test_execute_node_dispatches_to_watch(self, tmp_path):
        node = _make_watch_node()
        config = _make_config()
        with patch("artalized_pipeline.runner._wait_for_condition", return_value="event:pr:42"):
            output, session_id = execute_node(node, config, tmp_path, {}, "pipe-1")
        assert output == "event:pr:42"
        assert session_id is None


# ---------------------------------------------------------------------------
# REQ-PIPELINE-020: Script output routing helpers
# ---------------------------------------------------------------------------


def _make_outputs_config(
    mode: str,
    map: dict[str, str],
    default: str | None = None,
    expression: str | None = None,
) -> ScriptOutputsConfig:
    return ScriptOutputsConfig(mode=mode, map=map, default=default, expression=expression)


class TestEvaluateJsonpath:
    def test_dollar_root_returns_full_document(self):
        doc = {"a": 1}
        assert _evaluate_jsonpath("$", doc) == {"a": 1}

    def test_single_field(self):
        doc = {"status": "ok", "code": 0}
        assert _evaluate_jsonpath("$.status", doc) == "ok"

    def test_nested_field(self):
        doc = {"result": {"verdict": "pass"}}
        assert _evaluate_jsonpath("$.result.verdict", doc) == "pass"

    def test_missing_field_returns_none(self):
        doc = {"a": 1}
        assert _evaluate_jsonpath("$.b", doc) is None

    def test_non_dict_traversal_returns_none(self):
        doc = {"a": "string"}
        assert _evaluate_jsonpath("$.a.nested", doc) is None

    def test_invalid_expression_raises(self):
        with pytest.raises(NodeExecutionError, match="must start with"):
            _evaluate_jsonpath("status", {"status": "ok"})


class TestMatchReturnCode:
    def test_success_reserved_word_on_zero_exit(self):
        cfg = _make_outputs_config("return_code", {"success": "ok", "failure": "err"})
        assert _match_return_code(cfg, 0, "n") == "ok"

    def test_failure_reserved_word_on_nonzero_exit(self):
        cfg = _make_outputs_config("return_code", {"success": "ok", "failure": "err"})
        assert _match_return_code(cfg, 1, "n") == "err"

    def test_explicit_int_key_matches(self):
        cfg = _make_outputs_config("return_code", {"2": "special", "failure": "err"})
        assert _match_return_code(cfg, 2, "n") == "special"

    def test_explicit_int_key_takes_priority_over_success(self):
        cfg = _make_outputs_config("return_code", {"0": "zero", "success": "ok"})
        assert _match_return_code(cfg, 0, "n") == "zero"

    def test_no_match_falls_back_to_default(self):
        cfg = _make_outputs_config("return_code", {"success": "ok"}, default="fallback")
        assert _match_return_code(cfg, 42, "n") == "fallback"

    def test_no_match_no_default_raises(self):
        cfg = _make_outputs_config("return_code", {"success": "ok"})
        with pytest.raises(NodeExecutionError, match="did not match"):
            _match_return_code(cfg, 42, "node-x")

    def test_explicit_nonzero_int_does_not_match_failure_reserved(self):
        cfg = _make_outputs_config("return_code", {"failure": "err"}, default="fallback")
        assert _match_return_code(cfg, 2, "n") == "err"


class TestMatchStdout:
    def test_last_line_matches_map_key(self):
        cfg = _make_outputs_config("stdout", {"PASS": "passed", "FAIL": "failed"})
        assert _match_stdout(cfg, "some output\nPASS\n", "n") == "passed"

    def test_whitespace_stripped_from_last_line(self):
        cfg = _make_outputs_config("stdout", {"PASS": "passed"})
        assert _match_stdout(cfg, "  PASS  \n", "n") == "passed"

    def test_trailing_empty_lines_skipped(self):
        cfg = _make_outputs_config("stdout", {"PASS": "passed"})
        assert _match_stdout(cfg, "PASS\n\n\n", "n") == "passed"

    def test_no_match_uses_default(self):
        cfg = _make_outputs_config("stdout", {"PASS": "passed"}, default="unknown")
        assert _match_stdout(cfg, "something else\n", "n") == "unknown"

    def test_no_match_no_default_raises(self):
        cfg = _make_outputs_config("stdout", {"PASS": "passed"})
        with pytest.raises(NodeExecutionError, match="did not match"):
            _match_stdout(cfg, "something else\n", "node-y")

    def test_empty_stdout_uses_default(self):
        cfg = _make_outputs_config("stdout", {"PASS": "passed"}, default="empty")
        assert _match_stdout(cfg, "", "n") == "empty"


class TestMatchOutputFile:
    def test_match_found_via_jsonpath(self, tmp_path: Path):
        f = tmp_path / "out.json"
        f.write_text('{"status": "pass"}')
        cfg = _make_outputs_config("output_file", {"pass": "ok_channel"}, expression="$.status")
        assert _match_output_file(cfg, "n", f) == "ok_channel"

    def test_no_match_uses_default(self, tmp_path: Path):
        f = tmp_path / "out.json"
        f.write_text('{"status": "unknown"}')
        cfg = _make_outputs_config(
            "output_file", {"pass": "ok_channel"}, default="fallback", expression="$.status"
        )
        assert _match_output_file(cfg, "n", f) == "fallback"

    def test_no_match_no_default_raises(self, tmp_path: Path):
        f = tmp_path / "out.json"
        f.write_text('{"status": "unknown"}')
        cfg = _make_outputs_config("output_file", {"pass": "ok_channel"}, expression="$.status")
        with pytest.raises(NodeExecutionError, match="did not match"):
            _match_output_file(cfg, "node-z", f)

    def test_file_missing_raises(self, tmp_path: Path):
        f = tmp_path / "nonexistent.json"
        cfg = _make_outputs_config("output_file", {"pass": "ok_channel"}, expression="$.status")
        with pytest.raises(NodeExecutionError, match="missing or unreadable"):
            _match_output_file(cfg, "n", f)

    def test_invalid_json_raises(self, tmp_path: Path):
        f = tmp_path / "out.json"
        f.write_text("not json {")
        cfg = _make_outputs_config("output_file", {"pass": "ok_channel"}, expression="$.status")
        with pytest.raises(NodeExecutionError, match="invalid JSON"):
            _match_output_file(cfg, "n", f)

    def test_empty_file_raises(self, tmp_path: Path):
        f = tmp_path / "out.json"
        f.write_text("   ")
        cfg = _make_outputs_config("output_file", {"pass": "ok_channel"}, expression="$.status")
        with pytest.raises(NodeExecutionError, match="empty"):
            _match_output_file(cfg, "n", f)

    def test_jsonpath_missing_raises(self, tmp_path: Path):
        f = tmp_path / "out.json"
        f.write_text('{"other": "value"}')
        cfg = _make_outputs_config("output_file", {"pass": "ok_channel"}, expression="$.status")
        with pytest.raises(NodeExecutionError, match="yielded no result"):
            _match_output_file(cfg, "n", f)

    def test_none_path_raises(self):
        cfg = _make_outputs_config("output_file", {"pass": "ok_channel"}, expression="$.status")
        with pytest.raises(NodeExecutionError, match="internal error"):
            _match_output_file(cfg, "n", None)


class TestScriptOutputsRouting:
    """Integration tests: execute_script_node with outputs_config (AC-007)."""

    def test_return_code_success_routes_success_output(self, tmp_path: Path):
        cfg = _make_outputs_config("return_code", {"success": "ok", "failure": "err"})
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="exit 0", outputs_config=cfg)
        proc = _mock_async_proc(returncode=0)

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            result = execute_script_node(node, tmp_path)

        assert result == "ok"

    def test_return_code_failure_routes_failure_output(self, tmp_path: Path):
        cfg = _make_outputs_config("return_code", {"success": "ok", "failure": "err"})
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="exit 1", outputs_config=cfg)
        proc = _mock_async_proc(returncode=1)

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            result = execute_script_node(node, tmp_path)

        assert result == "err"

    def test_return_code_explicit_int_map(self, tmp_path: Path):
        cfg = _make_outputs_config("return_code", {"2": "special_path", "failure": "err"})
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="exit 2", outputs_config=cfg)
        proc = _mock_async_proc(returncode=2)

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            result = execute_script_node(node, tmp_path)

        assert result == "special_path"

    def test_nonzero_exit_with_outputs_config_does_not_raise_error(self, tmp_path: Path):
        cfg = _make_outputs_config("return_code", {"failure": "err"})
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="exit 42", outputs_config=cfg)
        proc = _mock_async_proc(returncode=42)

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            result = execute_script_node(node, tmp_path)

        assert result == "err"

    def test_routing_node_stashes_real_stdout_stderr_in_sink(self, tmp_path: Path):
        """REQ-PIPELINE-057 bug-001: a routing script node returns the channel
        key as its output, so the real stdout/stderr is surfaced via output_sink
        for the engine to persist in the node_run output_detail."""
        cfg = _make_outputs_config(
            "return_code", {"success": "validated", "failure": "validation_failed"}
        )
        node = PipelineNode(
            id="validate", type=NodeType.SCRIPT, script="./validate.sh", outputs_config=cfg
        )
        proc = _mock_async_proc(
            returncode=0,
            stdout_lines=["all checks passed\n"],
            stderr_lines=["warning: deprecated\n"],
        )
        sink: dict[str, str] = {}

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            result = execute_script_node(node, tmp_path, output_sink=sink)

        # Returned output is the matched channel key (unchanged routing behaviour).
        assert result == "validated"
        # The sink carries the script's real output, never the channel key.
        assert sink["stdout"] == "all checks passed\n"
        assert sink["stderr"] == "warning: deprecated\n"
        assert sink["stdout"] != "validated"

    def test_plain_script_node_leaves_sink_untouched(self, tmp_path: Path):
        """A plain (non-routing) script node does not populate output_sink; its
        combined stdout+stderr is already the node output."""
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="echo hi")
        proc = _mock_async_proc(returncode=0, stdout_lines=["hi\n"])
        sink: dict[str, str] = {}

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            result = execute_script_node(node, tmp_path, output_sink=sink)

        assert result == "hi\n"
        assert sink == {}

    def test_nonzero_exit_stashes_stdout_stderr_in_sink_before_raising(self, tmp_path: Path):
        """REQ-UI-058 bug-013: a plain (non-routing) script node that fails
        must stash its captured stdout/stderr in output_sink before raising,
        so the engine's failure handler can persist it on the node_run --
        otherwise the diagnostic output the script wrote before dying is
        lost, and the monitor pane has nothing to render."""
        node = PipelineNode(id="build", type=NodeType.SCRIPT, script="exit 1")
        proc = _mock_async_proc(
            returncode=1,
            stdout_lines=["starting build...\n"],
            stderr_lines=["fatal: disk full\n"],
        )
        sink: dict[str, str] = {}

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            with pytest.raises(NodeExecutionError):
                execute_script_node(node, tmp_path, output_sink=sink)

        assert sink["stdout"] == "starting build...\n"
        assert sink["stderr"] == "fatal: disk full\n"

    def test_stdout_match_returns_output_channel(self, tmp_path: Path):
        cfg = _make_outputs_config("stdout", {"PASS": "passed", "FAIL": "failed"})
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="echo PASS", outputs_config=cfg)
        proc = _mock_async_proc(returncode=0, stdout_lines=["PASS\n"])

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            result = execute_script_node(node, tmp_path)

        assert result == "passed"

    def test_stdout_no_match_with_default(self, tmp_path: Path):
        cfg = _make_outputs_config("stdout", {"PASS": "passed"}, default="fallback_channel")
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="echo UNKNOWN", outputs_config=cfg)
        proc = _mock_async_proc(returncode=0, stdout_lines=["UNKNOWN\n"])

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            result = execute_script_node(node, tmp_path)

        assert result == "fallback_channel"

    def test_stdout_no_match_no_default_raises(self, tmp_path: Path):
        cfg = _make_outputs_config("stdout", {"PASS": "passed"})
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="echo UNKNOWN", outputs_config=cfg)
        proc = _mock_async_proc(returncode=0, stdout_lines=["UNKNOWN\n"])

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            with pytest.raises(NodeExecutionError, match="did not match"):
                execute_script_node(node, tmp_path)

    def test_output_file_mode_sets_artalized_env_var(self, tmp_path: Path):
        cfg = _make_outputs_config("output_file", {"pass": "ok"}, expression="$.status")
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="echo done", outputs_config=cfg)

        captured_policies: list = []

        async def _mock_exec(argv, policy, **kwargs):
            captured_policies.append(policy)
            return _mock_async_proc(returncode=0)

        with patch("artalized_pipeline.runner.spawn_extension", side_effect=_mock_exec):
            with patch(
                "artalized_pipeline.runner._resolve_script_output_channel", return_value="ok"
            ):
                execute_script_node(node, tmp_path)

        policy = captured_policies[0]
        assert policy.env["ARTALIZED_OUTPUT_FILE"].endswith(".json")
        # The routed output file lives outside the workspace, so it only
        # reaches the script because the engine granted it as a channel.
        assert Path(policy.env["ARTALIZED_OUTPUT_FILE"]) in policy.writable_paths

    def test_output_file_mode_temp_file_cleaned_up(self, tmp_path: Path):
        cfg = _make_outputs_config("output_file", {"pass": "ok"}, expression="$.status")
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="echo done", outputs_config=cfg)

        created_paths: list[Path] = []

        original_mkstemp = __import__("tempfile").mkstemp

        def _capturing_mkstemp(*args, **kwargs):
            fd, path = original_mkstemp(*args, **kwargs)
            created_paths.append(Path(path))
            return fd, path

        with patch("artalized_pipeline.runner.tempfile.mkstemp", side_effect=_capturing_mkstemp):
            with patch(
                "artalized_pipeline.runner.spawn_extension",
                new_callable=AsyncMock,
                return_value=_mock_async_proc(),
            ):
                with patch(
                    "artalized_pipeline.runner._resolve_script_output_channel", return_value="ok"
                ):
                    execute_script_node(node, tmp_path)

        assert created_paths, "mkstemp should have been called"
        assert not created_paths[0].exists(), "Temp file should be deleted after execution"

    def test_output_file_match_routes_correct_channel(self, tmp_path: Path):
        cfg = _make_outputs_config(
            "output_file", {"pass": "ok_ch", "fail": "err_ch"}, expression="$.verdict"
        )
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="write file", outputs_config=cfg)

        output_file_holder: list[Path] = []

        async def _mock_exec(argv, policy, **kwargs):
            output_file_path = Path(policy.env["ARTALIZED_OUTPUT_FILE"])
            output_file_holder.append(output_file_path)
            output_file_path.write_text('{"verdict": "pass"}')
            return _mock_async_proc(returncode=0)

        with patch("artalized_pipeline.runner.spawn_extension", side_effect=_mock_exec):
            result = execute_script_node(node, tmp_path)

        assert result == "ok_ch"

    def test_output_file_no_match_with_default(self, tmp_path: Path):
        cfg = _make_outputs_config(
            "output_file", {"pass": "ok_ch"}, default="catch_all", expression="$.verdict"
        )
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="write file", outputs_config=cfg)

        async def _mock_exec(argv, policy, **kwargs):
            Path(policy.env["ARTALIZED_OUTPUT_FILE"]).write_text('{"verdict": "unknown"}')
            return _mock_async_proc(returncode=0)

        with patch("artalized_pipeline.runner.spawn_extension", side_effect=_mock_exec):
            result = execute_script_node(node, tmp_path)

        assert result == "catch_all"

    def test_output_file_not_written_raises(self, tmp_path: Path):
        # When the script exits without writing to ARTALIZED_OUTPUT_FILE, the
        # temp file exists (created by mkstemp) but is empty — the engine
        # surfaces an "empty" error rather than "missing or unreadable".
        cfg = _make_outputs_config("output_file", {"pass": "ok"}, expression="$.verdict")
        node = PipelineNode(
            id="s", type=NodeType.SCRIPT, script="forget to write", outputs_config=cfg
        )
        proc = _mock_async_proc(returncode=0)

        with patch(
            "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
        ):
            with pytest.raises(NodeExecutionError, match="empty"):
                execute_script_node(node, tmp_path)

    def test_output_file_invalid_json_raises(self, tmp_path: Path):
        cfg = _make_outputs_config("output_file", {"pass": "ok"}, expression="$.verdict")
        node = PipelineNode(id="s", type=NodeType.SCRIPT, script="bad json", outputs_config=cfg)

        async def _mock_exec(argv, policy, **kwargs):
            Path(policy.env["ARTALIZED_OUTPUT_FILE"]).write_text("not json {")
            return _mock_async_proc(returncode=0)

        with patch("artalized_pipeline.runner.spawn_extension", side_effect=_mock_exec):
            with pytest.raises(NodeExecutionError, match="invalid JSON"):
                execute_script_node(node, tmp_path)


# ---------------------------------------------------------------------------
# REQ-PIPELINE-036: Inline-prompt agent command building
# ---------------------------------------------------------------------------


class TestBuildLlmCommandInlinePrompt:
    """AC-002: inline-prompt agents use the resolved prompt as -p, not a slash command."""

    def test_inline_prompt_used_instead_of_slash_skill(self, tmp_path):
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill=None,
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            inline_prompt="Summarise the following input in one sentence.",
        )

        assert "-p" in cmd
        prompt = cmd[cmd.index("-p") + 1]
        assert "Summarise the following input in one sentence." in prompt
        assert "/" not in prompt.split()[0]  # no slash command at the start

    def test_inline_prompt_and_skill_both_emitted_when_provided(self, tmp_path):
        # When both skill and inline_prompt are provided, the built command must
        # contain the slash command (skill) AND the inline prompt string so that
        # the workflow pack is loaded and the inline instructions are passed
        # alongside it (amended AC-001 composable form).
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            inline_prompt="My inline prompt.",
        )

        prompt = cmd[cmd.index("-p") + 1]
        assert "My inline prompt." in prompt
        assert "/acme.review" in prompt

    def test_inline_prompt_with_additional_context(self, tmp_path):
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill=None,
            model_id=None,
            context=ContextMode.FRESH,
            additional_context="Focus on tone.",
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            inline_prompt="Analyse the text.",
        )

        prompt = cmd[cmd.index("-p") + 1]
        assert "Analyse the text." in prompt
        assert "Focus on tone." in prompt

    def test_inline_prompt_with_interactive_directive(self, tmp_path):
        from artalized_pipeline.runner import _INTERACTIVE_AGENT_DIRECTIVE

        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill=None,
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            inline_prompt="Ask the human for their name.",
            interactive=True,
        )

        prompt = cmd[cmd.index("-p") + 1]
        assert "Ask the human for their name." in prompt
        assert _INTERACTIVE_AGENT_DIRECTIVE in prompt

    def test_no_inline_prompt_still_uses_slash_command(self, tmp_path):
        """When inline_prompt is absent, contract-based skill path is unchanged."""
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
        )

        prompt = cmd[cmd.index("-p") + 1]
        assert "/acme.review" in prompt


class TestExecuteMockAgentCommand:
    """bug-007: _execute_mock_agent emits both --skill and --prompt for combined nodes."""

    def _make_node(self, skill: str | None, prompt: str | None) -> PipelineNode:
        return PipelineNode(
            id="doer",
            type=NodeType.AGENT,
            skill=skill,
            prompt=prompt,
        )

    def _fake_run_ok(self) -> tuple[list[list[str]], object]:
        """Return (captured_cmds, side_effect) for a successful mock subprocess call."""
        captured: list[list[str]] = []

        def side_effect(cmd, policy=None, **kwargs):
            captured.append(cmd)
            result = MagicMock()
            result.returncode = 0
            result.stdout = ""
            result.stderr = ""
            return result

        return captured, side_effect

    def test_skill_only_emits_skill_flag(self, tmp_path):
        captured, fake_run = self._fake_run_ok()
        node = self._make_node(skill="acme.review", prompt=None)
        with patch("artalized_pipeline.runner.run_extension", side_effect=fake_run):
            with patch(
                "artalized_pipeline.runner._resolve_mock_agent_exe", return_value="mock-agent"
            ):
                _execute_mock_agent(
                    node=node,
                    pipeline_id="p",
                    workspace_root=tmp_path,
                    upstream_input=None,
                    node_run_id=None,
                    db_path=None,
                )
        cmd = captured[0]
        assert "--skill" in cmd
        assert "--prompt" not in cmd

    def test_prompt_only_emits_prompt_flag(self, tmp_path):
        captured, fake_run = self._fake_run_ok()
        node = self._make_node(skill=None, prompt="Do the thing.")
        with patch("artalized_pipeline.runner.run_extension", side_effect=fake_run):
            with patch(
                "artalized_pipeline.runner._resolve_mock_agent_exe", return_value="mock-agent"
            ):
                _execute_mock_agent(
                    node=node,
                    pipeline_id="p",
                    workspace_root=tmp_path,
                    upstream_input=None,
                    node_run_id=None,
                    db_path=None,
                )
        cmd = captured[0]
        assert "--prompt" in cmd
        assert "--skill" not in cmd

    def test_combined_node_emits_both_skill_and_prompt_flags(self, tmp_path):
        """bug-007: contract+prompt combined nodes must pass both --skill and --prompt."""
        captured, fake_run = self._fake_run_ok()
        node = self._make_node(skill="acme.review", prompt="Extra context.")
        with patch("artalized_pipeline.runner.run_extension", side_effect=fake_run):
            with patch(
                "artalized_pipeline.runner._resolve_mock_agent_exe", return_value="mock-agent"
            ):
                _execute_mock_agent(
                    node=node,
                    pipeline_id="p",
                    workspace_root=tmp_path,
                    upstream_input=None,
                    node_run_id=None,
                    db_path=None,
                )
        cmd = captured[0]
        assert "--skill" in cmd
        skill_val = cmd[cmd.index("--skill") + 1]
        assert skill_val == "acme.review"
        assert "--prompt" in cmd
        prompt_val = cmd[cmd.index("--prompt") + 1]
        assert prompt_val == "Extra context."


class TestExecuteMockAgentInputIncludesAdditionalContext:
    """REQ-PIPELINE-082: an AGENT node's additional_context reaches the mock

    agent's --input file, mirroring the pre-existing LOGIC-node behavior.
    Needed so a scripted mock:<name> scenario can recognise the engine's
    AC-008 output-schema-retry error text ("Your previous output failed
    schema validation: ...") appended to additional_context on a retry
    attempt, and branch differently from the node's first invocation --
    otherwise every retry attempt would be indistinguishable from the first
    under a scripted mock and could never demonstrate the retry succeeding.
    """

    def _run_mock_agent(self, tmp_path, *, additional_context, node_type=NodeType.AGENT):
        node = PipelineNode(
            id="doer",
            type=node_type,
            additional_context=additional_context,
        )
        captured_input: dict[str, str] = {}

        def fake_run(cmd, policy=None, **kwargs):
            input_path = Path(cmd[cmd.index("--input") + 1])
            captured_input["text"] = input_path.read_text(encoding="utf-8")
            result = MagicMock()
            result.returncode = 0
            result.stdout = ""
            result.stderr = ""
            return result

        with patch("artalized_pipeline.runner.run_extension", side_effect=fake_run):
            with patch(
                "artalized_pipeline.runner._resolve_mock_agent_exe",
                return_value="mock-agent",
            ):
                _execute_mock_agent(
                    node=node,
                    pipeline_id="p",
                    workspace_root=tmp_path,
                    upstream_input="upstream text",
                    node_run_id=None,
                    db_path=None,
                )
        return captured_input["text"]

    def test_agent_node_additional_context_appended_to_input(self, tmp_path):
        text = self._run_mock_agent(
            tmp_path,
            additional_context="Your previous output failed schema validation: {...}",
        )
        assert "upstream text" in text
        assert "Your previous output failed schema validation" in text

    def test_agent_node_with_no_additional_context_gets_upstream_only(self, tmp_path):
        text = self._run_mock_agent(tmp_path, additional_context=None)
        assert text == "upstream text"

    def test_logic_node_behavior_is_unchanged(self, tmp_path):
        text = self._run_mock_agent(
            tmp_path, additional_context="route this", node_type=NodeType.AGENT_ROUTER
        )
        assert "upstream text" in text
        assert "route this" in text


# ---------------------------------------------------------------------------
# Node bundle context.md loading (Arch #1)
# ---------------------------------------------------------------------------


class TestLoadNodeBundleContext:
    def test_reads_context_md_from_bare_node_directory(self, tmp_path: Path):
        context_dir = tmp_path / ".artalized" / "nodes" / "my-node"
        context_dir.mkdir(parents=True)
        (context_dir / "context.md").write_text("These are the instructions.")

        result = _load_node_bundle_context(tmp_path, "my-node", interactive=True)

        # A segment-free bundle is composed with the two fixed MCP segments
        # around it at dispatch (REQ-EXTENSION-027 AC-001).
        assert "These are the instructions." in result
        assert result.startswith("<!-- BEGIN FIXED: MCP INPUT SEGMENT")
        assert result.endswith("<!-- END FIXED: MCP OUTPUT SEGMENT -->")

    def test_reads_context_md_from_qualified_pack_node_directory(self, tmp_path: Path):
        context_dir = tmp_path / ".artalized" / "packs" / "git-ops" / "nodes" / "git-optimize"
        context_dir.mkdir(parents=True)
        (context_dir / "context.md").write_text("Optimization instructions.")

        result = _load_node_bundle_context(tmp_path, "git-ops:git-optimize", interactive=True)

        assert "Optimization instructions." in result
        assert result.startswith("<!-- BEGIN FIXED: MCP INPUT SEGMENT")
        assert result.endswith("<!-- END FIXED: MCP OUTPUT SEGMENT -->")

    def test_returns_none_when_context_md_absent(self, tmp_path: Path):
        # Nodes without a context.md must not fail — back-compat with all
        # existing workflow nodes that predate node-bundle context support.
        # The pack is named so it resolves in neither layer: a first-party pack
        # would resolve from the platform even in an empty workspace.
        result = _load_node_bundle_context(tmp_path, "absent-pack:absent-node", interactive=True)

        assert result is None

    def test_returns_none_when_context_md_is_empty(self, tmp_path: Path):
        context_dir = tmp_path / ".artalized" / "nodes" / "empty-node"
        context_dir.mkdir(parents=True)
        (context_dir / "context.md").write_text("")

        result = _load_node_bundle_context(tmp_path, "empty-node", interactive=True)

        assert result is None


class TestBuildLlmCommandNodeBundleContext:
    def test_node_bundle_context_replaces_slash_command(self, tmp_path: Path):
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="git-ops:git-optimize",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            node_bundle_context="Phase 3: Analyze Commits...",
        )

        prompt = _prompt_from(cmd)
        assert "Phase 3: Analyze Commits" in prompt
        assert "/git-optimize" not in prompt

    def test_no_node_bundle_context_falls_back_to_slash_command(self, tmp_path: Path):
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="git-ops:git-optimize",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            node_bundle_context=None,
        )

        prompt = _prompt_from(cmd)
        assert "/git-optimize" in prompt

    def test_node_bundle_context_ordering_with_pipeline_and_additional(self, tmp_path: Path):
        # Prompt order must be: pipeline_context → node_bundle_context → additional_context.
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="git-ops:git-optimize",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context="Run in 2-pass mode.",
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            pipeline_context="Project: artalized.",
            node_bundle_context="Phase 3: Analyze Commits.",
        )

        prompt = _prompt_from(cmd)
        pipeline_idx = prompt.index("Project: artalized.")
        bundle_idx = prompt.index("Phase 3: Analyze Commits.")
        additional_idx = prompt.index("Run in 2-pass mode.")
        assert pipeline_idx < bundle_idx < additional_idx

    def test_node_bundle_context_alone_no_slash(self, tmp_path: Path):
        # No skill + no additional_context: only bundle context in prompt.
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill=None,
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            node_bundle_context="Direct instructions only.",
        )

        prompt = _prompt_from(cmd)
        assert prompt == "Direct instructions only."


class TestExecuteAgentNodeBundleContext:
    def _make_bundle(self, workspace: Path, pack: str, node: str, content: str) -> None:
        bundle_dir = workspace / ".artalized" / "packs" / pack / "nodes" / node
        bundle_dir.mkdir(parents=True)
        (bundle_dir / "context.md").write_text(content)

    def test_context_md_from_bundle_reaches_subprocess_prompt(self, tmp_path: Path):
        self._make_bundle(tmp_path, "git-ops", "git-optimize", "Phase 3: Analyze Commits.")
        node = _make_workflow_node(skill="git-ops:git-optimize")
        config = _make_config()

        with _patch_agent_spawn(stdout="") as mock:
            execute_agent_node(node, config, tmp_path, {}, "pipe-1")

        cmd = mock.call_args[0][0]
        prompt = _prompt_from(cmd)
        assert "Phase 3: Analyze Commits." in prompt
        assert "/git-optimize" not in prompt

    def test_missing_context_md_uses_slash_command_for_backward_compat(self, tmp_path: Path):
        # No context.md in any layer — engine must fall back to the slash command
        # so existing workflow packs that rely on slash dispatch continue working.
        node = _make_workflow_node(skill="absent-pack:absent-node")
        config = _make_config()

        with _patch_agent_spawn(stdout="") as mock:
            execute_agent_node(node, config, tmp_path, {}, "pipe-1")

        cmd = mock.call_args[0][0]
        prompt = _prompt_from(cmd)
        assert "/absent-node" in prompt


# ---------------------------------------------------------------------------
# Static I/O manifest (REQ-PIPELINE-064)
# ---------------------------------------------------------------------------


class TestBuildIoManifest:
    """Unit tests for `_build_io_manifest` (AC-002, AC-003, AC-007)."""

    def test_names_every_input_key(self) -> None:
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            input_map={"b_key": "${nodes.x.output}", "a_key": "${pipeline.y}"},
        )

        manifest = _build_io_manifest(node, Path("/nonexistent"))

        assert manifest is not None
        assert "### Inputs" in manifest
        assert "`a_key`" in manifest
        assert "`b_key`" in manifest

    def test_names_every_output_key_with_required_and_type(self) -> None:
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            output_schema={
                "summary": OutputField(type="string", required=True),
                "score": OutputField(type="number", required=False),
            },
        )

        manifest = _build_io_manifest(node, Path("/nonexistent"))

        assert manifest is not None
        assert "### Outputs" in manifest
        assert "`summary` (required, string)" in manifest
        assert "`score` (optional, number)" in manifest

    def test_contract_based_agent_sources_outputs_from_contract_file(self, tmp_path: Path) -> None:
        _write_contract_json(
            tmp_path,
            "release-notes",
            {
                "name": "release-notes",
                "input": "changelog_and_audience",
                "output": {
                    "notes_markdown": {"type": "string"},
                    "tag": {"type": "string", "required": False},
                },
            },
        )
        node = PipelineNode(
            id="notes",
            type=NodeType.AGENT,
            contract="release-notes",
            input_map={"changelog": "${nodes.commits.output}"},
        )

        manifest = _build_io_manifest(node, tmp_path)

        assert manifest is not None
        assert "`notes_markdown` (required, string)" in manifest
        assert "`tag` (optional, string)" in manifest
        assert "`changelog`" in manifest

    def test_byte_identical_across_calls(self) -> None:
        # AC-003: the function takes no resolved-value argument at all, so the
        # same node/workspace_root pair is guaranteed to produce the same text.
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            input_map={"key": "${nodes.x.output}"},
            output_schema={"out": OutputField(type="string", required=True)},
        )

        first = _build_io_manifest(node, Path("/nonexistent"))
        second = _build_io_manifest(node, Path("/nonexistent"))

        assert first == second

    def test_no_resolved_value_appears_in_manifest(self) -> None:
        # The manifest is built from `node.input_map` keys only; resolved
        # values never pass through this function's arguments at all.
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            input_map={"target_language": "${pipeline.target_lang}"},
        )

        manifest = _build_io_manifest(node, Path("/nonexistent"))

        assert manifest is not None
        assert "${pipeline.target_lang}" not in manifest
        assert "target_language" in manifest

    def test_no_outputs_omits_outputs_section(self) -> None:
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            input_map={"text": "${nodes.begin.output}"},
        )

        manifest = _build_io_manifest(node, Path("/nonexistent"))

        assert manifest is not None
        assert "### Outputs" not in manifest
        assert "### Inputs" in manifest

    def test_no_input_map_omits_inputs_section(self) -> None:
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            output_schema={"summary": OutputField(type="string", required=True)},
        )

        manifest = _build_io_manifest(node, Path("/nonexistent"))

        assert manifest is not None
        assert "### Inputs" not in manifest
        assert "### Outputs" in manifest

    def test_neither_inputs_nor_outputs_returns_none(self) -> None:
        node = PipelineNode(id="n", type=NodeType.AGENT, prompt="hi")

        manifest = _build_io_manifest(node, Path("/nonexistent"))

        assert manifest is None

    def test_chat_contract_declares_no_outputs(self, tmp_path: Path) -> None:
        # Mirrors the real shipped `chat` contract shape (no `output` block).
        _write_contract_json(
            tmp_path, "chat", {"name": "chat", "input": "text", "tools": ["human_input"]}
        )
        node = PipelineNode(
            id="chat",
            type=NodeType.AGENT,
            contract="chat",
            input_map={"text": "${nodes.begin.output}"},
        )

        manifest = _build_io_manifest(node, tmp_path)

        assert manifest is not None
        assert "### Outputs" not in manifest
        assert "`text`" in manifest


class TestResolveInterpolatedInputs:
    """Unit tests for `resolve_interpolated_inputs` (REQ-PIPELINE-065 AC-001/002/006)."""

    def test_returns_none_when_node_not_opted_in(self) -> None:
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            input_map={"key": "${nodes.x.output}"},
        )

        assert resolve_interpolated_inputs(node, {"key": "value"}) is None

    def test_returns_none_for_non_agent_node_even_if_flagged(self) -> None:
        # Parse-time validation already rejects interpolate_inputs on a
        # non-agent node; this asserts the runtime helper is defensively
        # consistent with that guard rather than trusting a bypassed node.
        node = PipelineNode(
            id="n",
            type=NodeType.SCRIPT,
            script="echo hi",
            input_map={"key": "${nodes.x.output}"},
            interpolate_inputs=True,
        )

        assert resolve_interpolated_inputs(node, {"key": "value"}) is None

    def test_returns_resolved_inputs_when_opted_in(self) -> None:
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            input_map={"key": "${nodes.x.output}"},
            interpolate_inputs=True,
        )
        resolved = {"key": "resolved value"}

        assert resolve_interpolated_inputs(node, resolved) is resolved

    def test_raises_when_total_size_exceeds_budget(self) -> None:
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            input_map={"key": "${nodes.x.output}"},
            interpolate_inputs=True,
        )
        oversized = {"key": "x" * (_MAX_INTERPOLATED_PROMPT_CHARS + 1)}

        with pytest.raises(InterpolatedInputTooLargeError) as exc_info:
            resolve_interpolated_inputs(node, oversized)
        assert exc_info.value.node_id == "n"
        assert exc_info.value.observed_chars == _MAX_INTERPOLATED_PROMPT_CHARS + 1
        envelope = exc_info.value.envelope()
        assert envelope["code"] == "interpolated_input_too_large"
        assert envelope["node_id"] == "n"

    def test_within_budget_does_not_raise(self) -> None:
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            input_map={"key": "${nodes.x.output}"},
            interpolate_inputs=True,
        )
        within_budget = {"key": "x" * _MAX_INTERPOLATED_PROMPT_CHARS}

        assert resolve_interpolated_inputs(node, within_budget) == within_budget

    def test_budget_sums_across_multiple_keys(self) -> None:
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            input_map={"a": "${nodes.x.output}", "b": "${nodes.y.output}"},
            interpolate_inputs=True,
        )
        half = _MAX_INTERPOLATED_PROMPT_CHARS // 2
        oversized = {"a": "x" * (half + 1), "b": "y" * (half + 1)}

        with pytest.raises(InterpolatedInputTooLargeError):
            resolve_interpolated_inputs(node, oversized)


class TestBuildIoManifestInterpolatedInputs:
    """`_build_io_manifest` with `interpolated_inputs` provided (REQ-PIPELINE-065 AC-001)."""

    def test_interpolated_value_embedded_and_read_input_omitted(self) -> None:
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            input_map={"changelog": "${nodes.commits.output}"},
        )

        manifest = _build_io_manifest(node, Path("/nonexistent"), {"changelog": "feat: add widget"})

        assert manifest is not None
        assert "### Inputs (interpolated)" in manifest
        assert "feat: add widget" in manifest
        assert "Call `read_input`" not in manifest

    @pytest.mark.parametrize(
        "interpolated", [{"when_gate": "false"}, None], ids=["interpolated", "read_input"]
    )
    def test_an_input_with_an_edge_condition_says_it_held(
        self, interpolated: dict[str, str] | None
    ) -> None:
        """A delivered `false` under a `!= 'true'` condition must not read as a closed gate."""
        condition = "nodes.ready.NON_INTERACTIVE != 'true'"
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            input_map={"when_gate": "${nodes.ready.NON_INTERACTIVE}"},
            input_conditions={"when_gate": parse_when_expression(condition)},
        )

        manifest = _build_io_manifest(node, Path("/nonexistent"), interpolated)

        assert manifest is not None
        assert f"condition `{condition}`. It held" in manifest

    def test_every_declared_key_interpolated_when_opted_in(self) -> None:
        # AC-002: opt-in is per node, not per key -- every declared input key
        # is interpolated, none remain on the read_input path.
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            input_map={"a_key": "${nodes.x.output}", "b_key": "${pipeline.y}"},
        )

        manifest = _build_io_manifest(
            node, Path("/nonexistent"), {"a_key": "value-a", "b_key": "value-b"}
        )

        assert manifest is not None
        assert "value-a" in manifest
        assert "value-b" in manifest
        assert "### Inputs" in manifest
        assert "### Inputs (interpolated)" in manifest

    def test_multiline_value_stays_intact(self) -> None:
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            input_map={"diff": "${nodes.commits.output}"},
        )
        multiline_value = "line one\nline two\nline three"

        manifest = _build_io_manifest(node, Path("/nonexistent"), {"diff": multiline_value})

        assert manifest is not None
        assert multiline_value in manifest

    def test_none_leaves_manifest_unchanged_from_default(self) -> None:
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            input_map={"key": "${nodes.x.output}"},
        )

        without_arg = _build_io_manifest(node, Path("/nonexistent"))
        with_explicit_none = _build_io_manifest(node, Path("/nonexistent"), None)

        assert without_arg == with_explicit_none
        assert "Call `read_input`" in without_arg

    def test_output_section_unaffected_by_interpolation(self) -> None:
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            input_map={"key": "${nodes.x.output}"},
            output_schema={"summary": OutputField(type="string", required=True)},
        )

        manifest = _build_io_manifest(node, Path("/nonexistent"), {"key": "value"})

        assert manifest is not None
        assert "### Outputs" in manifest
        assert "`summary` (required, string)" in manifest
        assert "Call `write_output`" in manifest

    def test_multi_output_brief_directs_one_batched_call(self) -> None:
        node = PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="hi",
            output_schema={
                "summary": OutputField(type="string", required=True),
                "score": OutputField(type="number", required=False),
            },
        )

        manifest = _build_io_manifest(node, Path("/nonexistent"))

        assert manifest is not None
        assert "ONE `write_output` call" in manifest
        assert "`outputs` object map" in manifest
        assert "Call `write_output` for each" not in manifest


class TestBuildLlmCommandIoManifest:
    """`_build_llm_command` placement of the generated I/O manifest (AC-001)."""

    def test_manifest_omitted_when_not_provided(self, tmp_path: Path) -> None:
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
        )

        prompt = _prompt_from(cmd)
        assert "## I/O Manifest" not in prompt

    def test_manifest_appears_after_node_bundle_context(self, tmp_path: Path) -> None:
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="git-ops:git-optimize",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context="Run in 2-pass mode.",
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            pipeline_context="Project: artalized.",
            node_bundle_context="Phase 3: Analyze Commits.",
            io_manifest="## I/O Manifest\n\n### Inputs\n\n- `key`",
            inline_prompt=None,
        )

        prompt = _prompt_from(cmd)
        pipeline_idx = prompt.index("Project: artalized.")
        bundle_idx = prompt.index("Phase 3: Analyze Commits.")
        manifest_idx = prompt.index("## I/O Manifest")
        additional_idx = prompt.index("Run in 2-pass mode.")
        assert pipeline_idx < bundle_idx < manifest_idx < additional_idx

    def test_manifest_appears_after_slash_command_fallback(self, tmp_path: Path) -> None:
        # No node_bundle_context: the manifest still follows the `/{slash_name}`
        # fallback and precedes inline_prompt/additional_context.
        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context="Focus on security",
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            io_manifest="## I/O Manifest\n\n### Inputs\n\n- `key`",
        )

        prompt = _prompt_from(cmd)
        slash_idx = prompt.index("/acme.review")
        manifest_idx = prompt.index("## I/O Manifest")
        additional_idx = prompt.index("Focus on security")
        assert slash_idx < manifest_idx < additional_idx

    def test_manifest_precedes_interactive_directive(self, tmp_path: Path) -> None:
        from artalized_pipeline.runner import _INTERACTIVE_AGENT_DIRECTIVE

        mcp_path = tmp_path / "mcp.json"
        mcp_path.write_text("{}")

        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.guide",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp_path,
            interactive=True,
            io_manifest="## I/O Manifest\n\n### Inputs\n\n- `key`",
        )

        prompt = _prompt_from(cmd)
        manifest_idx = prompt.index("## I/O Manifest")
        directive_idx = prompt.index(_INTERACTIVE_AGENT_DIRECTIVE)
        assert manifest_idx < directive_idx


class TestExecuteAgentNodeIoManifest:
    """`execute_agent_node` wiring of the generated I/O manifest (AC-001, AC-004)."""

    def _make_bundle(self, workspace: Path, pack: str, node: str, content: str) -> None:
        bundle_dir = workspace / ".artalized" / "packs" / pack / "nodes" / node
        bundle_dir.mkdir(parents=True)
        (bundle_dir / "context.md").write_text(content)

    def test_manifest_injected_at_prompt_build_time_not_in_context_md(self, tmp_path: Path) -> None:
        self._make_bundle(tmp_path, "artalized", "chat", "# Chat Agent Context\n")
        _write_contract_json(
            tmp_path, "chat", {"name": "chat", "input": "text", "tools": ["human_input"]}
        )
        node = _make_workflow_node(
            skill="artalized:chat",
            contract="chat",
            input_map={"text": "${nodes.begin.output}"},
        )
        config = _make_config()

        with _patch_agent_spawn(stdout="") as mock:
            execute_agent_node(node, config, tmp_path, {}, "pipe-1")

        cmd = mock.call_args[0][0]
        prompt = _prompt_from(cmd)
        assert "## I/O Manifest" in prompt
        assert "`text`" in prompt

        on_disk = (
            tmp_path / ".artalized" / "packs" / "artalized" / "nodes" / "chat" / "context.md"
        ).read_text()
        assert "## I/O Manifest" not in on_disk

    def test_context_md_bytes_unchanged_on_disk(self, tmp_path: Path) -> None:
        content = "# Chat Agent Context\n\nSome fixed instructions.\n"
        self._make_bundle(tmp_path, "artalized", "chat", content)
        _write_contract_json(
            tmp_path, "chat", {"name": "chat", "input": "text", "tools": ["human_input"]}
        )
        node = _make_workflow_node(
            skill="artalized:chat",
            contract="chat",
            input_map={"text": "${nodes.begin.output}"},
        )
        config = _make_config()
        context_path = (
            tmp_path / ".artalized" / "packs" / "artalized" / "nodes" / "chat" / "context.md"
        )
        before = context_path.read_bytes()

        with _patch_agent_spawn(stdout=""):
            execute_agent_node(node, config, tmp_path, {}, "pipe-1")

        assert context_path.read_bytes() == before

    def test_manifest_byte_identical_across_runs_with_different_resolved_input(
        self, tmp_path: Path
    ) -> None:
        self._make_bundle(tmp_path, "artalized", "chat", "# Chat Agent Context\n")
        _write_contract_json(
            tmp_path, "chat", {"name": "chat", "input": "text", "tools": ["human_input"]}
        )
        config = _make_config()

        def _run_once(upstream_input: str) -> str:
            node = _make_workflow_node(
                skill="artalized:chat",
                contract="chat",
                input_map={"text": "${nodes.begin.output}"},
            )
            with _patch_agent_spawn(stdout="") as mock:
                execute_agent_node(
                    node,
                    config,
                    tmp_path,
                    {},
                    "pipe-1",
                    upstream_input=upstream_input,
                )
            cmd = mock.call_args[0][0]
            prompt = _prompt_from(cmd)
            return prompt[prompt.index("## I/O Manifest") :]

        manifest_run_1 = _run_once("first run's resolved upstream text")
        manifest_run_2 = _run_once("an entirely different resolved upstream text")

        assert manifest_run_1 == manifest_run_2


class TestExecuteAgentNodeInterpolatedInputs:
    """`execute_agent_node` wiring of `interpolated_inputs` (REQ-PIPELINE-065 AC-001)."""

    def _make_bundle(self, workspace: Path, pack: str, node: str, content: str) -> None:
        bundle_dir = workspace / ".artalized" / "packs" / pack / "nodes" / node
        bundle_dir.mkdir(parents=True)
        (bundle_dir / "context.md").write_text(content)

    def test_interpolated_value_reaches_built_prompt(self, tmp_path: Path) -> None:
        # A bundle that already carries the FIXED markers keeps this test on
        # the I/O manifest alone; the composed segment-free bundle's own
        # input-delivery prose is covered by
        # TestComposedBundleInputDelivery below (REQ-EXTENSION-099).
        self._make_bundle(
            tmp_path,
            "artalized",
            "chat",
            "<!-- BEGIN FIXED: MCP INPUT SEGMENT -->\n"
            "# Chat Agent Context\n"
            "<!-- END FIXED: MCP INPUT SEGMENT -->\n",
        )
        _write_contract_json(
            tmp_path, "chat", {"name": "chat", "input": "text", "tools": ["human_input"]}
        )
        node = _make_workflow_node(
            skill="artalized:chat",
            contract="chat",
            input_map={"text": "${nodes.begin.output}"},
        )
        config = _make_config()

        with _patch_agent_spawn(stdout="") as mock:
            execute_agent_node(
                node,
                config,
                tmp_path,
                {},
                "pipe-1",
                interpolated_inputs={"text": "the actual resolved upstream value"},
            )

        cmd = mock.call_args[0][0]
        prompt = _prompt_from(cmd)
        assert "the actual resolved upstream value" in prompt
        assert "Call `read_input`" not in prompt

    def test_none_keeps_read_input_instruction(self, tmp_path: Path) -> None:
        self._make_bundle(tmp_path, "artalized", "chat", "# Chat Agent Context\n")
        _write_contract_json(
            tmp_path, "chat", {"name": "chat", "input": "text", "tools": ["human_input"]}
        )
        node = _make_workflow_node(
            skill="artalized:chat",
            contract="chat",
            input_map={"text": "${nodes.begin.output}"},
        )
        config = _make_config()

        with _patch_agent_spawn(stdout="") as mock:
            execute_agent_node(node, config, tmp_path, {}, "pipe-1")

        cmd = mock.call_args[0][0]
        prompt = _prompt_from(cmd)
        assert "Call `read_input`" in prompt

    def test_no_manifest_section_when_node_declares_neither(self, tmp_path: Path) -> None:
        self._make_bundle(tmp_path, "artalized", "start_echo", "# Echo\n")
        node = _make_workflow_node(skill="artalized:start_echo")
        config = _make_config()

        with _patch_agent_spawn(stdout="") as mock:
            execute_agent_node(node, config, tmp_path, {}, "pipe-1")

        cmd = mock.call_args[0][0]
        prompt = _prompt_from(cmd)
        assert "## I/O Manifest" not in prompt


class TestComposedBundleInputDelivery:
    """The prompt a segment-free bundle reaches the agent with, per input-delivery mode.

    REQ-EXTENSION-099 AC-005 (DEV-002): live folded run 01a18e92 still spent a
    ``read_input`` turn on an interpolating node, because the composed MCP input
    segment illustrated ``read_input(name="upstream_output")`` beside the
    manifest's do-not-call note, and the key's empty value rendered as nothing.
    These tests drive the real spawn path (bundle composition plus I/O manifest
    in one built command), the seam the defect crossed.
    """

    _BUNDLE = "## Agent Logic\n\nSummarise the upstream text.\n"

    def _make_bundle(self, workspace: Path) -> None:
        bundle_dir = workspace / ".artalized" / "packs" / "artalized" / "nodes" / "chat"
        bundle_dir.mkdir(parents=True)
        (bundle_dir / "context.md").write_text(self._BUNDLE)
        _write_contract_json(
            workspace, "chat", {"name": "chat", "input": "text", "tools": ["human_input"]}
        )

    def _prompt(self, workspace: Path, interpolated_inputs: "dict[str, str] | None") -> str:
        self._make_bundle(workspace)
        node = _make_workflow_node(
            skill="artalized:chat",
            contract="chat",
            input_map={"upstream_output": "${nodes.begin.output}", "tag": "${pipeline.tag}"},
        )
        with _patch_agent_spawn(stdout="") as mock:
            execute_agent_node(
                node,
                _make_config(),
                workspace,
                {},
                "pipe-1",
                interpolated_inputs=interpolated_inputs,
            )
        return _prompt_from(mock.call_args[0][0])

    def test_interpolating_node_is_shown_no_read_input_call(self, tmp_path: Path) -> None:
        prompt = self._prompt(tmp_path, {"upstream_output": "upstream text", "tag": "REQ-X"})

        assert "## MCP Input Segment" in prompt
        assert "read_input(name=" not in prompt
        assert "Call `read_input`" not in prompt
        assert "already in your prompt, no `read_input` call" in prompt
        assert "INPUT DELIVERY" not in prompt

    def test_read_input_node_keeps_the_read_input_illustration(self, tmp_path: Path) -> None:
        prompt = self._prompt(tmp_path, None)

        assert 'read_input(name="upstream_output")' in prompt
        assert "Call `read_input` once for each key below:" in prompt
        assert "already in your prompt" not in prompt
        assert "INPUT DELIVERY" not in prompt

    def test_empty_interpolated_value_is_named_as_empty(self, tmp_path: Path) -> None:
        # The folded run's core_principles case: upstream_output resolved to
        # the start node's empty output.
        prompt = self._prompt(tmp_path, {"upstream_output": "", "tag": "REQ-X"})

        empty_section = prompt.split("#### `upstream_output`", 1)[1].split("#### `tag`", 1)[0]
        assert EMPTY_INTERPOLATED_VALUE_TEXT in empty_section
        assert "read_input(name=" not in prompt

    def test_non_empty_value_is_not_marked_empty(self, tmp_path: Path) -> None:
        prompt = self._prompt(tmp_path, {"upstream_output": "upstream text", "tag": "REQ-X"})

        assert EMPTY_INTERPOLATED_VALUE_TEXT not in prompt


# ---------------------------------------------------------------------------
# TC-002: `scripted` ai_tool (AC-002)
# Exercises the real runner/binding path (no monkeypatching): agent nodes
# return fixture-defined outputs, logic nodes take fixture-defined routes.
# ---------------------------------------------------------------------------


class TestScriptedAiTool:
    """The first-class `scripted` ai_tool used by the e2e harness."""

    def _scripted_config(self) -> PipelineConfig:
        return _make_config(ai_tool="scripted")

    def test_agent_node_returns_fixture_output(self, tmp_path):
        register_scripted_fixture(
            "pipe-scripted", ScriptedFixture(agent_outputs={"plan": "GROUP-A\nGROUP-B"})
        )
        try:
            node = _make_workflow_node(node_id="plan")
            output, session_id = execute_agent_node(
                node, self._scripted_config(), tmp_path, {}, "pipe-scripted"
            )
        finally:
            clear_scripted_fixture("pipe-scripted")

        assert output == "GROUP-A\nGROUP-B"
        assert session_id is None

    def test_logic_node_takes_fixture_route(self, tmp_path):
        register_scripted_fixture(
            "pipe-scripted",
            ScriptedFixture(agent_router_routes={"route_approval": "approval-needed"}),
        )
        try:
            node = PipelineNode(
                id="route_approval",
                type=NodeType.AGENT_ROUTER,
                additional_context="Approval required?",
            )
            result = execute_agent_router_node(
                node,
                self._scripted_config(),
                tmp_path,
                {},
                "pipe-scripted",
                ["auto", "approval-needed"],
            )
        finally:
            clear_scripted_fixture("pipe-scripted")

        # Not the first declared key — proves the route is fixture-driven, not
        # the noop "first branch" fallback.
        assert result == "approval-needed"

    def test_no_subprocess_invoked(self, tmp_path):
        """`scripted` runs entirely in-process — never shells out."""
        register_scripted_fixture("pipe-scripted", ScriptedFixture(agent_outputs={"plan": "x"}))
        try:
            with patch("artalized_pipeline.runner.run_extension") as mock_run:
                node = _make_workflow_node(node_id="plan")
                execute_agent_node(node, self._scripted_config(), tmp_path, {}, "pipe-scripted")
            mock_run.assert_not_called()
        finally:
            clear_scripted_fixture("pipe-scripted")

    def test_unmapped_agent_node_raises(self, tmp_path):
        register_scripted_fixture("pipe-scripted", ScriptedFixture(agent_outputs={}))
        try:
            node = _make_workflow_node(node_id="plan")
            with pytest.raises(NodeExecutionError) as exc:
                execute_agent_node(node, self._scripted_config(), tmp_path, {}, "pipe-scripted")
        finally:
            clear_scripted_fixture("pipe-scripted")
        assert "no agent output mapped for node 'plan'" in str(exc.value)

    def test_unmapped_logic_node_raises(self, tmp_path):
        register_scripted_fixture("pipe-scripted", ScriptedFixture(agent_router_routes={}))
        try:
            node = PipelineNode(id="route", type=NodeType.AGENT_ROUTER, additional_context="?")
            with pytest.raises(NodeExecutionError) as exc:
                execute_agent_router_node(
                    node,
                    self._scripted_config(),
                    tmp_path,
                    {},
                    "pipe-scripted",
                    ["auto", "approval-needed"],
                )
        finally:
            clear_scripted_fixture("pipe-scripted")
        assert "no agent_router route mapped for node 'route'" in str(exc.value)

    def test_agent_router_route_not_a_branch_key_raises(self, tmp_path):
        register_scripted_fixture(
            "pipe-scripted", ScriptedFixture(agent_router_routes={"route": "nonsense"})
        )
        try:
            node = PipelineNode(id="route", type=NodeType.AGENT_ROUTER, additional_context="?")
            with pytest.raises(NodeExecutionError) as exc:
                execute_agent_router_node(
                    node,
                    self._scripted_config(),
                    tmp_path,
                    {},
                    "pipe-scripted",
                    ["auto", "approval-needed"],
                )
        finally:
            clear_scripted_fixture("pipe-scripted")
        assert "is not a declared branch key" in str(exc.value)

    def test_no_fixture_registered_raises(self, tmp_path):
        clear_scripted_fixture("pipe-unregistered")
        node = _make_workflow_node(node_id="plan")
        with pytest.raises(NodeExecutionError) as exc:
            execute_agent_node(node, self._scripted_config(), tmp_path, {}, "pipe-unregistered")
        assert "no fixture is registered" in str(exc.value)

    def test_multiple_scripted_nodes_resolve_independently(self, tmp_path):
        """A single fixture drives several agent + logic nodes deterministically."""
        register_scripted_fixture(
            "pipe-multi",
            ScriptedFixture(
                agent_outputs={"plan": "PLAN", "summarize": "SUMMARY"},
                agent_router_routes={"gate_a": "auto", "gate_b": "approval-needed"},
            ),
        )
        config = self._scripted_config()
        try:
            plan_out, _ = execute_agent_node(
                _make_workflow_node(node_id="plan"), config, tmp_path, {}, "pipe-multi"
            )
            summary_out, _ = execute_agent_node(
                _make_workflow_node(node_id="summarize"),
                config,
                tmp_path,
                {},
                "pipe-multi",
            )
            gate_a = execute_agent_router_node(
                PipelineNode(id="gate_a", type=NodeType.AGENT_ROUTER, additional_context="?"),
                config,
                tmp_path,
                {},
                "pipe-multi",
                ["auto", "approval-needed"],
            )
            gate_b = execute_agent_router_node(
                PipelineNode(id="gate_b", type=NodeType.AGENT_ROUTER, additional_context="?"),
                config,
                tmp_path,
                {},
                "pipe-multi",
                ["auto", "approval-needed"],
            )
        finally:
            clear_scripted_fixture("pipe-multi")

        assert plan_out == "PLAN"
        assert summary_out == "SUMMARY"
        assert gate_a == "auto"
        assert gate_b == "approval-needed"

    def test_dispatch_through_execute_node(self, tmp_path):
        """The public `execute_node` dispatcher honours the scripted fixture."""
        register_scripted_fixture(
            "pipe-dispatch",
            ScriptedFixture(
                agent_outputs={"plan": "PLAN"}, agent_router_routes={"gate": "approval-needed"}
            ),
        )
        config = self._scripted_config()
        try:
            agent_out, _ = execute_node(
                _make_workflow_node(node_id="plan"), config, tmp_path, {}, "pipe-dispatch"
            )
            logic_out, _ = execute_node(
                PipelineNode(id="gate", type=NodeType.AGENT_ROUTER, additional_context="?"),
                config,
                tmp_path,
                {},
                "pipe-dispatch",
                branch_keys=["auto", "approval-needed"],
            )
        finally:
            clear_scripted_fixture("pipe-dispatch")

        assert agent_out == "PLAN"
        assert logic_out == "approval-needed"


class TestSeedScriptedAgentOutput:
    """`scripted` ai_tool JSON-object outputs are seeded into run_variables.

    bug-022: an explicit JSON ``null`` value must be skipped (never
    persisted), mirroring server/artalized_server/mcp.py::_tool_write_output's AC-004
    null-rejection rule.
    """

    def _scripted_config(self) -> PipelineConfig:
        return _make_config(ai_tool="scripted")

    def test_typed_output_keys_are_persisted(self, tmp_path):
        db_path = tmp_path / "state.db"
        register_scripted_fixture(
            "pipe-seed",
            ScriptedFixture(agent_outputs={"plan": json.dumps({"summary": "ok"})}),
        )
        try:
            execute_agent_node(
                _make_workflow_node(node_id="plan"),
                self._scripted_config(),
                tmp_path,
                {},
                "pipe-seed",
                run_id="run-seed",
                db_path=db_path,
            )
        finally:
            clear_scripted_fixture("pipe-seed")

        state = SQLiteStateStore(db_path)
        assert state.get_variable("run-seed", "nodes.plan.output", "summary") == "ok"

    def test_null_value_is_not_persisted(self, tmp_path):
        db_path = tmp_path / "state.db"
        register_scripted_fixture(
            "pipe-seed-null",
            ScriptedFixture(
                agent_outputs={"plan": json.dumps({"summary": "ok", "optional": None})}
            ),
        )
        try:
            execute_agent_node(
                _make_workflow_node(node_id="plan"),
                self._scripted_config(),
                tmp_path,
                {},
                "pipe-seed-null",
                run_id="run-seed-null",
                db_path=db_path,
            )
        finally:
            clear_scripted_fixture("pipe-seed-null")

        state = SQLiteStateStore(db_path)
        assert state.get_variable("run-seed-null", "nodes.plan.output", "summary") == "ok"
        assert state.get_variable("run-seed-null", "nodes.plan.output", "optional") is None
        assert "optional" not in state.list_variables("run-seed-null", "nodes.plan.output")


# ---------------------------------------------------------------------------
# Streaming agent invocation (stream-json) — REQ-PIPELINE-058 task 03
# ---------------------------------------------------------------------------


class TestStreamingCommandFlag:
    """`_build_llm_command` appends stream-json only when `output_format` asks for it."""

    def test_streaming_appends_stream_json_and_verbose(self, tmp_path):
        mcp = tmp_path / "mcp.json"
        mcp.write_text("{}", encoding="utf-8")
        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp,
            output_format="stream-json",
        )
        assert "--output-format" in cmd
        idx = cmd.index("--output-format")
        assert cmd[idx + 1] == "stream-json"
        assert "--verbose" in cmd

    def test_blocking_default_omits_stream_json(self, tmp_path):
        mcp = tmp_path / "mcp.json"
        mcp.write_text("{}", encoding="utf-8")
        cmd = _build_llm_command(
            ai_tool="claude",
            skill="acme.review",
            model_id=None,
            context=ContextMode.FRESH,
            additional_context=None,
            predecessor_session_id=None,
            mcp_config_path=mcp,
        )
        assert "--output-format" not in cmd
        assert "stream-json" not in cmd


class TestRenderStreamJsonEvent:
    """`_render_stream_json_event` turns events into readable incremental text."""

    def test_assistant_text_block(self):
        event = {
            "type": "assistant",
            "message": {"content": [{"type": "text", "text": "Thinking about it"}]},
        }
        assert _render_stream_json_event(event) == [("text", "Thinking about it")]

    def test_assistant_thinking_block(self):
        # arch-005: a `thinking` block renders as a distinct `thinking` kind so
        # the caller can wire-tag it and the UI shows reasoning separately.
        event = {
            "type": "assistant",
            "message": {
                "content": [
                    {"type": "thinking", "thinking": "Let me reason about this."},
                    {"type": "text", "text": "Here is my answer."},
                ]
            },
        }
        assert _render_stream_json_event(event) == [
            ("thinking", "Let me reason about this."),
            ("text", "Here is my answer."),
        ]

    def test_empty_thinking_block_is_skipped(self):
        # display: "omitted" yields an empty thinking field; nothing to render.
        event = {
            "type": "assistant",
            "message": {"content": [{"type": "thinking", "thinking": ""}]},
        }
        assert _render_stream_json_event(event) == []

    def test_assistant_tool_use_block(self):
        event = {
            "type": "assistant",
            "message": {
                "content": [{"type": "tool_use", "name": "Read", "input": {"path": "a.py"}}]
            },
        }
        rendered = _render_stream_json_event(event)
        assert len(rendered) == 1
        kind, text = rendered[0]
        assert kind == "tool"
        assert "[tool] Read" in text
        assert "a.py" in text

    def test_tool_result_block(self):
        event = {
            "type": "user",
            "message": {"content": [{"type": "tool_result", "content": "file contents"}]},
        }
        rendered = _render_stream_json_event(event)
        assert len(rendered) == 1
        kind, text = rendered[0]
        assert kind == "tool"
        assert "[tool result]" in text
        assert "file contents" in text

    def test_human_input_tool_use_and_result_suppressed(self):
        # bug-010: the human_input HITL turn renders via the parallel prompt/
        # reply channel, so its tool_use and matching tool_result are dropped
        # from the flat output stream — no raw JSON dump duplicating the bubble.
        seen: set[str] = set()
        use_event = {
            "type": "assistant",
            "message": {
                "content": [
                    {
                        "type": "tool_use",
                        "id": "tu-1",
                        "name": "mcp__artalized_human_input",
                        "input": {"prompt": "What's on your mind?"},
                    }
                ]
            },
        }
        assert _render_stream_json_event(use_event, seen) == []
        assert "tu-1" in seen

        result_event = {
            "type": "user",
            "message": {
                "content": [{"type": "tool_result", "tool_use_id": "tu-1", "content": "hi"}]
            },
        }
        assert _render_stream_json_event(result_event, seen) == []

    def test_non_human_input_tool_result_not_suppressed(self):
        # An unrelated tool_result (id not tracked as human_input) still renders.
        seen: set[str] = {"tu-1"}
        result_event = {
            "type": "user",
            "message": {
                "content": [{"type": "tool_result", "tool_use_id": "tu-9", "content": "data"}]
            },
        }
        rendered = _render_stream_json_event(result_event, seen)
        assert len(rendered) == 1
        assert rendered[0][0] == "tool"

    def test_result_event_returns_final_text(self):
        assert _render_stream_json_event({"type": "result", "result": "DONE"}) == [
            ("result", "DONE")
        ]

    def test_system_init_returns_empty(self):
        event = {"type": "system", "subtype": "init", "session_id": "sess-1"}
        assert _render_stream_json_event(event) == []

    def test_unknown_shape_returns_empty_not_raises(self):
        assert _render_stream_json_event({"type": "mystery"}) == []
        assert _render_stream_json_event({}) == []


class TestExtractStreamJsonSessionId:
    def test_reads_init_session_id(self):
        event = {"type": "system", "subtype": "init", "session_id": "sess-42"}
        assert _extract_stream_json_session_id(event) == "sess-42"

    def test_reads_bare_session_id(self):
        assert _extract_stream_json_session_id({"session_id": "s-9"}) == "s-9"

    def test_absent_session_id_returns_none(self):
        assert _extract_stream_json_session_id({"type": "assistant"}) is None


def _make_stream_json_script(tmp_path, lines: list[str]) -> list[str]:
    """Build a `sh -c` command that emits the given stream-json lines to stdout."""
    script = "\n".join(f'printf "%s\\n" {json.dumps(line)}' for line in lines)
    script_path = tmp_path / "fake_agent.sh"
    script_path.write_text(script, encoding="utf-8")
    return ["/bin/sh", str(script_path)]


class TestStreamAgentJson:
    """`_stream_agent_json` parses events, emits/persists chunks, returns result."""

    def _lines(self):
        return [
            json.dumps({"type": "system", "subtype": "init", "session_id": "sess-x"}),
            json.dumps(
                {
                    "type": "assistant",
                    "message": {"content": [{"type": "text", "text": "step one"}]},
                }
            ),
            json.dumps(
                {
                    "type": "assistant",
                    "message": {
                        "content": [{"type": "tool_use", "name": "Grep", "input": {"q": "x"}}]
                    },
                }
            ),
            json.dumps({"type": "result", "result": "FINAL RESULT"}),
        ]

    def test_emits_chunks_and_returns_final_result(self, tmp_path):
        import asyncio

        cmd = _make_stream_json_script(tmp_path, self._lines())
        registry = StreamRegistry()
        received: list[OutputChunk] = []
        registry.subscribe("run-1", "nr-1", received.append)

        rc, raw, err, session_id, final_result, _usage = asyncio.run(
            _stream_agent_json(
                cmd,
                policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                run_id="run-1",
                node_run_id="nr-1",
                registry=registry,
                chunk_sink=None,
                workspace_root=tmp_path,
            )
        )

        assert rc == 0
        assert session_id == "sess-x"
        assert final_result == "FINAL RESULT"
        texts = [c.text for c in received]
        assert "step one" in texts
        assert any("[tool] Grep" in t for t in texts)
        # The terminal `result` event is not re-emitted as an output chunk; its
        # text is returned as final_result (node_runs.output), never streamed
        # again. Here no assistant `text` block carried it, so it does not
        # appear in the live stream at all.
        assert "FINAL RESULT" not in texts

    def test_result_event_not_duplicated_when_matching_assistant_text(self, tmp_path):
        """bug-004: the final assistant message and the `result` event carry the
        same text (the real Claude stream-json shape). That text must appear
        exactly once in the emitted/persisted chunk stream, not twice."""
        import asyncio

        plan = '{"groups":[{"message":"chore: add file","files":["test"]}]}'
        lines = [
            json.dumps({"type": "system", "subtype": "init", "session_id": "s"}),
            json.dumps(
                {
                    "type": "assistant",
                    "message": {"content": [{"type": "text", "text": plan}]},
                }
            ),
            json.dumps({"type": "result", "result": plan}),
        ]
        cmd = _make_stream_json_script(tmp_path, lines)
        registry = StreamRegistry()
        received: list[OutputChunk] = []
        registry.subscribe("run-1", "nr-1", received.append)

        rc, raw, err, session_id, final_result, _usage = asyncio.run(
            _stream_agent_json(
                cmd,
                policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                run_id="run-1",
                node_run_id="nr-1",
                registry=registry,
                chunk_sink=None,
                workspace_root=tmp_path,
            )
        )

        assert rc == 0
        assert final_result == plan
        texts = [c.text for c in received]
        # The plan streamed once via the assistant message; the result event is
        # not re-emitted, so the folded transcript (join of chunks) shows it once.
        assert texts.count(plan) == 1
        assert "".join(texts).count(plan) == 1

    def test_result_event_does_not_duplicate_final_text_chunk(self, tmp_path):
        # bug-011: a stream whose final assistant `text` block is echoed by the
        # terminal `result` event must stream that closing text exactly once. The
        # UI coalesces consecutive non-thinking chunks, so a duplicate result
        # chunk double-renders the closing message. node_runs.output (the
        # returned final_result) must still equal the result text.
        import asyncio

        closing = "All done. Here is the summary."
        lines = [
            json.dumps(
                {
                    "type": "assistant",
                    "message": {"content": [{"type": "text", "text": closing}]},
                }
            ),
            json.dumps({"type": "result", "result": closing}),
        ]
        cmd = _make_stream_json_script(tmp_path, lines)

        # Seed a real node run so persisted chunks survive the FK constraint.
        store = IdentityStore(tmp_path / "state.db")
        branch = store.create_branch("pipe-A", "main")
        run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
        node_run = store.create_node_run(run["id"], "agent-node")
        run_id, node_run_id = run["id"], node_run["id"]
        sink = _ChunkSink(store, run_id, node_run_id)

        registry = StreamRegistry()
        received: list[OutputChunk] = []
        registry.subscribe(run_id, node_run_id, received.append)

        rc, raw, err, session_id, final_result, _usage = asyncio.run(
            _stream_agent_json(
                cmd,
                policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                run_id=run_id,
                node_run_id=node_run_id,
                registry=registry,
                chunk_sink=sink,
                workspace_root=tmp_path,
            )
        )

        assert rc == 0
        # node_runs.output is unchanged: it equals the terminal result text.
        assert final_result == closing
        # The closing text is streamed exactly once (from the assistant `text`
        # block), not re-emitted by the terminal `result` event.
        emitted = [c.text for c in received]
        assert emitted.count(closing) == 1
        persisted = [c["content"] for c in store.list_output_chunks(node_run_id)]
        assert persisted.count(closing) == 1

    def test_falls_back_to_assistant_text_when_no_result_event(self, tmp_path):
        import asyncio

        lines = [
            json.dumps(
                {
                    "type": "assistant",
                    "message": {"content": [{"type": "text", "text": "only text"}]},
                }
            )
        ]
        cmd = _make_stream_json_script(tmp_path, lines)
        rc, raw, err, session_id, final_result, _usage = asyncio.run(
            _stream_agent_json(
                cmd,
                policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                run_id="run-1",
                node_run_id="nr-1",
                registry=None,
                chunk_sink=None,
                workspace_root=tmp_path,
            )
        )
        assert rc == 0
        assert final_result == "only text"

    def test_thinking_wire_tagged_and_excluded_from_result(self, tmp_path):
        # arch-005 end-to-end: reasoning streams with the thinking prefix and
        # never leaks into the structured final result (the answer text only).
        import asyncio

        from artalized_pipeline.runner import _THINKING_CHUNK_PREFIX

        lines = [
            json.dumps(
                {
                    "type": "assistant",
                    "message": {
                        "content": [
                            {"type": "thinking", "thinking": "weigh the options"},
                            {"type": "text", "text": "my answer"},
                        ]
                    },
                }
            ),
        ]
        cmd = _make_stream_json_script(tmp_path, lines)
        registry = StreamRegistry()
        received: list[OutputChunk] = []
        registry.subscribe("run-1", "nr-1", received.append)
        rc, raw, err, session_id, final_result, _usage = asyncio.run(
            _stream_agent_json(
                cmd,
                policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                run_id="run-1",
                node_run_id="nr-1",
                registry=registry,
                chunk_sink=None,
                workspace_root=tmp_path,
            )
        )
        assert rc == 0
        texts = [c.text for c in received]
        assert f"{_THINKING_CHUNK_PREFIX}weigh the options" in texts
        assert "my answer" in texts
        # Reasoning is excluded from the fallback final result.
        assert final_result == "my answer"

    def test_human_input_dialog_not_double_rendered(self, tmp_path):
        # bug-010: a human_input tool_use + its matching tool_result produce no
        # flat output chunks (the HITL channel renders that turn).
        import asyncio

        lines = [
            json.dumps(
                {
                    "type": "assistant",
                    "message": {
                        "content": [
                            {
                                "type": "tool_use",
                                "id": "tu-1",
                                "name": "mcp__artalized_human_input",
                                "input": {"prompt": "hello?"},
                            }
                        ]
                    },
                }
            ),
            json.dumps(
                {
                    "type": "user",
                    "message": {
                        "content": [
                            {
                                "type": "tool_result",
                                "tool_use_id": "tu-1",
                                "content": "hi there",
                            }
                        ]
                    },
                }
            ),
            json.dumps({"type": "result", "result": "done"}),
        ]
        cmd = _make_stream_json_script(tmp_path, lines)
        registry = StreamRegistry()
        received: list[OutputChunk] = []
        registry.subscribe("run-1", "nr-1", received.append)
        rc, raw, err, session_id, final_result, _usage = asyncio.run(
            _stream_agent_json(
                cmd,
                policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                run_id="run-1",
                node_run_id="nr-1",
                registry=registry,
                chunk_sink=None,
                workspace_root=tmp_path,
            )
        )
        assert rc == 0
        texts = [c.text for c in received]
        assert not any("human_input" in t for t in texts)
        assert not any("[tool result]" in t for t in texts)
        assert "hi there" not in texts
        # The terminal `result` event is not re-emitted as an output chunk; its
        # text is returned as final_result instead (bug-011).
        assert "done" not in texts
        assert final_result == "done"

    def test_env_forwarded_to_subprocess(self, tmp_path):
        # arch-005: MAX_THINKING_TOKENS (set on the agent env) reaches the tool.
        import asyncio

        script_path = tmp_path / "echo_env.sh"
        script_path.write_text(
            'printf "%s\\n" "{\\"type\\":\\"result\\",\\"result\\":\\"$MAX_THINKING_TOKENS\\"}"',
            encoding="utf-8",
        )
        cmd = ["/bin/sh", str(script_path)]
        policy = SandboxPolicy.for_execution(
            tmp_path, home_dir=tmp_path / "home", env={"MAX_THINKING_TOKENS": "4242"}
        )
        rc, raw, err, session_id, final_result, _usage = asyncio.run(
            _stream_agent_json(
                cmd,
                policy=policy,
                run_id="run-1",
                node_run_id="nr-1",
                registry=None,
                chunk_sink=None,
                workspace_root=tmp_path,
            )
        )
        assert rc == 0
        assert final_result == "4242"

    def test_tolerates_malformed_json_line(self, tmp_path):
        import asyncio

        lines = [
            "not-json-at-all",
            json.dumps({"type": "result", "result": "OK"}),
        ]
        cmd = _make_stream_json_script(tmp_path, lines)
        registry = StreamRegistry()
        received: list[OutputChunk] = []
        registry.subscribe("run-1", "nr-1", received.append)
        rc, raw, err, session_id, final_result, _usage = asyncio.run(
            _stream_agent_json(
                cmd,
                policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                run_id="run-1",
                node_run_id="nr-1",
                registry=registry,
                chunk_sink=None,
                workspace_root=tmp_path,
            )
        )
        assert rc == 0
        assert final_result == "OK"
        # The malformed line is surfaced verbatim rather than dropped.
        assert any("not-json-at-all" in c.text for c in received)


# Bounds the wait of a failing run only; a passing run never waits this long.
_ACKNOWLEDGE_SECONDS = 20.0


def _make_acknowledged_mock_exe(tmp_path: Path, lines: list[str]) -> str:
    """Write an executable that prints a line only once the line before it was received.

    After each line it waits for the file ``received-<n>``, which the test creates when
    line ``n`` reaches the registry, and exits 3 when that never happens. The script
    ignores all CLI args (``--skill``/``--input``/... ), so it stands in for the mock
    agent binary.
    """
    script = (
        "#!/usr/bin/env python3\n"
        "import pathlib, sys, time\n"
        f"lines = {json.dumps(lines)}\n"
        f"received = pathlib.Path({str(tmp_path)!r})\n"
        "for i, line in enumerate(lines):\n"
        "    sys.stdout.write(line + '\\n')\n"
        "    sys.stdout.flush()\n"
        f"    deadline = time.monotonic() + {_ACKNOWLEDGE_SECONDS!r}\n"
        "    while not (received / f'received-{i}').exists():\n"
        "        if time.monotonic() > deadline:\n"
        "            sys.exit(3)\n"
        "        time.sleep(0.005)\n"
    )
    exe = tmp_path / "acknowledged_mock_agent.py"
    exe.write_text(script, encoding="utf-8")
    exe.chmod(0o755)
    return str(exe)


class TestExecuteMockAgentStreamsIncrementally:
    """bug-006: the streaming mock path must emit/persist each chunk as the mock
    agent produces it — preserving the per-line cadence — not buffer the whole
    output and burst it after the subprocess (and node) have completed.
    """

    def _node(self) -> PipelineNode:
        return PipelineNode(id="doer", type=NodeType.AGENT, skill="mock:stream")

    def test_chunks_emitted_incrementally_not_burst(self, tmp_path):
        lines = [
            "Reasoning: reading the upstream input.",
            "[tool] write_output — recording the result.",
            "Reasoning: composing the final answer.",
            '{"processed_output": "done"}',
        ]
        exe = _make_acknowledged_mock_exe(tmp_path, lines)

        registry = StreamRegistry()
        received: list[str] = []

        def acknowledge(chunk) -> None:
            (tmp_path / f"received-{len(received)}").touch()
            received.append(chunk.text)

        registry.subscribe("run-1", "nr-1", acknowledge)

        # AC-004: the mock prints a line only after the one before it was emitted, so a
        # runner that buffers the output until the process exits makes the mock exit 3.
        with patch("artalized_pipeline.runner._resolve_mock_agent_exe", return_value=exe):
            final_output, session_id = _execute_mock_agent(
                node=self._node(),
                pipeline_id="p",
                workspace_root=tmp_path,
                upstream_input="in",
                node_run_id="nr-1",
                db_path=None,
                streaming=True,
                run_id="run-1",
                registry=registry,
            )

        # AC-006: only the trailing structured line is the node's final output.
        assert final_output == '{"processed_output": "done"}'
        assert session_id is None
        # Every reasoning/tool line streamed through, in order.
        assert [text.rstrip("\n") for text in received] == lines

    def test_nonzero_exit_raises_node_execution_error(self, tmp_path):
        exe = tmp_path / "failing_mock_agent.sh"
        exe.write_text("#!/bin/sh\necho boom >&2\nexit 3\n", encoding="utf-8")
        exe.chmod(0o755)

        with patch("artalized_pipeline.runner._resolve_mock_agent_exe", return_value=str(exe)):
            with pytest.raises(NodeExecutionError) as exc:
                _execute_mock_agent(
                    node=self._node(),
                    pipeline_id="p",
                    workspace_root=tmp_path,
                    upstream_input="in",
                    node_run_id="nr-1",
                    db_path=None,
                    streaming=True,
                    run_id="run-1",
                    registry=None,
                )
        assert "code 3" in str(exc.value)


class TestMockWorkflowResolvesThroughThePackLayers:
    """REQ-PLATFORM-031: the engine resolves the mock workflow, not the agent.

    The mock agent's own lookup is relative to its working directory, which is
    the workspace -- so a mock workflow shipped by a platform-resolved pack
    would be invisible to it, and unreadable inside the sandbox besides.
    """

    @pytest.fixture
    def platform_pack(self, tmp_path: Path, monkeypatch) -> Path:
        pack_source = tmp_path / "platform" / "packs"
        workflow = pack_source / "reference" / "mock-workflows" / "greet.yaml"
        workflow.parent.mkdir(parents=True)
        workflow.write_text("name: greet\nstdout: []\n")
        monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
        return pack_source

    def test_the_resolved_workflow_is_passed_to_the_agent(
        self, tmp_path: Path, platform_pack: Path
    ):
        workspace = tmp_path / "ws"
        workspace.mkdir()
        # REQ-PLATFORM-046: mock-workflow resolution is pack-scoped -- the
        # node's own resolved pack (set by startup binding resolution
        # alongside `skill`) is the implicit pack a bare workflow name
        # resolves against.
        node = _make_workflow_node(skill="mock:greet", pack="reference")

        with patch(
            "artalized_pipeline.runner.run_extension",
            return_value=_mock_run(stdout=""),
        ) as mock:
            execute_agent_node(
                node, _make_config(ai_tool="artalized-mock-agent"), workspace, {}, "p-1"
            )

        cmd = mock.call_args[0][0]
        expected = platform_pack / "reference" / "mock-workflows" / "greet.yaml"
        assert "--workflow-file" in cmd
        assert cmd[cmd.index("--workflow-file") + 1] == str(expected)
        # The pack directory, and only it, is readable inside the sandbox.
        policy = mock.call_args[0][1]
        assert platform_pack / "reference" in policy.readable_paths
        assert platform_pack not in policy.readable_paths

    def test_an_unresolvable_workflow_omits_the_flag(self, tmp_path: Path, platform_pack):
        workspace = tmp_path / "ws"
        workspace.mkdir()
        node = _make_workflow_node(skill="mock:absent")

        with patch(
            "artalized_pipeline.runner.run_extension",
            return_value=_mock_run(stdout=""),
        ) as mock:
            execute_agent_node(
                node, _make_config(ai_tool="artalized-mock-agent"), workspace, {}, "p-1"
            )

        assert "--workflow-file" not in mock.call_args[0][0]


class TestAgentPromptFileResolvesThroughThePackLayers:
    """An agent ``prompt_file:`` resolves exactly like a ``script:`` address.

    Workspace first, then the platform source of a first-party pack, so a
    platform-shipped prompt file reaches the AI tool even though the workspace
    holds no copy. The file is read in the engine process and handed over as
    prompt text, so no sandbox grant is involved; only the resolution is.
    """

    @pytest.fixture
    def platform_pack(self, tmp_path: Path, monkeypatch) -> Path:
        pack_source = tmp_path / "platform" / "packs"
        prompt = pack_source / "atlas" / "prompts" / "analyze.md"
        prompt.parent.mkdir(parents=True)
        prompt.write_text("Analyse the repository layout.\n")
        monkeypatch.setenv(PACK_SOURCE_ENV_VAR, str(pack_source))
        return pack_source

    def test_a_platform_resolved_prompt_file_becomes_the_prompt(
        self, tmp_path: Path, platform_pack: Path
    ):
        workspace = tmp_path / "ws"
        workspace.mkdir()
        node = PipelineNode(
            id="analyze",
            type=NodeType.AGENT,
            prompt_file=pack_address("atlas", "prompts", "analyze.md"),
        )

        with patched_agent_spawn(
            stdout='{"type":"result","result":"done","session_id":"s1"}\n'
        ) as spawn:
            execute_agent_node(node, _make_config(), workspace, {}, "pipe-1")

        cmd = spawn.call_args[0][0]
        assert "Analyse the repository layout." in cmd[cmd.index("-p") + 1]

    def test_an_unresolvable_prompt_file_names_node_and_address(
        self, tmp_path: Path, platform_pack: Path
    ):
        workspace = tmp_path / "ws"
        workspace.mkdir()
        node = PipelineNode(
            id="analyze",
            type=NodeType.AGENT,
            prompt_file=pack_address("ghost", "prompts", "analyze.md"),
        )

        with pytest.raises(NodeExecutionError) as exc_info:
            execute_agent_node(node, _make_config(), workspace, {}, "pipe-1")

        message = str(exc_info.value)
        assert "analyze" in message
        assert pack_address("ghost", "prompts", "analyze.md") in message


# ---------------------------------------------------------------------------
# REQ-PIPELINE-073: node subprocess pid recording
# ---------------------------------------------------------------------------


class TestNodeRunPidRecording:
    def _make_store(self, tmp_path) -> tuple[IdentityStore, str, str]:
        store = IdentityStore(tmp_path / "state.db")
        branch = store.create_branch("pipe-A", "main")
        run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
        node_run = store.create_node_run(run["id"], "build")
        return store, run["id"], node_run["id"]

    def test_execute_script_node_records_subprocess_pid(self, tmp_path):
        store, run_id, node_run_id = self._make_store(tmp_path)
        node = PipelineNode(id="build", type=NodeType.SCRIPT, script="echo hi")

        execute_script_node(
            node,
            tmp_path,
            run_id=run_id,
            node_run_id=node_run_id,
            db_path=tmp_path / "state.db",
        )

        recorded = store.get_node_run(node_run_id)["pid"]
        assert isinstance(recorded, int)
        assert recorded > 0

    def test_execute_script_node_without_db_path_records_no_pid(self, tmp_path):
        # No `db_path` -- an ephemeral, non-persisted execution -- must not
        # raise and must leave no row to check (nothing was ever created).
        node = PipelineNode(id="build", type=NodeType.SCRIPT, script="echo hi")

        result = execute_script_node(node, tmp_path)

        assert "hi" in result

    def test_pid_recording_swallows_a_missing_pid_column(self, tmp_path):
        """A node_runs table built outside IdentityStore (no `pid` column,
        e.g. a narrow test fixture or a pre-migration DB some other code path
        touched first) must not raise — recording the pid is best-effort
        telemetry, never a precondition for the node's own execution.

        Exercises `_record_node_run_pid` directly (unit-level) rather than
        through `execute_script_node`: routing this scenario through the
        full node executor would also invoke `_headline_capture`, which
        constructs its own `IdentityStore` and so depends on the DB already
        matching the full production schema — a separate, pre-existing
        concern unrelated to pid recording specifically.
        """
        db = tmp_path / "state.db"
        conn = sqlite3.connect(str(db))
        conn.execute("CREATE TABLE node_runs (id TEXT PRIMARY KEY, status TEXT)")
        conn.execute("INSERT INTO node_runs (id, status) VALUES ('nr-bare', 'running')")
        conn.commit()
        conn.close()

        _record_node_run_pid(db, "nr-bare", 4242)  # must not raise

        conn = sqlite3.connect(str(db))
        try:
            row = conn.execute("SELECT status FROM node_runs WHERE id = 'nr-bare'").fetchone()
        finally:
            conn.close()
        assert row[0] == "running"  # row untouched, no partial write


def test_build_mcp_config_exports_external_config_root(tmp_path):
    from artalized_pipeline.config_root import (
        CONFIG_ROOT_ENV_VAR,
        bind_config_root,
        unbind_config_root,
    )

    workspace = tmp_path / "ws"
    workspace.mkdir()
    root = tmp_path / "cfg"
    bind_config_root(workspace, root)
    try:
        external = build_mcp_config("r", "n", workspace_root=workspace)
    finally:
        unbind_config_root(workspace)
    default = build_mcp_config("r", "n", workspace_root=workspace)

    assert external["mcpServers"]["artalized"]["env"][CONFIG_ROOT_ENV_VAR] == str(root.resolve())
    assert CONFIG_ROOT_ENV_VAR not in default["mcpServers"]["artalized"]["env"]
