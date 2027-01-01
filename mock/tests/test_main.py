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

"""Tests for the mock agent main module (CLI, template substitution, stdout streaming)."""

import subprocess
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from artalized_mock.main import (
    _execute_steps,
    _stream_stdout,
    _substitute_template_vars,
    run_inline_prompt,
)
from artalized_mock.scenario import Step


class TestTemplateSubstitution:
    def test_input_variable(self) -> None:
        result = _substitute_template_vars("Content: ${input}", "hello world")
        assert result == "Content: hello world"

    def test_input_preview_variable(self) -> None:
        long_input = "x" * 200
        result = _substitute_template_vars("Preview: ${input_preview}", long_input)
        assert result == f"Preview: {'x' * 100}"

    def test_nested_dict(self) -> None:
        args = {"outer": {"inner": "val=${input}"}}
        result = _substitute_template_vars(args, "test")
        assert result == {"outer": {"inner": "val=test"}}

    def test_list_values(self) -> None:
        args = ["${input}", "static"]
        result = _substitute_template_vars(args, "data")
        assert result == ["data", "static"]

    def test_non_string_passthrough(self) -> None:
        assert _substitute_template_vars(42, "input") == 42
        assert _substitute_template_vars(True, "input") is True
        assert _substitute_template_vars(None, "input") is None

    def test_human_response_variable(self) -> None:
        # REQ-PIPELINE-048: ${human_response} substitution.
        result = _substitute_template_vars(
            "Reply: ${human_response}", "ignored", human_response="hello"
        )
        assert result == "Reply: hello"

    def test_human_response_defaults_to_empty(self) -> None:
        result = _substitute_template_vars("[${human_response}]", "ignored")
        assert result == "[]"


def _mcp_text_result(text: str) -> dict:
    """Build an MCP tool result dict carrying a single text content block."""
    return {"content": [{"type": "text", "text": text}]}


class TestHumanInputSteps:
    """REQ-PIPELINE-048: human_input capture and ${human_response} substitution."""

    def test_human_input_result_feeds_later_step(self) -> None:
        client = MagicMock()
        client.call_tool.side_effect = [
            _mcp_text_result("Tokyo"),  # human_input reply
            _mcp_text_result(""),  # write_output ack
        ]
        steps = [
            Step(tool="human_input", args={"prompt": "Where to?"}),
            Step(tool="write_output", args={"content": "Trip to ${human_response}."}),
        ]

        _execute_steps(steps, client, input_content="seed")

        # The human_input call was issued with its prompt.
        first_call = client.call_tool.call_args_list[0]
        assert first_call.args[0] == "human_input"
        assert first_call.args[1]["prompt"] == "Where to?"
        # The later write_output substituted the captured reply.
        second_call = client.call_tool.call_args_list[1]
        assert second_call.args[1]["content"] == "Trip to Tokyo."

    def test_human_response_empty_before_first_call(self) -> None:
        client = MagicMock()
        client.call_tool.return_value = _mcp_text_result("")
        steps = [
            Step(tool="write_output", args={"content": "[${human_response}]"}),
        ]

        _execute_steps(steps, client, input_content="seed")

        call = client.call_tool.call_args_list[0]
        assert call.args[1]["content"] == "[]"

    def test_latest_human_response_wins(self) -> None:
        client = MagicMock()
        client.call_tool.side_effect = [
            _mcp_text_result("Ada"),
            _mcp_text_result("London"),
            _mcp_text_result(""),
        ]
        steps = [
            Step(tool="human_input", args={"prompt": "Name?"}),
            Step(tool="human_input", args={"prompt": "City?"}),
            Step(tool="write_output", args={"content": "${human_response}"}),
        ]

        _execute_steps(steps, client, input_content="seed")

        assert client.call_tool.call_args_list[2].args[1]["content"] == "London"


class TestStepStdoutInterleaving:
    """REQ-PIPELINE-059: step-level stdout streams immediately before that step's own
    tool call, so scripted reasoning can interleave with human_input turns instead of
    all being emitted up front."""

    def test_stdout_lines_precede_their_steps_tool_call(self) -> None:
        call_order: list[str] = []

        def _tracking_print(*args: object, **kwargs: object) -> None:
            call_order.append(f"print:{args[0] if args else ''}")

        def _call_tool(tool: str, args: dict) -> dict:
            call_order.append(f"call:{tool}")
            return _mcp_text_result("reply" if tool == "human_input" else "")

        client = MagicMock()
        client.call_tool.side_effect = _call_tool

        steps = [
            Step(tool="human_input", args={"prompt": "Q1?"}, stdout=["reasoning-1"]),
            Step(tool="human_input", args={"prompt": "Q2?"}, stdout=["reasoning-2"]),
            Step(tool="write_output", args={"content": "done"}),
        ]

        with (
            patch("builtins.print", side_effect=_tracking_print),
            patch("artalized_mock.main.time.sleep"),
        ):
            _execute_steps(steps, client, input_content="seed", stdout_delay_ms=10)

        assert call_order == [
            "print:reasoning-1",
            "call:human_input",
            "print:reasoning-2",
            "call:human_input",
            "call:write_output",
        ]

    def test_step_without_stdout_emits_nothing(self, capsys: pytest.CaptureFixture) -> None:
        client = MagicMock()
        client.call_tool.return_value = _mcp_text_result("")
        steps = [Step(tool="write_output", args={"content": "x"})]

        _execute_steps(steps, client, input_content="seed")

        captured = capsys.readouterr()
        assert captured.out == ""

    def test_multiple_stdout_lines_per_step_all_emitted(self) -> None:
        call_order: list[str] = []

        def _tracking_print(*args: object, **kwargs: object) -> None:
            call_order.append(f"print:{args[0] if args else ''}")

        def _call_tool(tool: str, args: dict) -> dict:
            call_order.append(f"call:{tool}")
            return _mcp_text_result("")

        client = MagicMock()
        client.call_tool.side_effect = _call_tool

        steps = [
            Step(
                tool="write_output",
                args={"content": "x"},
                stdout=["thinking...", "[tool] lookup(x)"],
            ),
        ]

        with (
            patch("builtins.print", side_effect=_tracking_print),
            patch("artalized_mock.main.time.sleep"),
        ):
            _execute_steps(steps, client, input_content="seed", stdout_delay_ms=10)

        assert call_order == [
            "print:thinking...",
            "print:[tool] lookup(x)",
            "call:write_output",
        ]


class TestCLIMutualExclusivity:
    """CLI argument mutual-exclusivity and dispatch correctness."""

    def _run_cli(self, tmp_path: Path, extra_args: list[str]) -> subprocess.CompletedProcess:
        input_file = tmp_path / "input.txt"
        input_file.write_text("test input")
        worktree_mock_root = str(Path(__file__).parent.parent)
        env = {**__import__("os").environ, "PYTHONPATH": worktree_mock_root}
        # Explicitly call main() so subprocess picks up the worktree source via PYTHONPATH
        # (running -m artalized_mock.main silently does nothing because main.py has no __main__ guard)
        invoke_script = (
            "import sys; sys.argv = ['artalized-mock-agent'] + sys.argv[1:];"
            " from artalized_mock.main import main; main()"
        )
        return subprocess.run(
            [sys.executable, "-c", invoke_script, "--input", str(input_file)] + extra_args,
            capture_output=True,
            text=True,
            cwd=worktree_mock_root,
            env=env,
        )

    def test_skill_accepted(self, tmp_path: Path) -> None:
        # --skill alone is accepted (resolution may fail, but argparse must not reject it)
        result = self._run_cli(tmp_path, ["--skill", "mock:nonexistent"])
        # argparse error exits with code 2; any other code means argparse accepted it
        assert result.returncode != 2, result.stderr

    def test_prompt_accepted(self, tmp_path: Path, capsys: pytest.CaptureFixture) -> None:
        result = self._run_cli(tmp_path, ["--prompt", "summarise this"])
        assert result.returncode == 0, result.stderr
        assert "[mock-inline-prompt] summarise this" in result.stdout

    def test_neither_rejected(self, tmp_path: Path) -> None:
        result = self._run_cli(tmp_path, [])
        assert result.returncode == 2
        assert "required" in result.stderr.lower() or "one of" in result.stderr.lower()

    def test_both_accepted(self, tmp_path: Path) -> None:
        # Composable form: --skill and --prompt together must be accepted by
        # argparse (it is no longer an error since amended AC-001).  Skill
        # resolution will fail (mock:x does not exist), but argparse must not
        # reject the combination with exit code 2.
        result = self._run_cli(tmp_path, ["--skill", "mock:x", "--prompt", "text"])
        assert result.returncode != 2, result.stderr

    def test_both_logs_prompt_and_runs_skill(self, tmp_path: Path) -> None:
        # When --skill and --prompt are both supplied the mock agent must log
        # the inline prompt (mirroring the live path) AND load the skill
        # scenario.  Use mock:nonexistent so the scenario-load step fails (non
        # zero exit), but the prompt marker must appear in stdout before the
        # error path is reached.
        result = self._run_cli(tmp_path, ["--skill", "mock:nonexistent", "--prompt", "my prompt"])
        # Argparse must not reject the combination (code 2 means argparse error)
        assert result.returncode != 2, result.stderr
        # The inline-prompt marker must have been printed
        assert "[mock-inline-prompt] my prompt" in result.stdout


class TestRunInlinePrompt:
    """run_inline_prompt behaviour."""

    def test_prints_marker_and_prompt(self, tmp_path: Path, capsys: pytest.CaptureFixture) -> None:
        input_file = tmp_path / "in.txt"
        input_file.write_text("seed content")
        run_inline_prompt(prompt="do something", input_path=input_file, output_path=None)
        captured = capsys.readouterr()
        assert captured.out.strip() == "[mock-inline-prompt] do something"

    def test_writes_input_to_output(self, tmp_path: Path, capsys: pytest.CaptureFixture) -> None:
        input_file = tmp_path / "in.txt"
        output_file = tmp_path / "out.txt"
        input_file.write_text("some input content")
        run_inline_prompt(prompt="any prompt", input_path=input_file, output_path=output_file)
        assert output_file.read_text() == "some input content"

    def test_no_output_path_is_safe(self, tmp_path: Path) -> None:
        input_file = tmp_path / "in.txt"
        input_file.write_text("content")
        run_inline_prompt(prompt="p", input_path=input_file, output_path=None)
        # Should not raise


class TestStreamStdout:
    def test_emits_lines(self, capsys: pytest.CaptureFixture) -> None:
        with patch("artalized_mock.main.time.sleep"):
            _stream_stdout(["line 1", "line 2", "line 3"], delay_ms=100)
        captured = capsys.readouterr()
        assert captured.out == "line 1\nline 2\nline 3\n"

    def test_empty_list(self, capsys: pytest.CaptureFixture) -> None:
        _stream_stdout([], delay_ms=100)
        captured = capsys.readouterr()
        assert captured.out == ""
