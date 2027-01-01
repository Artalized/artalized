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

"""Unit tests for tools/measure_agent_session_prefix.py: flag composition and table rendering.

Every ``claude`` call goes through a fake runner; the real CLI is never invoked.
"""

import datetime
import json
import subprocess
import sys
from pathlib import Path

import pytest

from artalized_pipeline.assistant_backends.claude_code import CLAUDE_ISOLATION_FLAGS

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import measure_agent_session_prefix as probe  # noqa: E402

_MODES = {mode.name: mode for mode in probe.MODES}


class _FakeClaude:
    """Records every call and answers like ``claude --output-format json``."""

    def __init__(
        self, prefixes: dict[str, int] | None = None, describe_answer: str = "1) none\n2) none"
    ) -> None:
        self.calls: list[dict] = []
        self._prefixes = prefixes or {}
        self._describe_answer = describe_answer

    def __call__(self, command: list[str], **kwargs: object) -> subprocess.CompletedProcess:
        self.calls.append({"command": command, **kwargs})
        if command == ["claude", "--version"]:
            return subprocess.CompletedProcess(
                command, 0, stdout="2.1.311 (Claude Code)\n", stderr=""
            )
        mode = self._mode_of(command, kwargs.get("env") or {})
        if "--resume" in command:
            result = {"result": self._describe_answer, "usage": {}, "session_id": "s"}
        else:
            tokens = self._prefixes.get(mode, 1000)
            result = {
                "result": "ok",
                "session_id": f"session-{mode}",
                "usage": {
                    "input_tokens": 2,
                    "cache_creation_input_tokens": tokens - 2,
                    "cache_read_input_tokens": 0,
                },
            }
        return subprocess.CompletedProcess(command, 0, stdout=json.dumps(result), stderr="")

    @staticmethod
    def _mode_of(command: list[str], environment: dict) -> str:
        if "--setting-sources" not in command:
            return "ambient"
        if "--tools" not in command:
            return "isolated"
        if environment.get(probe.AUTO_MEMORY_VARIABLE) == "1":
            return "isolated-tools-no-memory"
        return "isolated-tools"

    def probe_calls(self) -> list[dict]:
        return [call for call in self.calls if call["command"][:2] == ["claude", "-p"]]


class TestFlagComposition:
    def test_ambient_adds_no_session_flags(self):
        assert probe.session_flags(_MODES["ambient"], ["Read", "Bash"]) == []

    def test_isolated_uses_the_engines_isolation_flags(self):
        assert probe.session_flags(_MODES["isolated"], ["Read", "Bash"]) == list(
            CLAUDE_ISOLATION_FLAGS
        )

    def test_the_tool_modes_add_the_declared_tool_set(self):
        for name in ("isolated-tools", "isolated-tools-no-memory"):
            assert probe.session_flags(_MODES[name], ["Read", "Bash"]) == [
                *CLAUDE_ISOLATION_FLAGS,
                "--tools",
                "Read,Bash",
            ]

    def test_only_the_minimal_prompt_mode_replaces_the_system_prompt(self):
        for name, mode in _MODES.items():
            flags = probe.session_flags(mode, ["Read", "Bash"])
            assert ("--system-prompt" in flags) == (name == "isolated-minimal-prompt")

        flags = probe.session_flags(_MODES["isolated-minimal-prompt"], ["Read", "Bash"])
        assert flags == [
            *CLAUDE_ISOLATION_FLAGS,
            "--tools",
            "Read,Bash",
            "--system-prompt",
            probe.MINIMAL_SYSTEM_PROMPT,
        ]

    def test_the_minimal_prompt_mode_also_disables_auto_memory(self):
        environment = probe.mode_environment(_MODES["isolated-minimal-prompt"], {"PATH": "/bin"})

        assert environment[probe.AUTO_MEMORY_VARIABLE] == "1"

    def test_the_auto_memory_variable_is_the_engines_own(self):
        from artalized_pipeline.assistant_backends.claude_code import (
            CLAUDE_AUTO_MEMORY_DISABLE_VARIABLE,
        )

        assert probe.AUTO_MEMORY_VARIABLE == CLAUDE_AUTO_MEMORY_DISABLE_VARIABLE

    def test_the_command_carries_prompt_format_and_model(self):
        command = probe.build_command(_MODES["ambient"], prompt="hi", model="haiku", tools=["Read"])

        assert command == ["claude", "-p", "hi", "--output-format", "json", "--model", "haiku"]

    def test_a_describe_turn_resumes_the_session_with_the_same_flags(self):
        command = probe.build_command(
            _MODES["isolated-tools"], prompt="hi", model="haiku", tools=["Read"], resume="abc"
        )

        assert command[command.index("--resume") + 1] == "abc"
        assert command[-2:] == ["--tools", "Read"]

    def test_only_the_no_memory_mode_disables_auto_memory(self):
        base = {"PATH": "/bin", probe.AUTO_MEMORY_VARIABLE: "1"}

        assert probe.AUTO_MEMORY_VARIABLE not in probe.mode_environment(
            _MODES["isolated-tools"], base
        )
        assert (
            probe.mode_environment(_MODES["isolated-tools-no-memory"], base)[
                probe.AUTO_MEMORY_VARIABLE
            ]
            == "1"
        )
        assert probe.mode_environment(_MODES["ambient"], base)["PATH"] == "/bin"

    def test_prefix_tokens_sum_input_cache_creation_and_cache_read(self):
        usage = {
            "input_tokens": 2,
            "cache_creation_input_tokens": 9803,
            "cache_read_input_tokens": 5213,
            "output_tokens": 243,
        }

        assert probe.prefix_tokens({"usage": usage}) == 15018


class TestTableRendering:
    def test_the_table_has_one_row_per_mode_in_kilotokens(self):
        results = [
            probe.ModeResult(mode=_MODES["ambient"], prefix_tokens=66166, still_loads="everything"),
            probe.ModeResult(mode=_MODES["isolated"], prefix_tokens=40497, still_loads="skills"),
        ]

        assert probe.render_table(results).splitlines() == [
            "| Mode | Prefix | What still loads |",
            "| --- | --- | --- |",
            "| Ambient (no flags) | 66.2k | everything |",
            "| Isolated: the engine's isolation flags | 40.5k | skills |",
        ]

    def test_the_header_names_version_date_model_and_cwd(self):
        header = probe.render_header(
            version="2.1.311 (Claude Code)",
            model="haiku",
            cwd=Path("/repo"),
            tools=["Read", "Bash"],
            today=datetime.date(2026, 10, 27),
        )

        assert "2026-10-27" in header
        assert "Claude Code 2.1.311 (Claude Code)" in header
        assert "--model haiku" in header
        assert "`/repo`" in header
        assert "one sample per mode" in header


class TestMain:
    def test_main_measures_every_mode_and_prints_the_table(self, capsys, tmp_path):
        fake = _FakeClaude(
            prefixes={
                "ambient": 66166,
                "isolated": 40497,
                "isolated-tools": 14898,
                "isolated-tools-no-memory": 6029,
            }
        )

        status = probe.main(["--cwd", str(tmp_path)], runner=fake)

        output = capsys.readouterr().out
        assert status == 0
        assert "Claude Code 2.1.311" in output
        for figure in ("66.2k", "40.5k", "14.9k", "6.0k"):
            assert figure in output
        assert output.count(probe.NOT_DESCRIBED) == len(probe.MODES)
        assert len(fake.probe_calls()) == len(probe.MODES)
        assert all(call["cwd"] == tmp_path for call in fake.probe_calls())

    def test_describe_adds_one_resumed_turn_per_mode(self, capsys, tmp_path):
        fake = _FakeClaude(describe_answer="1) none\n2) none\n3) MEMORY.md\n4) Bash, Read")

        probe.main(["--cwd", str(tmp_path), "--describe"], runner=fake)

        resumed = [call for call in fake.probe_calls() if "--resume" in call["command"]]
        assert len(resumed) == len(probe.MODES)
        assert "1) none; 2) none; 3) MEMORY.md; 4) Bash, Read" in capsys.readouterr().out

    def test_a_failing_claude_call_exits_non_zero_without_a_table(self, capsys, tmp_path):
        def failing(command: list[str], **kwargs: object) -> subprocess.CompletedProcess:
            if command == ["claude", "--version"]:
                return subprocess.CompletedProcess(command, 0, stdout="2.1.311\n", stderr="")
            return subprocess.CompletedProcess(command, 1, stdout="", stderr="Not logged in")

        status = probe.main(["--cwd", str(tmp_path)], runner=failing)

        captured = capsys.readouterr()
        assert status == 1
        assert "Not logged in" in captured.err
        assert "| Mode |" not in captured.out

    def test_a_timeout_is_reported(self, capsys, tmp_path):
        def hanging(command: list[str], **kwargs: object) -> subprocess.CompletedProcess:
            if command == ["claude", "--version"]:
                return subprocess.CompletedProcess(command, 0, stdout="2.1.311\n", stderr="")
            raise subprocess.TimeoutExpired(command, kwargs["timeout"])

        assert probe.main(["--cwd", str(tmp_path), "--timeout", "5"], runner=hanging) == 1
        assert "timed out after 5.0s" in capsys.readouterr().err

    def test_an_empty_tool_list_is_a_usage_error(self):
        with pytest.raises(SystemExit):
            probe.parse_arguments(["--tools", " , "])


def _stream(first_turn_tokens: int) -> str:
    """A ``stream-json`` transcript whose first assistant turn has ``first_turn_tokens`` of prefix."""
    events = [
        {"type": "system", "subtype": "init"},
        {
            "type": "assistant",
            "message": {
                "usage": {
                    "input_tokens": 3,
                    "cache_creation_input_tokens": first_turn_tokens - 3,
                    "cache_read_input_tokens": 0,
                }
            },
        },
        {"type": "assistant", "message": {"usage": {"cache_read_input_tokens": 999_999}}},
    ]
    return "\n".join(json.dumps(event) for event in events)


class TestEngineBlocksMeasurement:
    """REQ-PIPELINE-118: what the engine adds around the reference node's brief, measured live."""

    _PREFIX_BY_VARIANT = {"brief": 1000, "manifest": 1090, "engine-mcp-deferred": 1200}

    def _runner(self, calls: list[list[str]]):
        def run(command: list[str], **kwargs: object) -> subprocess.CompletedProcess:
            calls.append(command)
            if command == ["claude", "--version"]:
                return subprocess.CompletedProcess(command, 0, stdout="2.1.316\n", stderr="")
            tokens = 1700
            if "--mcp-config" not in command:
                tokens = 1000 if command[command.index("-p") + 1].startswith("Review") else 1090
            elif "alwaysLoad" not in Path(command[command.index("--mcp-config") + 1]).read_text():
                tokens = 1200
            return subprocess.CompletedProcess(command, 0, stdout=_stream(tokens), stderr="")

        return run

    def test_the_first_turn_alone_is_the_prefix(self):
        assert probe.first_turn_prefix(_stream(32000)) == 32000

    def test_a_transcript_without_an_assistant_turn_is_an_error(self):
        with pytest.raises(probe.ProbeError):
            probe.first_turn_prefix('{"type": "system"}')

    def test_four_variants_each_add_one_block_of_the_engines_own_command(self, tmp_path):
        variants = probe.build_engine_variants(model="haiku", work_dir=tmp_path)

        assert [variant.name for variant in variants] == [
            "brief",
            "manifest",
            "engine-mcp-deferred",
            "reference",
        ]
        for variant in variants:
            for flag in CLAUDE_ISOLATION_FLAGS:
                assert flag in variant.command
        prompts = [variant.command[variant.command.index("-p") + 1] for variant in variants]
        assert prompts[0] == probe.load_reference_module().REFERENCE_BRIEF
        assert prompts[1].endswith(probe.load_reference_module().REFERENCE_BRIEF)
        assert "## I/O Manifest" in prompts[1]
        assert prompts[1] == prompts[2] == prompts[3]
        assert "--mcp-config" not in variants[1].command
        deferred_config = json.loads((tmp_path / "mcp-deferred.json").read_text())
        reference_config = json.loads((tmp_path / "mcp-reference.json").read_text())
        deferred_server = deferred_config["mcpServers"]["artalized"]
        reference_server = reference_config["mcpServers"]["artalized"]
        assert "alwaysLoad" not in deferred_server
        assert probe.ALWAYS_LOAD_TOOLS_ENV_VAR not in deferred_server["env"]
        assert reference_server["alwaysLoad"] is True
        assert reference_server["env"][probe.ALWAYS_LOAD_TOOLS_ENV_VAR] == "write_output"

    def test_each_block_is_the_difference_to_the_session_before_it(self, capsys, tmp_path):
        calls: list[list[str]] = []

        status = probe.main(
            ["--engine-blocks", "--cwd", str(tmp_path), "--work-dir", str(tmp_path / "w")],
            runner=self._runner(calls),
        )

        output = capsys.readouterr().out
        assert status == 0
        assert "| brief: the node's own brief alone | 1000 | - |" in output
        assert "| manifest: plus the I/O manifest | 1090 | 90 |" in output
        assert "| 1200 | 110 |" in output
        assert "| 1700 | 500 |" in output
        assert all("--output-format" in call for call in calls[1:])
