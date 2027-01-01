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

"""REQ-PLATFORM-060: the environment an exercise run gives the pipeline under test.

Covers what lets a real pack pipeline run hermetically on the mock binding: a
scripted agent that routes on its named inputs, a ``gh`` stub that interactive
shells and ``--jq`` filters still reach, installed framework content kept out of
``git status``, and an engine whose output cannot block the runner.
"""

import json
import subprocess
from pathlib import Path

import yaml

import tests._helpers as h
from artalized_pipeline.exercise_run import (
    _grant_operator_capabilities,
    _run_environment,
    _write_shell_home,
    run_exercise,
)
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.runner import _mock_named_input_lines

_RECIPE = {"commits": [{"message": "init", "files": {"a.txt": "one"}}]}


def _write_exercises(tmp_path: Path, exercises: dict) -> None:
    (tmp_path / "pipeline.exercises.json").write_text(
        json.dumps({"schema_version": 1, "exercises": exercises})
    )


def _exercise(checks: list, trigger_inputs: dict | None = None) -> dict:
    return {
        "trigger_inputs": trigger_inputs or {},
        "workspace_snapshot": {"recipe": _RECIPE},
        "checks": checks,
    }


def _script_pipeline(tmp_path: Path, script: str, executables: list[str] | None = None) -> Path:
    h.write_model_mapping(tmp_path)
    node = {
        "type": "script",
        "script": script,
        "input": {"upstream_output": "${nodes.begin.output}"},
    }
    if executables:
        node["capabilities"] = {"executables": executables}
    return h.write_pipeline(
        tmp_path,
        h.minimal_pipeline({"begin": {"type": "start", "run_lane": "main"}, "probe": node}),
    )


class TestAScriptedAgentFollowsItsNamedInputs:
    """A mock agent sees the inputs its node is wired to, so one scenario serves every trigger input."""

    @staticmethod
    def _pipeline(tmp_path: Path) -> Path:
        h.write_model_mapping(tmp_path)
        (tmp_path / ".artalized" / "contracts").mkdir(parents=True, exist_ok=True)
        (tmp_path / ".artalized" / "contracts" / "triage-agent.json").write_text(
            json.dumps(
                {"name": "triage-agent", "input": "request", "description": "Triage.", "tools": []}
            )
        )
        mock_dir = tmp_path / ".artalized" / "mock-workflows"
        mock_dir.mkdir(parents=True, exist_ok=True)
        (mock_dir / "triage-agent.yaml").write_text(
            yaml.dump(
                {
                    "name": "triage-agent",
                    "description": "Routes on the request input.",
                    "stdout": ["standard"],
                    "branches": [
                        {"contains": "request: urgent", "stdout": ["escalated"]},
                        {"default": True},
                    ],
                }
            )
        )
        h.write_binding(
            tmp_path,
            "test-pipeline",
            "mock",
            {"triage-agent": "mock:triage-agent"},
            ai_tool="artalized-mock-agent",
        )
        return h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "triage": {
                        "type": "agent",
                        "contract": "triage-agent",
                        "model": "sonnet",
                        "context": "fresh",
                        "input": {
                            "upstream_output": "${nodes.begin.output}",
                            "request": "${pipeline.request}",
                        },
                    },
                },
                binding_profile="mock",
                inputs={
                    "request": {
                        "type": "text",
                        "label": "Request",
                        "source": "external",
                        "default": "",
                    }
                },
            ),
        )

    def test_the_trigger_input_alone_selects_the_scripted_branch(self, tmp_path):
        pipeline_path = self._pipeline(tmp_path)
        _write_exercises(
            tmp_path,
            {
                "urgent": _exercise(
                    [{"type": "node_output_contains", "node": "triage", "text": "escalated"}],
                    {"request": "urgent: the service is down"},
                ),
                "routine": _exercise(
                    [{"type": "node_output_contains", "node": "triage", "text": "standard"}],
                    {"request": "routine request"},
                ),
            },
        )

        for name in ("urgent", "routine"):
            report = run_exercise(tmp_path, pipeline_path, name, binding_profile="mock")
            assert report.passed, report.to_dict()

    def test_only_an_agent_nodes_named_inputs_are_surfaced_and_upstream_output_is_skipped(self):
        agent = PipelineNode(id="triage", type=NodeType.AGENT)
        script = PipelineNode(id="probe", type=NodeType.SCRIPT)
        inputs = {"upstream_output": "text already used", "request": "urgent", "tag": ""}

        assert _mock_named_input_lines(agent, inputs) == ["request: urgent\ntag: "]
        assert _mock_named_input_lines(script, inputs) == []
        assert _mock_named_input_lines(agent, None) == []
        assert _mock_named_input_lines(agent, {"upstream_output": "x"}) == []


class TestTheGhStubSurvivesInteractiveShellsAndJqFilters:
    def test_an_interactive_shell_that_reorders_path_still_resolves_the_stub(
        self, tmp_path, monkeypatch
    ):
        real_home = tmp_path / "real-home"
        decoy_bin = real_home / "decoy"
        decoy_bin.mkdir(parents=True)
        decoy = decoy_bin / "gh"
        decoy.write_text("#!/bin/sh\necho decoy\n")
        decoy.chmod(0o755)
        (real_home / ".bashrc").write_text('export PATH="$HOME/decoy:$PATH"\n')
        monkeypatch.setenv("ARTALIZED_EXERCISE_REAL_HOME", str(real_home))
        stub_bin = tmp_path / "scratch" / "bin"
        stub_bin.mkdir(parents=True)
        stub = stub_bin / "gh"
        stub.write_text("#!/bin/sh\necho stub\n")
        stub.chmod(0o755)

        environment = _run_environment(stub_bin, tmp_path / "scratch")
        resolved = subprocess.run(
            ["bash", "-i", "-c", "command -v gh"],
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        ).stdout.strip()

        assert resolved == str(stub)

    def test_an_exported_shell_function_of_the_operator_never_reaches_the_run(
        self, tmp_path, monkeypatch
    ):
        """A `gh` function the operator's shell exports would shadow the stub in every bash child."""
        monkeypatch.setenv("ARTALIZED_EXERCISE_REAL_HOME", str(tmp_path / "real-home"))
        monkeypatch.setenv("BASH_FUNC_gh%%", "() { echo real; }")
        stub_bin = tmp_path / "scratch" / "bin"
        stub_bin.mkdir(parents=True)
        stub = stub_bin / "gh"
        stub.write_text("#!/bin/sh\necho stub\n")
        stub.chmod(0o755)

        environment = _run_environment(stub_bin, tmp_path / "scratch")

        assert not [name for name in environment if name.startswith("BASH_FUNC_")]
        resolved = subprocess.run(
            ["bash", "-c", "gh"], env=environment, capture_output=True, text=True, check=False
        ).stdout.strip()
        assert resolved == "stub"

    def test_the_run_keeps_the_operators_git_and_cache_configuration(self, tmp_path, monkeypatch):
        real_home = tmp_path / "real-home"
        real_home.mkdir()
        (real_home / ".gitconfig").write_text("[user]\n\tname = Exercise Operator\n")
        monkeypatch.setenv("ARTALIZED_EXERCISE_REAL_HOME", str(real_home))
        for variable in ("GIT_CONFIG_GLOBAL", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME"):
            monkeypatch.delenv(variable, raising=False)

        environment = _run_environment(tmp_path / "bin", tmp_path / "scratch")

        assert environment["HOME"] == str(tmp_path / "scratch" / "home")
        assert environment["GIT_CONFIG_GLOBAL"] == str(real_home / ".gitconfig")
        assert environment["XDG_CACHE_HOME"] == str(real_home / ".cache")
        assert environment["XDG_CONFIG_HOME"] == str(real_home / ".config")
        assert environment["XDG_DATA_HOME"] == str(real_home / ".local" / "share")
        assert (Path(environment["HOME"]) / ".bashrc").is_file()

    def test_the_run_finds_the_operators_claude_login_from_the_scratch_home(
        self, tmp_path, monkeypatch
    ):
        real_home = tmp_path / "real-home"
        (real_home / ".claude").mkdir(parents=True)
        monkeypatch.setenv("ARTALIZED_EXERCISE_REAL_HOME", str(real_home))
        monkeypatch.delenv("CLAUDE_CONFIG_DIR", raising=False)

        environment = _run_environment(tmp_path / "bin", tmp_path / "scratch")

        assert environment["CLAUDE_CONFIG_DIR"] == str(real_home / ".claude")

    def test_an_explicit_claude_config_dir_is_kept(self, tmp_path, monkeypatch):
        (tmp_path / "real-home" / ".claude").mkdir(parents=True)
        monkeypatch.setenv("ARTALIZED_EXERCISE_REAL_HOME", str(tmp_path / "real-home"))
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "elsewhere"))

        environment = _run_environment(tmp_path / "bin", tmp_path / "scratch")

        assert environment["CLAUDE_CONFIG_DIR"] == str(tmp_path / "elsewhere")

    def test_an_operator_opt_in_grants_the_oauth_session_to_the_exercise_state(self, tmp_path):
        from artalized_pipeline.pack_capability_grants import pack_holds_capability

        db_path = tmp_path / "exercise-state.db"

        _grant_operator_capabilities(db_path, {"ARTALIZED_SANDBOX_OAUTH_SESSION": "granted"})

        assert pack_holds_capability(db_path, "any/pack", "oauth_session")

    def test_without_the_opt_in_no_capability_is_granted(self, tmp_path):
        db_path = tmp_path / "exercise-state.db"

        _grant_operator_capabilities(db_path, {})
        _grant_operator_capabilities(db_path, {"ARTALIZED_SANDBOX_OAUTH_SESSION": "denied"})

        assert not db_path.exists()

    def test_the_scratch_home_rc_file_puts_the_stub_directory_first(self, tmp_path):
        home = _write_shell_home(tmp_path / "scratch", tmp_path / "scratch" / "bin")
        assert (
            home / ".bashrc"
        ).read_text() == f'export PATH="{tmp_path / "scratch" / "bin"}:$PATH"\n'

    def test_a_jq_filter_is_applied_to_the_canned_output_and_repo_view_yields_a_slug(
        self, tmp_path
    ):
        pipeline_path = _script_pipeline(
            tmp_path,
            "gh pr list --head x --state open --json url --jq '.[0].url // empty'\n"
            "echo slug=$(gh repo view --json nameWithOwner -q .nameWithOwner)",
            ["gh"],
        )
        _write_exercises(
            tmp_path,
            {
                "jq": _exercise(
                    [
                        {
                            "type": "node_output_contains",
                            "node": "probe",
                            "text": "slug=exercise/repo",
                        },
                    ]
                )
            },
        )

        report = run_exercise(tmp_path, pipeline_path, "jq")

        assert report.passed, report.to_dict()


class TestAnEnginesLargeOutputDoesNotBlockTheRunner:
    def test_hundreds_of_kilobytes_on_both_streams_complete_the_run(self, tmp_path):
        pipeline_path = _script_pipeline(
            tmp_path,
            "yes xxxxxxxxxxxxxxxxxxxxxxxxxxxxxx | head -n 20000 >&2; yes yyyyyyyyyyyyyyyyyyyyyyyyyyyyyy | head -n 20000; echo flood-done",
        )
        _write_exercises(
            tmp_path,
            {
                "flood": _exercise(
                    [
                        {"type": "run_status", "equals": "completed"},
                        {"type": "node_output_contains", "node": "probe", "text": "flood-done"},
                    ]
                )
            },
        )

        report = run_exercise(tmp_path, pipeline_path, "flood")

        assert report.passed, report.to_dict()


class TestTheRealHomeIsNotTakenFromTheHomeVariable:
    """$HOME may be the caller workspace (a script node's home); caches must not resolve there."""

    def test_xdg_variables_point_at_the_account_home_not_a_workspace_home(
        self, tmp_path, monkeypatch
    ):
        workspace = tmp_path / "caller-workspace"
        workspace.mkdir()
        monkeypatch.setenv("HOME", str(workspace))
        monkeypatch.delenv("ARTALIZED_EXERCISE_REAL_HOME", raising=False)
        for variable in ("GIT_CONFIG_GLOBAL", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME"):
            monkeypatch.delenv(variable, raising=False)
        account_home = tmp_path / "account-home"
        monkeypatch.setattr(
            "artalized_pipeline.exercise_run.pwd.getpwuid",
            lambda uid: type("Entry", (), {"pw_dir": str(account_home)})(),
        )

        environment = _run_environment(tmp_path / "bin", tmp_path / "scratch")

        assert environment["XDG_CACHE_HOME"] == str(account_home / ".cache")
        assert environment["XDG_CONFIG_HOME"] == str(account_home / ".config")
        assert environment["XDG_DATA_HOME"] == str(account_home / ".local" / "share")
        assert not any(
            str(workspace) in value for key, value in environment.items() if key.startswith("XDG_")
        )
        assert list(workspace.iterdir()) == []

    def test_an_explicit_xdg_value_still_wins(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path / "caller-workspace"))
        monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "explicit-data"))

        environment = _run_environment(tmp_path / "bin", tmp_path / "scratch")

        assert environment["XDG_DATA_HOME"] == str(tmp_path / "explicit-data")

    def test_without_an_account_entry_the_lookup_falls_back_to_home(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HOME", str(tmp_path / "fallback-home"))
        monkeypatch.delenv("ARTALIZED_EXERCISE_REAL_HOME", raising=False)
        monkeypatch.delenv("XDG_CACHE_HOME", raising=False)

        def no_entry(uid):
            raise KeyError(uid)

        monkeypatch.setattr("artalized_pipeline.exercise_run.pwd.getpwuid", no_entry)

        environment = _run_environment(tmp_path / "bin", tmp_path / "scratch")

        assert environment["XDG_CACHE_HOME"] == str(tmp_path / "fallback-home" / ".cache")
