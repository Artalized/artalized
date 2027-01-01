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

"""Tests for scenario YAML parsing and branch evaluation."""

from pathlib import Path
from textwrap import dedent

import pytest

from artalized_mock.scenario import Branch, Scenario, Step, evaluate_branches, load_scenario


@pytest.fixture
def scenario_dir(tmp_path: Path) -> Path:
    return tmp_path / "scenarios"


def _write_scenario(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(dedent(content), encoding="utf-8")
    return path


class TestLoadScenario:
    def test_minimal(self, tmp_path: Path) -> None:
        path = _write_scenario(
            tmp_path / "test.yaml",
            """\
            name: test-scenario
            description: A test scenario
        """,
        )
        scenario = load_scenario(path)
        assert scenario.name == "test-scenario"
        assert scenario.description == "A test scenario"
        assert scenario.stdout == []
        assert scenario.branches == []
        assert scenario.stdout_delay_ms == 100

    def test_full_scenario(self, tmp_path: Path) -> None:
        path = _write_scenario(
            tmp_path / "full.yaml",
            """\
            name: full-test
            description: Full scenario
            stdout_delay_ms: 50
            stdout:
              - "Thinking about the problem..."
              - "Analysing input..."
            branches:
              - contains: "approve"
                steps:
                  - tool: write_draft
                    args:
                      type: variables
                      variables:
                        status: approved
              - regex: "urgent|priority"
                steps:
                  - tool: signal_confidence
                    args:
                      score: 0.9
              - default: true
                steps:
                  - tool: write_output
                    args:
                      content: "Default output"
        """,
        )
        scenario = load_scenario(path)
        assert scenario.name == "full-test"
        assert scenario.stdout_delay_ms == 50
        assert len(scenario.stdout) == 2
        assert len(scenario.branches) == 3
        assert scenario.branches[0].condition_type == "contains"
        assert scenario.branches[0].condition_value == "approve"
        assert scenario.branches[1].condition_type == "regex"
        assert scenario.branches[1].condition_value == "urgent|priority"
        assert scenario.branches[2].condition_type == "default"
        assert scenario.branches[2].condition_value is None

    def test_missing_name_raises(self, tmp_path: Path) -> None:
        path = _write_scenario(
            tmp_path / "bad.yaml",
            """\
            description: No name field
        """,
        )
        with pytest.raises(ValueError, match="must have a 'name' field"):
            load_scenario(path)

    def test_invalid_yaml_type_raises(self, tmp_path: Path) -> None:
        path = _write_scenario(
            tmp_path / "list.yaml",
            """\
            - item1
            - item2
        """,
        )
        with pytest.raises(ValueError, match="must be a YAML mapping"):
            load_scenario(path)

    def test_branch_without_condition_raises(self, tmp_path: Path) -> None:
        path = _write_scenario(
            tmp_path / "bad_branch.yaml",
            """\
            name: bad
            branches:
              - steps:
                  - tool: write_output
                    args:
                      content: hello
        """,
        )
        with pytest.raises(ValueError, match="must specify one of"):
            load_scenario(path)

    def test_step_without_tool_raises(self, tmp_path: Path) -> None:
        path = _write_scenario(
            tmp_path / "bad_step.yaml",
            """\
            name: bad
            branches:
              - default: true
                steps:
                  - args:
                      content: hello
        """,
        )
        with pytest.raises(ValueError, match="must have a 'tool' field"):
            load_scenario(path)


class TestEvaluateBranches:
    def test_contains_case_insensitive(self) -> None:
        branches = [
            Branch(condition_type="contains", condition_value="APPROVE", steps=[]),
        ]
        result = evaluate_branches(branches, "I approve this change")
        assert result is not None
        assert result.condition_type == "contains"

    def test_contains_no_match(self) -> None:
        branches = [
            Branch(condition_type="contains", condition_value="reject", steps=[]),
        ]
        result = evaluate_branches(branches, "I approve this change")
        assert result is None

    def test_regex_match(self) -> None:
        branches = [
            Branch(condition_type="regex", condition_value=r"\d{3}-\d{4}", steps=[]),
        ]
        result = evaluate_branches(branches, "Call 555-1234 please")
        assert result is not None

    def test_regex_no_match(self) -> None:
        branches = [
            Branch(condition_type="regex", condition_value=r"^EXACT$", steps=[]),
        ]
        result = evaluate_branches(branches, "not exact")
        assert result is None

    def test_default_always_matches(self) -> None:
        branches = [
            Branch(condition_type="default", condition_value=None, steps=[]),
        ]
        result = evaluate_branches(branches, "anything at all")
        assert result is not None

    def test_first_match_wins(self) -> None:
        step_a = Step(tool="write_output", args={"content": "a"})
        step_b = Step(tool="write_output", args={"content": "b"})
        branches = [
            Branch(condition_type="contains", condition_value="hello", steps=[step_a]),
            Branch(condition_type="default", condition_value=None, steps=[step_b]),
        ]
        result = evaluate_branches(branches, "hello world")
        assert result is not None
        assert result.steps[0].args["content"] == "a"

    def test_no_branches_returns_none(self) -> None:
        result = evaluate_branches([], "input")
        assert result is None


class TestBranchLevelStdout:
    """REQ-PLATFORM-018: branch-level stdout overrides scenario-level stdout."""

    def test_branch_stdout_parsed(self, tmp_path: Path) -> None:
        path = _write_scenario(
            tmp_path / "conditional.yaml",
            """\
            name: conditional-decide
            description: Conditional branch key
            branches:
              - contains: "Approved"
                stdout:
                  - "approved"
                steps: []
              - default: true
                stdout:
                  - "rejected"
                steps: []
        """,
        )
        scenario = load_scenario(path)
        assert scenario.branches[0].stdout == ["approved"]
        assert scenario.branches[1].stdout == ["rejected"]

    def test_branch_without_stdout_is_none(self, tmp_path: Path) -> None:
        path = _write_scenario(
            tmp_path / "no_branch_stdout.yaml",
            """\
            name: no-branch-stdout
            description: No branch-level stdout
            stdout:
              - "global"
            branches:
              - default: true
                steps: []
        """,
        )
        scenario = load_scenario(path)
        assert scenario.branches[0].stdout is None

    def test_branch_stdout_invalid_type_raises(self, tmp_path: Path) -> None:
        path = _write_scenario(
            tmp_path / "bad_stdout.yaml",
            """\
            name: bad-stdout
            description: Bad branch stdout
            branches:
              - default: true
                stdout: "not a list"
                steps: []
        """,
        )
        with pytest.raises(ValueError, match="must be a list"):
            load_scenario(path)


class TestStepLevelStdout:
    """REQ-PIPELINE-059: per-step stdout interleaves reasoning with tool calls."""

    def test_step_stdout_parsed(self, tmp_path: Path) -> None:
        path = _write_scenario(
            tmp_path / "interleaved.yaml",
            """\
            name: interleaved-dialogue
            description: Reasoning interleaved with human_input turns
            branches:
              - default: true
                steps:
                  - tool: human_input
                    args:
                      prompt: "First question?"
                    stdout:
                      - "Thinking before turn 1..."
                  - tool: human_input
                    args:
                      prompt: "Second question?"
                    stdout:
                      - "Thinking before turn 2..."
                      - "[tool] lookup(x)"
                  - tool: write_output
                    args: {}
        """,
        )
        scenario = load_scenario(path)
        steps = scenario.branches[0].steps
        assert steps[0].stdout == ["Thinking before turn 1..."]
        assert steps[1].stdout == ["Thinking before turn 2...", "[tool] lookup(x)"]
        assert steps[2].stdout is None

    def test_step_without_stdout_is_none(self, tmp_path: Path) -> None:
        path = _write_scenario(
            tmp_path / "no_step_stdout.yaml",
            """\
            name: no-step-stdout
            description: No step-level stdout
            branches:
              - default: true
                steps:
                  - tool: write_output
                    args: {}
        """,
        )
        scenario = load_scenario(path)
        assert scenario.branches[0].steps[0].stdout is None

    def test_step_stdout_invalid_type_raises(self, tmp_path: Path) -> None:
        path = _write_scenario(
            tmp_path / "bad_step_stdout.yaml",
            """\
            name: bad-step-stdout
            description: Bad step stdout
            branches:
              - default: true
                steps:
                  - tool: write_output
                    args: {}
                    stdout: "not a list"
        """,
        )
        with pytest.raises(ValueError, match="must be a list"):
            load_scenario(path)


_REPO_ROOT = Path(__file__).resolve().parents[2]


class TestDemoAnalyseWorkflow:
    """The demo's `analyse` mock must let the FAIL_VALIDATE sentinel through.

    `demo/pipelines/development.yaml` pipes the `analyse` node's captured stdout
    straight into the `validate` script, and the demo scenario
    `development/tests/validation_fail.yaml` drives the failure branch by sending
    the sentinel as the human description. That only works if the mock's stdout
    carries the sentinel forward instead of emitting a fixed clean report, so the
    branch is pinned here against the real demo asset.
    """

    def _scenario(self) -> Scenario:
        return load_scenario(_REPO_ROOT / "demo" / "mock-workflows" / "analyse.yaml")

    def test_sentinel_input_selects_a_branch_whose_stdout_carries_it(self) -> None:
        scenario = self._scenario()

        branch = evaluate_branches(scenario.branches, "FAIL_VALIDATE please")

        assert branch is not None
        assert branch.stdout is not None
        emitted = "\n".join(branch.stdout)
        assert "FAIL_VALIDATE" in emitted
        # Still a typed-output payload: the node's contract declares
        # `analysis_report`, so the blob must remain a JSON object with that key.
        assert "analysis_report" in emitted

    def test_ordinary_input_selects_the_default_clean_branch(self) -> None:
        scenario = self._scenario()

        branch = evaluate_branches(scenario.branches, "add a login screen")

        assert branch is not None
        assert branch.condition_type == "default"
        emitted = "\n".join(branch.stdout or scenario.stdout)
        assert "FAIL_VALIDATE" not in emitted
        assert "analysis_report" in emitted
