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

"""The deterministic pipeline efficiency check (REQ-PIPELINE-114 AC-001, AC-004)."""

import argparse
import json
import subprocess
from pathlib import Path

import pytest
import yaml

from artalized_pipeline import cli
from artalized_pipeline.efficiency_check import (
    RULE_AMBIENT_WITHOUT_REASON,
    RULE_BUILT_IN_TOOL_SET,
    RULE_CONTRACT_UNRESOLVED,
    RULE_GATE_ONLY_SHARED,
    RULE_NOTHING_TO_DO,
    RULE_SKILL_AND_AGENT_LISTINGS,
    SEVERITY_ERROR,
    SEVERITY_WARNING,
    EfficiencyCheckError,
    check_pipeline_file,
    has_error,
)

_REPOSITORY_ROOT = Path(__file__).resolve().parents[2]

_WITH_OUTPUT = {"RESULT": {"type": "string", "description": "d"}}


def _write_pack(
    tmp_path: Path,
    nodes: dict,
    contracts: dict[str, dict] | None = None,
    **pipeline_fields: object,
) -> Path:
    """Write a one-pipeline pack: pipelines/p.yaml plus a contract file per entry."""
    (tmp_path / "pipelines").mkdir()
    (tmp_path / "contracts").mkdir()
    pipeline = {"id": "p", "nodes": nodes, **pipeline_fields}
    pipeline_path = tmp_path / "pipelines" / "p.yaml"
    pipeline_path.write_text(yaml.safe_dump({"pipeline": pipeline}, sort_keys=False))
    for name, output in (contracts or {}).items():
        (tmp_path / "contracts" / f"{name}.json").write_text(
            json.dumps({"name": name, "output": output})
        )
    return pipeline_path


def _agent(contract: str = "c", **fields: object) -> dict:
    return {"type": "agent", "contract": contract, "tools": ["Bash", "Read"], **fields}


def _rules(findings) -> set[tuple[str, str]]:
    return {(finding.node, finding.rule) for finding in findings}


class TestAgentNodeWithNothingToDo:
    def test_a_node_whose_contract_declares_no_outputs_is_an_error_naming_its_anchor(
        self, tmp_path
    ):
        path = _write_pack(tmp_path, {"a": _agent("empty")}, {"empty": {}})

        findings = check_pipeline_file(path)

        assert _rules(findings) == {("a", RULE_NOTHING_TO_DO)}
        assert findings[0].severity == SEVERITY_ERROR
        assert findings[0].anchor == "#agent-node-with-nothing-to-do"
        assert has_error(findings)

    def test_a_node_declaring_an_output_is_clean(self, tmp_path):
        path = _write_pack(tmp_path, {"a": _agent("full")}, {"full": _WITH_OUTPUT})

        assert check_pipeline_file(path) == []

    def test_an_inline_prompt_node_is_judged_by_its_inline_outputs(self, tmp_path):
        nodes = {
            "bare": {"type": "agent", "prompt": "p", "tools": ["Read"]},
            "typed": {"type": "agent", "prompt": "p", "tools": ["Read"], "outputs": _WITH_OUTPUT},
        }
        path = _write_pack(tmp_path, nodes)

        assert _rules(check_pipeline_file(path)) == {("bare", RULE_NOTHING_TO_DO)}

    def test_an_unreadable_contract_is_a_warning_not_a_crash(self, tmp_path):
        path = _write_pack(tmp_path, {"a": _agent("missing")})

        findings = check_pipeline_file(path)

        assert _rules(findings) == {("a", RULE_CONTRACT_UNRESOLVED)}
        assert findings[0].severity == SEVERITY_WARNING

    def test_a_pack_qualified_contract_resolves_in_the_pipelines_own_pack(self, tmp_path):
        pack_root = tmp_path / "mypack"
        pack_root.mkdir()
        path = _write_pack(pack_root, {"a": _agent("mypack:full")}, {"full": _WITH_OUTPUT})

        assert check_pipeline_file(path) == []


class TestAmbientWithoutReason:
    def test_ambient_without_a_reason_is_reported_not_raised(self, tmp_path):
        path = _write_pack(
            tmp_path, {"a": _agent("full")}, {"full": _WITH_OUTPUT}, agent_environment="ambient"
        )

        findings = check_pipeline_file(path)

        assert ("<pipeline>", RULE_AMBIENT_WITHOUT_REASON) in _rules(findings)
        assert next(f for f in findings if f.rule == RULE_AMBIENT_WITHOUT_REASON).anchor == (
            "#agent-session-context"
        )
        assert has_error(findings)

    def test_ambient_with_a_reason_is_clean(self, tmp_path):
        path = _write_pack(
            tmp_path,
            {"a": _agent("full")},
            {"full": _WITH_OUTPUT},
            agent_environment="ambient",
            agent_environment_reason="dispatches a skill that has no pipeline equivalent",
        )

        assert check_pipeline_file(path) == []


class TestToolSetAndListings:
    def test_an_isolated_node_without_a_tool_set_warns_under_both_rules(self, tmp_path):
        nodes = {"a": {"type": "agent", "contract": "full"}}
        path = _write_pack(tmp_path, nodes, {"full": _WITH_OUTPUT})

        findings = check_pipeline_file(path)

        assert _rules(findings) == {
            ("a", RULE_BUILT_IN_TOOL_SET),
            ("a", RULE_SKILL_AND_AGENT_LISTINGS),
        }
        assert {f.severity for f in findings} == {SEVERITY_WARNING}
        assert not has_error(findings)

    @pytest.mark.parametrize("listing_tool", ["Skill", "Agent"])
    def test_an_isolated_tool_set_with_skill_or_agent_is_an_error(self, tmp_path, listing_tool):
        nodes = {"a": _agent("full", tools=["Bash", listing_tool])}
        path = _write_pack(tmp_path, nodes, {"full": _WITH_OUTPUT})

        findings = check_pipeline_file(path)

        assert _rules(findings) == {("a", RULE_SKILL_AND_AGENT_LISTINGS)}
        assert findings[0].severity == SEVERITY_ERROR
        assert findings[0].anchor == "#skill-and-agent-listings"

    def test_an_ambient_node_is_not_reported_for_listings_the_ambient_finding_covers(
        self, tmp_path
    ):
        nodes = {"a": _agent("full", tools=["Skill"])}
        path = _write_pack(
            tmp_path,
            nodes,
            {"full": _WITH_OUTPUT},
            agent_environment="ambient",
            agent_environment_reason="r",
        )

        assert check_pipeline_file(path) == []

    def test_an_empty_declared_tool_set_is_clean(self, tmp_path):
        path = _write_pack(tmp_path, {"a": _agent("full", tools=[])}, {"full": _WITH_OUTPUT})

        assert check_pipeline_file(path) == []


class TestGateOnlyNodeInASharedSession:
    _GATE_OUTPUT = {"OK": {"type": "string", "description": "d"}}

    def _chain(self, tmp_path: Path, consumer: dict) -> Path:
        nodes = {
            "first": _agent("full"),
            "gate": _agent(
                "gate",
                context="shared",
                input={"upstream": "${nodes.first.output}"},
            ),
            "consumer": consumer,
        }
        return _write_pack(tmp_path, nodes, {"full": _WITH_OUTPUT, "gate": self._GATE_OUTPUT})

    def test_a_shared_node_whose_output_only_gates_is_reported_after_an_upstream_agent(
        self, tmp_path
    ):
        consumer = {
            "type": "script",
            "command": "true",
            "input": {"ok": {"from": "${nodes.gate.OK}", "when": "nodes.gate.OK == 'yes'"}},
        }

        findings = check_pipeline_file(self._chain(tmp_path, consumer))

        assert _rules(findings) == {("gate", RULE_GATE_ONLY_SHARED)}
        assert findings[0].severity == SEVERITY_WARNING
        assert findings[0].anchor == "#gate-only-node-in-a-shared-session"

    def test_a_node_whose_output_is_read_as_data_is_not_gate_only(self, tmp_path):
        consumer = {"type": "script", "command": "true", "input": {"ok": "${nodes.gate.OK}"}}

        assert check_pipeline_file(self._chain(tmp_path, consumer)) == []

    def test_a_node_gating_another_by_when_is_gate_only(self, tmp_path):
        consumer = {"type": "script", "command": "true", "when": "nodes.gate.OK == 'yes'"}

        findings = check_pipeline_file(self._chain(tmp_path, consumer))

        assert _rules(findings) == {("gate", RULE_GATE_ONLY_SHARED)}

    def test_a_fresh_session_is_not_reported(self, tmp_path):
        nodes = {
            "first": _agent("full"),
            "gate": _agent("gate", context="fresh", input={"u": "${nodes.first.output}"}),
        }
        path = _write_pack(tmp_path, nodes, {"full": _WITH_OUTPUT, "gate": self._GATE_OUTPUT})

        assert check_pipeline_file(path) == []

    def test_a_shared_node_with_no_upstream_agent_session_is_not_reported(self, tmp_path):
        nodes = {"gate": _agent("gate", context="shared")}
        path = _write_pack(tmp_path, nodes, {"gate": self._GATE_OUTPUT})

        assert check_pipeline_file(path) == []


class TestCleanAndMalformedDefinitions:
    def test_a_clean_pipeline_yields_no_findings(self, tmp_path):
        nodes = {
            "begin": {"type": "start"},
            "a": _agent("full"),
            "s": {"type": "script", "command": "true"},
        }
        path = _write_pack(tmp_path, nodes, {"full": _WITH_OUTPUT})

        findings = check_pipeline_file(path)

        assert findings == []
        assert not has_error(findings)

    def test_a_file_without_a_pipeline_mapping_is_an_error_of_the_check(self, tmp_path):
        path = tmp_path / "bad.yaml"
        path.write_text("nodes: {}\n")

        with pytest.raises(EfficiencyCheckError, match="no top-level 'pipeline:'"):
            check_pipeline_file(path)

    def test_the_check_makes_no_assistant_call(self, tmp_path, monkeypatch):
        def refuse(*args, **kwargs):
            raise AssertionError("the efficiency check must not start a process")

        monkeypatch.setattr(subprocess, "run", refuse)
        monkeypatch.setattr(subprocess, "Popen", refuse)
        path = _write_pack(tmp_path, {"a": _agent("empty")}, {"empty": {}})

        assert has_error(check_pipeline_file(path))


class TestCommandLine:
    def _run(self, capsys, path: Path, output_format: str = "text") -> tuple[int, str]:
        arguments = argparse.Namespace(
            pipeline=str(path), contracts_root=None, format=output_format
        )
        with pytest.raises(SystemExit) as exit_info:
            cli._check_efficiency_command(arguments)
        return exit_info.value.code, capsys.readouterr().out

    def test_an_error_level_finding_exits_non_zero_and_names_the_handbook_section(
        self, tmp_path, capsys
    ):
        path = _write_pack(tmp_path, {"a": _agent("empty")}, {"empty": {}})

        code, output = self._run(capsys, path)

        assert code == 1
        assert "doc/pipeline-authoring.md#agent-node-with-nothing-to-do" in output
        assert "a" in output

    def test_json_output_carries_node_rule_anchor_severity_and_message(self, tmp_path, capsys):
        path = _write_pack(tmp_path, {"a": _agent("empty")}, {"empty": {}})

        _, output = self._run(capsys, path, "json")

        assert json.loads(output) == [
            {
                "node": "a",
                "rule": RULE_NOTHING_TO_DO,
                "anchor": "#agent-node-with-nothing-to-do",
                "severity": "error",
                "message": json.loads(output)[0]["message"],
            }
        ]

    def test_json_line_output_is_the_same_list_on_one_physical_line(self, tmp_path, capsys):
        path = _write_pack(tmp_path, {"a": _agent("empty")}, {"empty": {}})

        _, indented = self._run(capsys, path, "json")
        _, single_line = self._run(capsys, path, "json-line")

        assert len(single_line.strip().splitlines()) == 1
        assert json.loads(single_line) == json.loads(indented)

    def test_json_line_output_of_no_findings_is_an_empty_list_on_one_line(self, tmp_path, capsys):
        nodes = {"a": {"type": "agent", "contract": "full", "tools": ["Read"]}}
        path = _write_pack(tmp_path, nodes, {"full": _WITH_OUTPUT})

        _, output = self._run(capsys, path, "json-line")

        assert output.strip() == "[]"

    def test_the_default_format_stays_human_readable(self):
        parsed = cli._build_parser().parse_args(["check-efficiency", "p.yaml"])

        assert parsed.format == "text"

    def test_warnings_alone_exit_zero(self, tmp_path, capsys):
        nodes = {"a": {"type": "agent", "contract": "full"}}
        path = _write_pack(tmp_path, nodes, {"full": _WITH_OUTPUT})

        code, _ = self._run(capsys, path)

        assert code == 0

    def test_the_subcommand_is_registered(self):
        parsed = cli._build_parser().parse_args(["check-efficiency", "p.yaml", "--format", "json"])

        assert (parsed.command, parsed.pipeline, parsed.format) == (
            "check-efficiency",
            "p.yaml",
            "json",
        )
