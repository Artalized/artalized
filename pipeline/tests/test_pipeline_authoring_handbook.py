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

"""Guard for the pipeline authoring handbook cross-document contract
(REQ-DEVEXP-004): section structure, link reachability in both directions,
cost-section rules, generator references and the tracked routing rule."""

import re
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
from node_bundle_projection import repo_root  # noqa: E402

_REPO_ROOT = Path(repo_root())
_HANDBOOK = _REPO_ROOT / "doc" / "pipeline-authoring.md"
_RULE = _REPO_ROOT / ".claude" / "rules" / "authoring-pipelines.md"
_WORKFLOW = _REPO_ROOT / "packs" / "artalized" / "sources" / "pipeline.generator.workflow.md"
_BUNDLE_CONTEXT = (
    _REPO_ROOT / "packs" / "artalized" / "nodes" / "artalized-pipeline-generator" / "context.md"
)

_REQUIRED_HEADINGS = [
    "Node type selection",
    "Node granularity",
    "Session mode",
    "Model tier",
    "Fan-out boundaries",
    "Config gating",
    "Cost consequences",
    "Recommended defaults",
    "Related",
]
_DECISION_HEADINGS = _REQUIRED_HEADINGS[:6]
_LINK_PATTERN = re.compile(r"\]\(([^)\s]+)\)")


def _handbook_text() -> str:
    return _HANDBOOK.read_text(encoding="utf-8")


def _section(text: str, heading: str) -> str:
    match = re.search(rf"^## {re.escape(heading)}\n(.*?)(?=^## |\Z)", text, re.S | re.M)
    assert match, f"missing section: {heading}"
    return match.group(1)


def test_handbook_has_every_required_heading():
    headings = re.findall(r"^## (.+)$", _handbook_text(), re.M)
    missing = [heading for heading in _REQUIRED_HEADINGS if heading not in headings]
    assert not missing


@pytest.mark.parametrize("heading", _DECISION_HEADINGS)
def test_decision_section_has_options_criteria_default_and_revisit(heading):
    body = _section(_handbook_text(), heading)
    assert "Options" in body
    assert "Criteria" in body
    assert "Recommended default" in body
    assert "Revisit when" in body


def test_every_relative_link_in_handbook_resolves():
    broken = []
    for target in _LINK_PATTERN.findall(_handbook_text()):
        if target.startswith(("http://", "https://", "#", "mailto:")):
            continue
        path_part = target.split("#", 1)[0]
        if not (_HANDBOOK.parent / path_part).resolve().exists():
            broken.append(target)
    assert not broken


@pytest.mark.parametrize(
    "fragment",
    [
        "nodes/README.md",
        "design.md",
        "cost/session-splitting-tipping-point.md",
        "pipeline.generator.workflow.md",
        ".claude/rules/authoring-pipelines.md",
    ],
)
def test_handbook_links_to_companion_document(fragment):
    assert fragment in _handbook_text()


def test_cost_section_cites_measurement_and_requirement():
    body = _section(_handbook_text(), "Cost consequences")
    assert "session-splitting-tipping-point.md" in body
    assert "REQ-PIPELINE-087" in body


def test_cost_section_quotes_no_dollar_figure():
    body = _section(_handbook_text(), "Cost consequences")
    assert not re.search(r"\$\d", body)


def test_cost_section_names_served_model_caveat():
    body = _section(_handbook_text(), "Cost consequences").lower()
    assert "served_model" in body or "served model" in body or "served-model" in body


@pytest.mark.parametrize("relative", ["doc/nodes/README.md", "doc/demo.md", "README.md"])
def test_inbound_document_links_handbook(relative):
    text = (_REPO_ROOT / relative).read_text(encoding="utf-8")
    assert "pipeline-authoring.md" in text


@pytest.mark.parametrize("source", [_WORKFLOW, _BUNDLE_CONTEXT], ids=["workflow", "bundle"])
def test_generator_references_handbook_and_default_label(source):
    text = source.read_text(encoding="utf-8")
    assert "doc/pipeline-authoring.md" in text
    assert "handbook default" in text


def test_routing_rule_is_tracked_and_not_ignored():
    if not (_REPO_ROOT / ".git").exists():
        pytest.skip("not a git checkout")
    tracked = subprocess.run(
        ["git", "ls-files", "--error-unmatch", str(_RULE)],
        cwd=_REPO_ROOT,
        capture_output=True,
        check=False,
    )
    ignored = subprocess.run(["git", "check-ignore", "-q", str(_RULE)], cwd=_REPO_ROOT, check=False)
    assert tracked.returncode == 0
    assert ignored.returncode != 0


def test_routing_rule_names_generator_and_direct_edit_threshold():
    text = _RULE.read_text(encoding="utf-8")
    assert "generator" in text
    for term in ("model", "context", "when:", "fan-out"):
        assert term in text


_AGENT_SESSION_RULES = [
    "Routing envelope",
    "Skill and agent listings",
    "PRD and TRD core principles",
    "Coding rules",
    "Built-in tool set",
    "Ancestor memory files",
]
_NODE_SHAPE_RULES = [
    "Agent node with nothing to do",
    "Deterministic CLI step",
    "Prose precondition",
    "Gate-only node in a shared session",
]
_PREFIX_FIGURES = ["20.7k", "12.4k", "7.5k", "2.2k", "2.6k", "2.3k", "1.0k", "16.9k"]
_LIVE_RUN_IDS = ["01a17e76-cc40-7d31-a846-f488e289c490", "01a17e7d-65e2-7447-8c2b-84bac4bb89b4"]


def _subsection(section_body: str, heading: str) -> str:
    match = re.search(rf"^### {re.escape(heading)}\n(.*?)(?=^### |\Z)", section_body, re.S | re.M)
    assert match, f"missing rule: {heading}"
    return match.group(1)


def _assert_rule_parts(rule_body: str) -> None:
    for part in ("**Rule**", "**Reason**", "**Recommended default**", "**Revisit when**"):
        assert part in rule_body, part


@pytest.mark.parametrize("rule", _AGENT_SESSION_RULES)
def test_agent_session_rule_states_rule_reason_default_and_revisit(rule):
    _assert_rule_parts(_subsection(_section(_handbook_text(), "Agent session context"), rule))


@pytest.mark.parametrize("rule", _NODE_SHAPE_RULES)
def test_node_shape_rule_states_rule_reason_default_and_revisit(rule):
    _assert_rule_parts(_subsection(_section(_handbook_text(), "Node shape"), rule))


def test_node_shape_script_and_gate_rules_link_their_existing_sections():
    body = _section(_handbook_text(), "Node shape")
    assert "(#node-type-selection)" in _subsection(body, "Deterministic CLI step")
    assert "(#config-gating)" in _subsection(body, "Prose precondition")


def test_node_shape_gate_only_rule_states_its_threshold():
    rule = _subsection(
        _section(_handbook_text(), "Node shape"), "Gate-only node in a shared session"
    )
    assert "50k tokens" in rule


def test_agent_session_section_cites_prefix_decomposition_and_live_runs():
    body = _section(_handbook_text(), "Agent session context")
    assert "2026-10-27" in body
    missing = [value for value in _PREFIX_FIGURES + _LIVE_RUN_IDS if value not in body]
    assert not missing


@pytest.mark.parametrize("decision", ["Agent environment", "Tool set", "Instruction content"])
def test_recommended_defaults_table_has_agent_session_row(decision):
    body = _section(_handbook_text(), "Recommended defaults")
    assert re.search(rf"^\| {re.escape(decision)} \|", body, re.M)


_OPTIMIZER_WORKFLOW = (
    _REPO_ROOT / "packs" / "artalized" / "sources" / "pipeline.optimizer.workflow.md"
)
_OPTIMIZER_BUNDLE_CONTEXT = (
    _REPO_ROOT / "packs" / "artalized" / "nodes" / "artalized-pipeline-optimizer" / "context.md"
)
_AUTHORING_SOURCES = {
    "generator-workflow": _WORKFLOW,
    "generator-bundle": _BUNDLE_CONTEXT,
    "optimizer-workflow": _OPTIMIZER_WORKFLOW,
    "optimizer-bundle": _OPTIMIZER_BUNDLE_CONTEXT,
}


@pytest.mark.parametrize("source", _AUTHORING_SOURCES.values(), ids=_AUTHORING_SOURCES.keys())
def test_authoring_workflow_reads_the_agent_session_and_node_shape_sections(source):
    text = source.read_text(encoding="utf-8")
    assert "doc/pipeline-authoring.md" in text
    assert "doc/pipeline-authoring.md#agent-session-context" in text
    assert "doc/pipeline-authoring.md#node-shape" in text
    assert re.search(r"`doc/pipeline-authoring\.md`[^\n]{0,20}\bin full", text)


@pytest.mark.parametrize("source", _AUTHORING_SOURCES.values(), ids=_AUTHORING_SOURCES.keys())
def test_authoring_workflow_proposals_cite_the_rule_they_apply(source):
    text = source.read_text(encoding="utf-8")
    assert re.search(r"rule (you |it )?appl(y|ies)", text)
    assert "handbook default" in text


def test_agent_session_section_cites_the_isolation_probe():
    body = _section(_handbook_text(), "Agent session context")
    missing = [value for value in ("66.2k", "40.5k", "14.9k", "6.0k") if value not in body]
    assert not missing
    memory_rule = _subsection(body, "Ancestor memory files")
    assert "CLAUDE_CODE_DISABLE_AUTO_MEMORY=1" in memory_rule
    assert "REQ-EXTENSION-096" in memory_rule
    assert "(#built-in-tool-set)" in _subsection(body, "Skill and agent listings")


def test_isolation_probe_names_its_tool_and_re_measure_conditions():
    body = _section(_handbook_text(), "Agent session context")
    assert "tools/measure_agent_session_prefix.py" in body
    assert "Claude Code 2.1.311 on 2026-10-27, one sample per mode" in body
    for condition in (
        "new Claude\nCode version",
        "isolation flags",
        "`CLAUDE.local.md`, rules, plugins or memory",
    ):
        assert condition in body
    assert "measure_agent_session_prefix.py" in _section(_handbook_text(), "Related")


def test_output_delivery_section_states_the_final_message_threshold_and_no_narration():
    body = _subsection(_section(_handbook_text(), "Node shape"), "Output delivery")
    unwrapped = " ".join(body.split())
    assert "at most 4 outputs, on any tier and with any tools" in unwrapped
    assert "at most 3 outputs, each typed `string`, `number` or `list`" in unwrapped
    assert "on the `sonnet` tier and without a file-editing tool" in unwrapped
    assert "`no_tool_use`" not in body
    assert "no progress narration" in body
    defaults_row = next(
        line for line in _handbook_text().splitlines() if line.startswith("| Output delivery |")
    )
    assert "at most 4 scalar outputs" in defaults_row
    assert "on `sonnet` without a file-editing tool with at most 3 outputs" in defaults_row
    assert "REQ-EXTENSION-152" in defaults_row
    assert "`no_tool_use`" not in defaults_row
