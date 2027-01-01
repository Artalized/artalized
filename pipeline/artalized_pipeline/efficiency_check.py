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

"""Deterministic efficiency check of a pipeline definition (REQ-PIPELINE-114).

Applies the rules of ``doc/pipeline-authoring.md`` that are computable from a
pipeline definition and its agent contracts, before the pipeline spends any
tokens. It reads the raw YAML rather than loading the pipeline through the
engine, because a definition pipeline startup would refuse (an ``ambient``
environment without a reason) must be reported alongside the other findings,
not abort the check. It makes no AI call.

Rules that need judgement (``#deterministic-cli-step``, ``#prose-precondition``,
model tier, session mode) are not computed here; the pipeline-optimizer applies
them to the findings this check hands it.
"""

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

HANDBOOK_PATH = "doc/pipeline-authoring.md"

SEVERITY_ERROR = "error"
SEVERITY_WARNING = "warning"

RULE_NOTHING_TO_DO = "agent-node-with-nothing-to-do"
RULE_AMBIENT_WITHOUT_REASON = "ambient-without-reason"
RULE_BUILT_IN_TOOL_SET = "built-in-tool-set"
RULE_SKILL_AND_AGENT_LISTINGS = "skill-and-agent-listings"
RULE_GATE_ONLY_SHARED = "gate-only-node-in-a-shared-session"
RULE_CONTRACT_UNRESOLVED = "contract-unresolved"

#: Handbook section anchor each rule cites.
RULE_ANCHORS = {
    RULE_NOTHING_TO_DO: "#agent-node-with-nothing-to-do",
    RULE_AMBIENT_WITHOUT_REASON: "#agent-session-context",
    RULE_BUILT_IN_TOOL_SET: "#built-in-tool-set",
    RULE_SKILL_AND_AGENT_LISTINGS: "#skill-and-agent-listings",
    RULE_GATE_ONLY_SHARED: "#gate-only-node-in-a-shared-session",
    RULE_CONTRACT_UNRESOLVED: "#agent-node-with-nothing-to-do",
}

#: Rules whose error-level findings a generator topology may waive with a stated reason. The
#: ambient-without-reason finding is not waivable: its stated reason is the pipeline's own
#: ``agent_environment_reason``, and pipeline startup refuses the definition without it.
WAIVABLE_RULES = frozenset({RULE_NOTHING_TO_DO, RULE_SKILL_AND_AGENT_LISTINGS})

#: The ``node`` a finding about the pipeline as a whole names.
PIPELINE_SCOPE = "<pipeline>"

#: Built-in tools that bring the skill and agent listings into a session.
LISTING_TOOLS = frozenset({"Skill", "Agent"})

_REFERENCE_PATTERN = re.compile(r"\$\{nodes\.([A-Za-z0-9_\-]+)\.([A-Za-z0-9_]+)[^}]*\}")
_WHEN_REFERENCE_PATTERN = re.compile(r"nodes\.([A-Za-z0-9_\-]+)\.([A-Za-z0-9_]+)")
_STDOUT_OUTPUT = "stdout"
_IMPLICIT_OUTPUT_KEY = "output"
_CONSUMPTION_DATA = "data"
_CONSUMPTION_GATE = "gate"


class EfficiencyCheckError(Exception):
    """Raised when a pipeline file cannot be read as a pipeline definition at all."""


@dataclass(frozen=True)
class EfficiencyFinding:
    """One handbook rule a pipeline definition breaks."""

    node: str
    rule: str
    severity: str
    message: str

    @property
    def anchor(self) -> str:
        return RULE_ANCHORS[self.rule]

    @property
    def handbook_reference(self) -> str:
        return f"{HANDBOOK_PATH}{self.anchor}"

    def to_dict(self) -> dict[str, str]:
        return {
            "node": self.node,
            "rule": self.rule,
            "anchor": self.anchor,
            "severity": self.severity,
            "message": self.message,
        }


def has_error(findings: list[EfficiencyFinding]) -> bool:
    """Return True when any finding is error-level."""
    return any(finding.severity == SEVERITY_ERROR for finding in findings)


def render_text(findings: list[EfficiencyFinding]) -> str:
    """Render findings one per line: severity, node, rule, handbook reference, message."""
    if not findings:
        return "No efficiency findings."
    return "\n".join(
        f"{finding.severity:<7} {finding.node}  [{finding.rule}] {finding.handbook_reference}"
        f" -- {finding.message}"
        for finding in findings
    )


def render_json(findings: list[EfficiencyFinding]) -> str:
    """Render findings as the machine form the pipeline-optimizer node consumes."""
    return json.dumps([finding.to_dict() for finding in findings], indent=2)


def render_json_line(findings: list[EfficiencyFinding]) -> str:
    """Render findings as the same JSON list on a single line.

    A script node's ``outputs.<name>: stdout`` channel keeps only the last non-empty stdout line,
    so the pretty-printed form would reach a downstream node as its closing bracket. One physical
    line carries the whole list through that channel, an empty list included.
    """
    return json.dumps([finding.to_dict() for finding in findings], separators=(",", ":"))


def check_pipeline_file(
    pipeline_path: Path, contracts_root: Path | None = None
) -> list[EfficiencyFinding]:
    """Check the pipeline YAML at ``pipeline_path`` against the computable handbook rules.

    ``contracts_root`` is the directory holding ``contracts/<name>.json`` or
    ``nodes/<name>/contract.json``; it defaults to the pack directory the
    pipeline sits in (the parent of its ``pipelines/`` directory).
    """
    definition = _read_pipeline_definition(pipeline_path)
    root = contracts_root if contracts_root is not None else pipeline_path.resolve().parent.parent
    return check_pipeline_definition(definition, _ContractReader(root))


def check_pipeline_definition(
    definition: dict[str, Any], contracts: "_ContractReader"
) -> list[EfficiencyFinding]:
    """Return every computable-rule finding for one parsed ``pipeline:`` mapping."""
    nodes = _mapping_field(definition, "nodes")
    isolated = definition.get("agent_environment", "isolated") != "ambient"
    consumption = _consumption_map(definition, nodes)
    findings = _check_environment(definition)
    for node_id, node in nodes.items():
        if isinstance(node, dict) and node.get("type") == "agent":
            findings.extend(
                _check_agent_node(node_id, node, nodes, isolated, contracts, consumption)
            )
    return findings


def _mapping_field(mapping: dict[str, Any], key: str) -> dict[str, Any]:
    """The mapping under *key*, or an empty one when the field is absent or not a mapping."""
    value = mapping.get(key)
    return value if isinstance(value, dict) else {}


def _read_pipeline_definition(pipeline_path: Path) -> dict[str, Any]:
    try:
        raw = yaml.safe_load(pipeline_path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as error:
        raise EfficiencyCheckError(f"{pipeline_path}: cannot be read as YAML: {error}") from error
    if not isinstance(raw, dict) or not isinstance(raw.get("pipeline"), dict):
        raise EfficiencyCheckError(f"{pipeline_path}: no top-level 'pipeline:' mapping")
    return raw["pipeline"]


def _check_environment(definition: dict[str, Any]) -> list[EfficiencyFinding]:
    findings: list[EfficiencyFinding] = []
    reason = definition.get("agent_environment_reason")
    has_reason = isinstance(reason, str) and bool(reason.strip())
    if definition.get("agent_environment") == "ambient" and not has_reason:
        findings.append(
            EfficiencyFinding(
                PIPELINE_SCOPE,
                RULE_AMBIENT_WITHOUT_REASON,
                SEVERITY_ERROR,
                "'agent_environment: ambient' without an 'agent_environment_reason'; state which "
                "rule of Agent session context the pipeline departs from and why "
                "(pipeline startup refuses this definition)",
            )
        )
    return findings


def _check_agent_node(
    node_id: str,
    node: dict[str, Any],
    nodes: dict[str, Any],
    isolated: bool,
    contracts: "_ContractReader",
    consumption: dict[tuple[str, str], set[str]],
) -> list[EfficiencyFinding]:
    declared_outputs = _declared_outputs(node, contracts)
    findings = _check_outputs(node_id, node, declared_outputs)
    findings.extend(_check_tool_set(node_id, node, isolated))
    findings.extend(_check_gate_only_shared(node_id, node, nodes, declared_outputs, consumption))
    return findings


def _declared_outputs(node: dict[str, Any], contracts: "_ContractReader") -> list[str] | None:
    """Return the output keys the node declares, or ``None`` when its contract cannot be read."""
    contract_reference = node.get("contract")
    if isinstance(contract_reference, str) and contract_reference.strip():
        return contracts.output_keys(contract_reference.strip())
    inline = _mapping_field(node, "outputs")
    return [key for key, spec in inline.items() if spec != _STDOUT_OUTPUT]


def _check_outputs(
    node_id: str, node: dict[str, Any], declared_outputs: list[str] | None
) -> list[EfficiencyFinding]:
    if declared_outputs is None:
        return [
            EfficiencyFinding(
                node_id,
                RULE_CONTRACT_UNRESOLVED,
                SEVERITY_WARNING,
                f"contract '{node.get('contract')}' could not be read, so the node's outputs "
                "are unknown and the output-dependent rules were not computed for it",
            )
        ]
    if declared_outputs:
        return []
    return [
        EfficiencyFinding(
            node_id,
            RULE_NOTHING_TO_DO,
            SEVERITY_ERROR,
            "agent node declares no outputs: it pays a full agent prefix to produce nothing a "
            "downstream node can read; fold its work into the consuming node, script it, or drop it",
        )
    ]


def _check_tool_set(node_id: str, node: dict[str, Any], isolated: bool) -> list[EfficiencyFinding]:
    tools = node.get("tools")
    if tools is None:
        findings = [
            EfficiencyFinding(
                node_id,
                RULE_BUILT_IN_TOOL_SET,
                SEVERITY_WARNING,
                "agent node declares no 'tools' set, so every built-in tool schema is re-read "
                "on every turn; declare the smallest set the node uses",
            )
        ]
        if isolated:
            findings.append(
                EfficiencyFinding(
                    node_id,
                    RULE_SKILL_AND_AGENT_LISTINGS,
                    SEVERITY_WARNING,
                    "isolated agent node with no declared tool set still receives the skill and "
                    "agent listings; declare a tool set without Skill and Agent",
                )
            )
        return findings
    listing_tools = sorted(LISTING_TOOLS.intersection(_tool_names(tools)))
    if isolated and listing_tools:
        return [
            EfficiencyFinding(
                node_id,
                RULE_SKILL_AND_AGENT_LISTINGS,
                SEVERITY_ERROR,
                f"isolated agent node declares {', '.join(listing_tools)} in its tool set, which "
                "brings the skill and agent listings into every turn; drop them or dispatch a "
                "'type: pipeline' node instead",
            )
        ]
    return []


def _tool_names(tools: Any) -> list[str]:
    return (
        [tool.strip() for tool in tools if isinstance(tool, str)] if isinstance(tools, list) else []
    )


def _check_gate_only_shared(
    node_id: str,
    node: dict[str, Any],
    nodes: dict[str, Any],
    declared_outputs: list[str] | None,
    consumption: dict[tuple[str, str], set[str]],
) -> list[EfficiencyFinding]:
    if node.get("context") != "shared" or declared_outputs is None:
        return []
    if _is_data_consumed(node_id, declared_outputs, consumption):
        return []
    base_id = _shared_base_agent(node, nodes)
    if base_id is None:
        return []
    return [
        EfficiencyFinding(
            node_id,
            RULE_GATE_ONLY_SHARED,
            SEVERITY_WARNING,
            f"gate-only agent node continues the shared session of '{base_id}', whose accumulated "
            "context is re-read on every turn (the handbook's 50k-token threshold is approximated "
            "by any upstream agent node in the chain); run it as a script, or in a 'fresh' or "
            "'fork' session holding only what it reads",
        )
    ]


def _is_data_consumed(
    node_id: str, declared_outputs: list[str], consumption: dict[tuple[str, str], set[str]]
) -> bool:
    return any(
        _CONSUMPTION_DATA in consumption.get((node_id, output_key), set())
        for output_key in declared_outputs
    )


def _shared_base_agent(node: dict[str, Any], nodes: dict[str, Any]) -> str | None:
    """Return the agent node whose session ``node`` continues, or ``None`` when it has none."""
    base_session = node.get("base_session")
    if isinstance(base_session, str) and base_session and base_session != "predecessor":
        candidate = nodes.get(base_session)
        return base_session if _records_agent_session(candidate) else None
    for upstream_id in _ordered_upstream_ids(node):
        if _records_agent_session(nodes.get(upstream_id)):
            return upstream_id
    return None


def _records_agent_session(node: Any) -> bool:
    if not isinstance(node, dict):
        return False
    return node.get("type") == "agent" or (
        node.get("type") == "agent_router" and bool(node.get("contract"))
    )


def _ordered_upstream_ids(node: dict[str, Any]) -> list[str]:
    """Return the node ids the ``input`` map references, unique, in declaration order."""
    input_map = _mapping_field(node, "input")
    upstream_ids: list[str] = []
    for entry in input_map.values():
        expression = entry.get("from") if isinstance(entry, dict) else entry
        if not isinstance(expression, str):
            continue
        for match in _REFERENCE_PATTERN.finditer(expression):
            if match.group(1) not in upstream_ids:
                upstream_ids.append(match.group(1))
    return upstream_ids


def _consumption_map(
    definition: dict[str, Any], nodes: dict[str, Any]
) -> dict[tuple[str, str], set[str]]:
    """Map each ``(node, output key)`` to how other parts of the pipeline consume it.

    ``data`` is a plain reference some node reads. ``gate`` is a ``when:``
    expression, a conditional input edge, a retry condition or a pipeline
    output. A reference to the implicit ``output`` key is an ordering edge, not
    a declared output, and is never recorded.
    """
    consumption: dict[tuple[str, str], set[str]] = {}
    for node in nodes.values():
        if isinstance(node, dict):
            _collect_references(node, consumption, _CONSUMPTION_DATA)
    _collect_references(definition.get("outputs"), consumption, _CONSUMPTION_GATE)
    return consumption


def _collect_references(
    value: Any, consumption: dict[tuple[str, str], set[str]], kind: str
) -> None:
    if isinstance(value, dict):
        conditional_edge = "from" in value and "when" in value
        for key, child in value.items():
            if key == "when":
                _record_references(_WHEN_REFERENCE_PATTERN, child, consumption, _CONSUMPTION_GATE)
            elif key == "from" and conditional_edge:
                _record_references(_REFERENCE_PATTERN, child, consumption, _CONSUMPTION_GATE)
            else:
                _collect_references(child, consumption, kind)
    elif isinstance(value, list):
        for child in value:
            _collect_references(child, consumption, kind)
    else:
        _record_references(_REFERENCE_PATTERN, value, consumption, kind)


def _record_references(
    pattern: re.Pattern[str], value: Any, consumption: dict[tuple[str, str], set[str]], kind: str
) -> None:
    if not isinstance(value, str):
        return
    for match in pattern.finditer(value):
        node_id, output_key = match.group(1), match.group(2)
        if output_key != _IMPLICIT_OUTPUT_KEY:
            consumption.setdefault((node_id, output_key), set()).add(kind)


class _ContractReader:
    """Reads an agent node's contract output keys from a pack or workspace directory."""

    def __init__(self, root: Path) -> None:
        self._root = root

    def output_keys(self, reference: str) -> list[str] | None:
        """Return the output keys the contract declares, or ``None`` when it cannot be read."""
        path = self._locate(reference)
        if path is None:
            return None
        try:
            contract = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None
        outputs = contract.get("output") if isinstance(contract, dict) else None
        return list(outputs) if isinstance(outputs, dict) else []

    def _locate(self, reference: str) -> Path | None:
        pack, _, name = reference.rpartition(":")
        search_root = self._root
        if pack and self._root.name != pack.rpartition("/")[2]:
            search_root = self._root.parent / pack.rpartition("/")[2]
        for candidate in (
            search_root / "contracts" / f"{name}.json",
            search_root / "nodes" / name / "contract.json",
        ):
            if candidate.is_file():
                return candidate
        return None
