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

"""Rulebook rule R9: a rule-bearing node's text must survive any variant.

The blind evaluation judges the behaviour inventory (files written, declared
outputs, human interaction, decision points), so a node that declares no output
and only states rules other nodes are bound by changes no observable effect when
it is dropped or emptied. This guard closes that gap statically: it compares a
variant against the session's original target and names every such node whose
rule text no node of the variant still carries.

Rule identity (generic, no target is named):

* rule-bearing: an ``agent`` node of the original that declares no output (no
  ``outputs:`` map and a contract whose ``output`` is empty or unresolvable);
* its rule text: the node's inline ``prompt`` (or the text of its
  ``prompt_file``) / ``instructions`` / ``additional_context`` plus its node bundle's text. A bundle's ``context.md``
  carries a fragment placeholder spliced at startup; when the bundle names a
  ``fragment`` that resolves to a file, that fragment text stands in for the
  placeholder, otherwise the ``context.md`` text alone is the identity;
* carried: the whitespace-collapsed rule text is a substring of the resolved
  text of at least one node of the variant (the node itself included, so an
  untouched node is trivially carried).

Self-contained (stdlib + PyYAML), imported the same way as the other improver
scripts, so it never depends on the engine package being importable.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).parent))

import improver_inventory  # noqa: E402
import yaml  # noqa: E402

RULE_ID = "R9"

_INLINE_TEXT_FIELDS = ("prompt", "instructions", "additional_context")
_FRAGMENT_PLACEHOLDER = "<!-- FRAGMENT-REFERENCE-PLACEHOLDER -->"


def _normalize(text: str) -> str:
    return " ".join(text.split())


def _pipeline_nodes(pipeline_path: Path) -> dict[str, dict[str, Any]]:
    document = yaml.safe_load(pipeline_path.read_text(encoding="utf-8")) or {}
    nodes = (document.get("pipeline") or {}).get("nodes") or {}
    return {node_id: node for node_id, node in nodes.items() if isinstance(node, dict)}


def _bundle_directories(contract_name: str, workspace: Path) -> list[Path]:
    """Candidate node-bundle directories for a contract name, most specific first.

    A dotted contract name ``<family>.<node>`` lives under ``nodes/<family>/<node>``;
    an undotted one under ``nodes/<name>``. The user-owned, authored-pack and
    in-repository pack layers are all searched.
    """
    family, _, node_name = contract_name.partition(".")
    relative = Path("nodes") / family / node_name if node_name else Path("nodes") / family
    roots = [
        workspace / ".artalized",
        *sorted(workspace.glob(".artalized/packs/*")),
        *sorted(workspace.glob(".artalized/packs-fetched/*")),
        *sorted(workspace.glob("packs/*")),
    ]
    return [root / relative for root in roots]


def _first_existing_file(directories: list[Path], filename: str) -> Path | None:
    for directory in directories:
        candidate = directory / filename
        if candidate.is_file():
            return candidate
    return None


def _fragment_text(reference: str, workspace: Path) -> str:
    """The text of a bundle's declared fragment, or ``""`` when it is not on disk.

    A fragment reference is relative to the workspace's own fragment directory, a
    hidden directory directly under the workspace root; it is located by its
    ``fragments/<reference>`` tail so the guard names no framework directory.
    """
    if not reference or Path(reference).is_absolute() or ".." in Path(reference).parts:
        return ""
    for candidate in sorted(workspace.glob(f"*/fragments/{reference}")):
        if candidate.is_file():
            return candidate.read_text(encoding="utf-8", errors="replace")
    return ""


def _bundle_text(contract_name: str, workspace: Path) -> str:
    directories = _bundle_directories(contract_name, workspace)
    context_path = _first_existing_file(directories, "context.md")
    if context_path is None:
        return ""
    context_text = context_path.read_text(encoding="utf-8", errors="replace")

    fragment_reference = ""
    node_yaml_path = _first_existing_file(directories, "node.yaml")
    if node_yaml_path is not None:
        try:
            bundle_data = yaml.safe_load(node_yaml_path.read_text(encoding="utf-8")) or {}
        except yaml.YAMLError:
            bundle_data = {}
        if isinstance(bundle_data, dict) and isinstance(bundle_data.get("fragment"), str):
            fragment_reference = bundle_data["fragment"]

    fragment_text = _fragment_text(fragment_reference, workspace)
    if fragment_text and _FRAGMENT_PLACEHOLDER in context_text:
        return context_text.replace(_FRAGMENT_PLACEHOLDER, fragment_text.strip(), 1)
    return context_text


def resolved_node_text(node: dict[str, Any], workspace: Path) -> str:
    """Whitespace-collapsed text a node states: inline fields plus its bundle's text.

    A ``prompt_file`` text takes the place of ``prompt``, so moving the same text
    between the two sources leaves the resolved text unchanged.
    """
    parts = [improver_inventory.prompt_file_text(node, workspace)]
    parts += [str(node.get(field) or "") for field in _INLINE_TEXT_FIELDS]
    contract_name = node.get("contract")
    if isinstance(contract_name, str) and contract_name:
        parts.append(_bundle_text(contract_name, workspace))
    return _normalize("\n".join(parts))


def _declares_output(node: dict[str, Any], workspace: Path) -> bool:
    outputs = node.get("outputs")
    if isinstance(outputs, dict) and outputs:
        return True
    contract_name = node.get("contract")
    if isinstance(contract_name, str) and contract_name:
        return bool(improver_inventory._contract_output_keys(contract_name, workspace))
    return False


def rule_bearing_nodes(pipeline_path: Path, workspace: Path) -> dict[str, str]:
    """Node id -> rule text, for every output-less agent node that states some text."""
    bearing: dict[str, str] = {}
    for node_id, node in _pipeline_nodes(pipeline_path).items():
        if node.get("type") != "agent" or _declares_output(node, workspace):
            continue
        rule_text = resolved_node_text(node, workspace)
        if rule_text:
            bearing[node_id] = rule_text
    return bearing


def rule_guard_violations(
    original_path: str | Path, variant_path: str | Path, workspace: str | Path
) -> list[dict[str, Any]]:
    """Every rule-bearing node of the original whose text no node of the variant carries."""
    workspace_path = Path(workspace)
    bearing = rule_bearing_nodes(Path(original_path), workspace_path)
    if not bearing:
        return []

    variant_texts = [
        resolved_node_text(node, workspace_path) for node in _pipeline_nodes(Path(variant_path)).values()
    ]
    return [
        {
            "rule": RULE_ID,
            "node": node_id,
            "detail": f"rule text of {node_id} not carried onto any node",
        }
        for node_id, rule_text in bearing.items()
        if not any(rule_text in variant_text for variant_text in variant_texts)
    ]


def violation_reason(violations: list[dict[str, Any]]) -> str:
    """The revert reason naming the rule and every node whose text was dropped."""
    nodes = ", ".join(sorted({violation["node"] for violation in violations}))
    return f"{RULE_ID} violated: rule text of {nodes} not carried onto the nodes it binds"


def _main(argv: list[str]) -> int:
    if len(argv) != 4:
        print("usage: improver_rule_guard.py <original.yaml> <variant.yaml> <workspace>", file=sys.stderr)
        return 2
    print(json.dumps(rule_guard_violations(argv[1], argv[2], argv[3]), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(_main(sys.argv))
