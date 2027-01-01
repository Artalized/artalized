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

"""Structured offload edit applier for the pipeline improver (REQ-PLATFORM-063).

An offload keeps the agent node and moves one administration step out of it
into a new ``script`` node placed before or after the agent. ``apply_offload_edit``
validates the structured edit the propose agent reports, mutates the loaded
pipeline document in place and writes any script files next to the scratch YAML.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

_POSITIONS = ("before", "after")
_REFERENCE = re.compile(r"\$\{nodes\.([^.}]+)\.([^}]+)\}")


def _declared_names(node: dict[str, Any]) -> set[str] | None:
    """Output names a node declares inline; None when it declares none (resolved elsewhere)."""
    declared = node.get("outputs", node.get("output"))
    if declared is None:
        return None
    if isinstance(declared, dict):
        return set(declared)
    return {item if isinstance(item, str) else item.get("name") for item in declared}


def _references(value: Any) -> list[tuple[str, str]]:
    return _REFERENCE.findall(value) if isinstance(value, str) else []


def _require_reference(value: Any, node_id: str, declared: set[str] | None, context: str) -> None:
    refs = [name for source, name in _references(value) if source == node_id]
    if not refs:
        raise ValueError(f"{context} must reference ${{nodes.{node_id}.<output>}}, got {value!r}")
    if declared is not None and not all(name in declared for name in refs):
        raise ValueError(f"{context} references an undeclared output of {node_id!r}: {refs}")


def _write_script_files(files: dict[str, str], scratch_dir: Path) -> None:
    for relative, content in files.items():
        path = Path(relative)
        if path.is_absolute() or ".." in path.parts:
            raise ValueError(f"script_files path must be relative without '..': {relative!r}")
        target = scratch_dir / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")


def _validate(nodes: dict[str, Any], edit: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    agent_id = edit.get("agent_node")
    agent = nodes.get(agent_id)
    if not isinstance(agent, dict) or agent.get("type", "agent") != "agent":
        raise ValueError(f"offload agent_node {agent_id!r} is not an agent node of the pipeline")
    script_id = edit.get("script_node_id")
    if not script_id or script_id in nodes:
        raise ValueError(f"offload script_node_id {script_id!r} must be new and non-empty")
    script = edit.get("script_node")
    if not isinstance(script, dict) or script.get("type") != "script":
        raise ValueError("offload script_node must be a mapping with type: script")
    position = edit.get("position")
    if position not in _POSITIONS:
        raise ValueError(f"offload position must be one of {_POSITIONS}, got {position!r}")
    for target in (edit.get("rewire") or {}):
        if target not in nodes:
            raise ValueError(f"offload rewire names an unknown node: {target!r}")
    if position == "before":
        script_outputs = _declared_names(script) or set()
        agent_input = edit.get("agent_input") or {}
        if not agent_input:
            raise ValueError("offload before the agent needs agent_input wiring the script output")
        for key, value in agent_input.items():
            _require_reference(value, script_id, script_outputs, f"agent_input[{key!r}]")
    else:
        inputs = script.get("input")
        values = list(inputs.values()) if isinstance(inputs, dict) else [inputs]
        if not any(source == agent_id for value in values for source, _name in _references(value)):
            raise ValueError(f"offload after the agent: script input must reference ${{nodes.{agent_id}.<output>}}")
        for value in values:
            for source, name in _references(value):
                if source == agent_id:
                    _require_reference(value, agent_id, _declared_names(agent), "script input")
    return agent, script


def _insert_adjacent(nodes: dict[str, Any], agent_id: str, script_id: str, script: dict[str, Any], position: str) -> None:
    items = list(nodes.items())
    nodes.clear()
    for key, value in items:
        if key == agent_id and position == "before":
            nodes[script_id] = script
        nodes[key] = value
        if key == agent_id and position == "after":
            nodes[script_id] = script


def apply_offload_edit(doc: dict[str, Any], edit: dict[str, Any], scratch_dir: Path) -> list[str]:
    """Apply one offload edit to ``doc`` in place; return the touched node ids."""
    nodes = doc.get("pipeline", {}).get("nodes")
    if not isinstance(nodes, dict):
        raise ValueError("pipeline document has no nodes mapping")
    agent, script = _validate(nodes, edit)
    agent_id, script_id, position = edit["agent_node"], edit["script_node_id"], edit["position"]

    _insert_adjacent(nodes, agent_id, script_id, script, position)
    if position == "before":
        agent.setdefault("input", {}).update(edit["agent_input"])
    prompt_field = edit.get("agent_prompt_field")
    if prompt_field and edit.get("agent_prompt") is not None:
        agent[prompt_field] = edit["agent_prompt"]
    touched = [agent_id, script_id]
    for target, inputs in (edit.get("rewire") or {}).items():
        nodes[target].setdefault("input", {}).update(inputs)
        touched.append(target)
    _write_script_files(edit.get("script_files") or {}, scratch_dir)
    return touched
