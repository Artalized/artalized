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

"""Prompt assembly, answer parsing and output persistence of a single-shot node.

REQ-FEATURE-004: the :class:`MessagesApiBackend` owns the whole turn of a
``single_shot`` node, so the code that builds its one user message, reads the
JSON answer back and stores each declared key lives beside it. The helpers the
runner shares with other nodes (``compose_agent_router_prompt``, ``resolve_node_bundle_text``, the output-key listing)
come from :mod:`node_support`, which sits below both the runner and the backends.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

from ..agent_mcp_segments import strip_fixed_segments
from ..models import PipelineNode, storage_key
from ..node_support import (
    NodeExecutionError,
    compose_agent_router_prompt,
    interpolated_input_blocks,
    output_key_lines,
    resolve_declared_output_schema,
    resolve_node_bundle_text,
)
from ..state import SQLiteStateStore, write_node_outputs
from .base import AgentInvocation, AgentRouterInvocation

# A single-shot node gets one user message and returns one answer, so its prompt
# carries no MCP directive and its outputs travel back as one JSON object.
_FENCED_JSON_ANSWER = re.compile(r"```json[ \t]*\n(?P<body>.*)\n```", re.DOTALL)


def _build_io_manifest(
    node: PipelineNode, workspace_root: Path, interpolated_inputs: dict[str, str] | None
) -> str | None:
    """Build the inputs and outputs sections of a single-shot agent prompt.

    The schema resolution and key listing are the runner's own
    (:mod:`node_support`); only the instruction differs, because the node has
    neither ``read_input`` nor ``write_output`` and asks for one JSON object instead.
    """
    input_keys = sorted(node.input_map)
    output_schema = resolve_declared_output_schema(node, workspace_root)
    sections: list[str] = []
    if input_keys:
        sections += ["## Inputs"]
        sections += interpolated_input_blocks(
            input_keys,
            interpolated_inputs,
            heading="###",
            empty_text="_(empty)_",
            conditions=node.input_conditions,
        )
    if output_schema:
        if sections:
            sections.append("")
        sections += [
            "## Outputs",
            "",
            (
                "Reply with exactly one JSON object that maps each key below to its value; "
                "an optional key may be omitted. Put nothing else in the reply:"
            ),
            "",
        ]
        sections += output_key_lines(output_schema)
    return "\n".join(sections) if sections else None


def build_agent_prompt(inv: AgentInvocation) -> str:
    """Build the one user message of a single-shot agent node (REQ-FEATURE-004).

    Composed from the node's own parts only: the pipeline context, the node
    bundle's own text, the interpolated inputs and requested outputs, the inline
    prompt and the additional context. It never names a slash command and never
    carries the MCP segments or a ``write_output``/``read_input`` directive.
    """
    node = inv.node
    parts: list[str] = []
    if inv.pipeline_config.pipeline_context:
        parts.append(inv.pipeline_config.pipeline_context)
    resolved_bundle = resolve_node_bundle_text(inv.workspace_root, node, inv.pipeline_config)
    if resolved_bundle is not None and resolved_bundle.text:
        parts.append(strip_fixed_segments(resolved_bundle.text).strip())
    manifest = _build_io_manifest(node, inv.workspace_root, inv.interpolated_inputs)
    if manifest:
        parts.append(manifest)
    if node.prompt:
        parts.append(node.prompt)
    if node.additional_context:
        parts.append(node.additional_context)
    return "\n\n".join(part for part in parts if part)


def build_single_shot_agent_router_prompt(
    inv: AgentRouterInvocation, resolved_inputs: dict[str, str] | None
) -> str:
    """Build the one user message of a single-shot agent_router node (REQ-FEATURE-004).

    Lays out :func:`node_support.compose_agent_router_prompt` with the pipeline context and
    the node's resolved inputs, which it has no ``read_input`` tool to fetch.
    """
    node = inv.node
    assert node.additional_context is not None
    return compose_agent_router_prompt(
        node.additional_context,
        inv.branch_keys,
        resolved_inputs=resolved_inputs,
        pipeline_context=inv.pipeline_config.pipeline_context,
    )


def parse_outputs(answer: str, node_id: str) -> dict[str, object]:
    """Return the JSON object a single-shot agent answered with.

    A bare object, or an object inside exactly one fenced ``json`` block, is
    accepted. Anything else fails the node: the answer is never repaired, so a
    malformed reply costs one call and not a retry. A ``null`` value is dropped,
    as ``write_output`` rejects one, so a required key carrying ``null`` reads as
    missing at node-exit validation.
    """
    text = answer.strip()
    fenced = _FENCED_JSON_ANSWER.fullmatch(text)
    body = fenced.group("body") if fenced else text
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError as exc:
        raise NodeExecutionError(
            f"node '{node_id}': the single-shot answer is not a JSON object: {exc}"
        ) from exc
    if not isinstance(parsed, dict):
        raise NodeExecutionError(
            f"node '{node_id}': the single-shot answer is a {type(parsed).__name__}, "
            f"not a JSON object"
        )
    return {key: value for key, value in parsed.items() if value is not None}


def persist_outputs(inv: AgentInvocation, outputs: dict[str, object]) -> None:
    """Persist a single-shot agent's outputs where ``write_output`` would put them.

    Delegates to :func:`state.write_node_outputs`, the layout the MCP tool also uses,
    so node-exit validation reads the rows unchanged.
    """
    if not outputs:
        return
    if inv.db_path is None:
        raise NodeExecutionError(
            f"node '{inv.node.id}': cannot persist single-shot outputs without a state database"
        )
    node_key = inv.mcp_node_id if inv.mcp_node_id is not None else storage_key(inv.node)
    write_node_outputs(
        SQLiteStateStore(Path(inv.db_path)), inv.effective_variable_scope, node_key, outputs
    )
