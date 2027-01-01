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

"""Node-execution primitives shared by the runner and the assistant backends.

Lives below both so a backend never imports the runner: the failure type, the usage
record, the agent_router-node prompt and branch-key parser, and the bundle-text reader.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from .binding import load_contract
from .contract import node_artifact
from .engine_settings import engine_setting_values
from .prompt_regions import SOURCE_BUNDLE, ResolvedText, resolve_text

if TYPE_CHECKING:
    from .models import PipelineConfig, PipelineNode
    from .output_schema import OutputField
    from .when_expr import WhenExpression


def resolve_declared_output_schema(
    node: "PipelineNode", workspace_root: Path
) -> "dict[str, OutputField]":
    """Return the output schema an agent node declares.

    A contract-based node's schema lives in its contract file; an inline-prompt node
    declares it on the node. The one rule the runner's I/O manifest, the single-shot
    prompt and the engine's exit-time validation all read.
    """
    if node.contract:
        return dict(load_contract(workspace_root, node.contract).output)
    return dict(node.output_schema)


def output_key_lines(output_schema: "dict[str, OutputField]") -> list[str]:
    """Return one ``- `key` (required|optional, type)`` line per declared output, sorted by key."""
    return [
        f"- `{key}` ({'required' if spec.required else 'optional'}, {spec.type})"
        for key, spec in sorted(output_schema.items(), key=lambda item: item[0])
    ]


class NodeExecutionError(Exception):
    """Raised when a pipeline node fails during execution."""


@dataclass(frozen=True)
class NodeUsage:
    """Per-node token usage, reported cost and served model (REQ-PIPELINE-076).

    Every field is ``None`` unless the AI tool actually reported it -- a
    missing figure must never be coerced to ``0`` (AC-005's "absent != zero"
    guarantee). A single small dataclass is threaded through the streaming
    and non-streaming capture paths rather than widening the already
    5-element :func:`_stream_agent_json` return tuple into six or seven raw
    scalar fields.
    """

    input_tokens: int | None = None
    output_tokens: int | None = None
    cache_creation_tokens: int | None = None
    cache_read_tokens: int | None = None
    thinking_tokens: int | None = None
    cost: float | None = None
    served_model: str | None = None
    # Cross-check fields only (OQ-002): the top-level `usage`/`total_cost_usd`
    # envelope fields, kept alongside the authoritative `modelUsage`-derived
    # totals above. Top-level figures exclude subagent spend and have been
    # observed zeroed on auth-error exits, so they are never used to derive
    # the fields above -- they exist purely for the ledger's cross-check
    # columns (`toplevel_*`).
    toplevel_input_tokens: int | None = None
    toplevel_output_tokens: int | None = None
    toplevel_cost: float | None = None

    def is_empty(self) -> bool:
        """Return ``True`` when every field is ``None`` (nothing observed)."""
        return all(
            value is None
            for value in (
                self.input_tokens,
                self.output_tokens,
                self.cache_creation_tokens,
                self.cache_read_tokens,
                self.thinking_tokens,
                self.cost,
                self.served_model,
                self.toplevel_input_tokens,
                self.toplevel_output_tokens,
                self.toplevel_cost,
            )
        )

    @property
    def usage_reported(self) -> bool:
        """``True`` unless nothing was ever observed (AC-002 absent-vs-zero).

        Mirrors :meth:`is_empty` under a name matching the ledger column so
        callers appending a row can read the flag directly off the usage
        object instead of re-deriving it.
        """
        return not self.is_empty()


def read_node_bundle_text(workspace_root: Path, skill: str) -> str | None:
    """Return the node bundle's ``context.md`` or ``None``.

    The bundle's own text only: the fixed MCP segments are composed around it
    by :func:`_load_node_bundle_context`, and a single-shot node omits them.
    """
    context_path = node_artifact(workspace_root, skill, "context.md")
    if context_path is None:
        return None
    content = context_path.read_text()
    return content or None


def run_setting_values(pipeline_config: "PipelineConfig") -> dict[str, str]:
    """The canonical text of each declared setting for this run (REQ-PIPELINE-141).

    The run's resolved settings; a declared setting the run holds no value for reads as
    its declared default. The one source a region or a substitution resolves from.
    """
    values = {
        key: declaration.value for key, declaration in pipeline_config.declared_config.items()
    }
    values.update({key: setting.value for key, setting in pipeline_config.resolved_config.items()})
    values.update(engine_setting_values(pipeline_config))
    return values


def resolve_instruction_text(
    text: str | None,
    pipeline_config: "PipelineConfig",
    source: str,
    expand: "Callable[[str], str] | None" = None,
) -> ResolvedText | None:
    """Resolve the regions and config sites of one instruction text (REQ-PIPELINE-143).

    ``None`` for an absent text. Pure over the run's resolved settings, so a retry, a
    resume and a nested pipeline resolve the same text for the same values. *expand*
    resolves the text's other ``${...}`` scopes once, after the config values are held back.
    """
    if text is None:
        return None
    return resolve_text(text, run_setting_values(pipeline_config), source, expand)


def resolve_node_bundle_text(
    workspace_root: Path, node: "PipelineNode", pipeline_config: "PipelineConfig"
) -> ResolvedText | None:
    """The node bundle's ``context.md`` with its regions and config sites resolved, or ``None`` without one."""
    if not node.skill:
        return None
    bundle_text = read_node_bundle_text(workspace_root, node.skill)
    return resolve_instruction_text(bundle_text, pipeline_config, SOURCE_BUNDLE)


def interpolated_input_blocks(
    input_keys: list[str],
    interpolated_inputs: dict[str, str] | None,
    *,
    heading: str,
    empty_text: str,
    conditions: Mapping[str, WhenExpression],
) -> list[str]:
    """Return one ``<heading> `key``` block per input key, carrying its resolved value.

    A block per key (rather than an inline ``- key: value`` line) keeps a multi-line
    value intact. A blank value renders as ``empty_text``. The runner's I/O manifest and
    the single-shot prompt both embed their interpolated inputs through this one layout.
    """
    lines: list[str] = []
    for key in input_keys:
        value = (interpolated_inputs or {}).get(key, "")
        lines += ["", f"{heading} `{key}`", "", value if value.strip() else empty_text]
        if key in conditions:
            lines += ["", held_condition_note(conditions[key])]
    return lines


def held_condition_note(condition: WhenExpression) -> str:
    """Say that an input's edge condition held, so its value is not read as a closed gate.

    A node runs only when every edge condition of its ``input:`` map holds (a
    false one suppresses the node), yet the delivered value can read as the
    opposite: a ``false`` non-interactive flag under ``when_...`` says the
    condition ``!= 'true'`` held.
    """
    return f"_This input carries the condition `{condition.raw}`. It held, which is why this node is running._"


def format_resolved_inputs(resolved_inputs: dict[str, str] | None) -> str:
    """Return an agent_router node's resolved inputs as ``name: value`` lines, empty when it has none."""
    if not resolved_inputs:
        return ""
    return "\n".join(f"{name}: {value}" for name, value in sorted(resolved_inputs.items()))


def build_agent_router_prompt(question: str, branch_keys: list[str]) -> str:
    """Build a structured prompt for the built-in conditional check workflow.

    The LLM must reply with exactly one of the valid branch keys and nothing
    else. The prompt is intentionally minimal to maximise reliability.

    Args:
        question: The ``additional_context`` declared on the agent_router node.
        branch_keys: Valid response values (branch names).

    Returns:
        Prompt string to pass as the ``-p`` argument to the AI tool.
    """
    options = ", ".join(f'"{k}"' for k in branch_keys)
    return (
        f"{question}\n\nReply with EXACTLY ONE of the following options and nothing else: {options}"
    )


def compose_agent_router_prompt(
    question: str,
    branch_keys: list[str],
    *,
    resolved_inputs: dict[str, str] | None = None,
    pipeline_context: str | None = None,
) -> str:
    """Lay out the user prompt of an agent_router node, the same for every backend.

    The pipeline context comes first, then the resolved inputs as ``name: value``
    lines, then the question with its branch options. A caller passes only what its
    turn needs: the inputs when the turn has no ``read_input`` tool, the context
    when the turn starts a new session.
    """
    parts = [pipeline_context or "", format_resolved_inputs(resolved_inputs)]
    parts.append(build_agent_router_prompt(question, branch_keys))
    return "\n\n".join(part for part in parts if part)


def parse_branch_key(output: str, valid_keys: list[str]) -> str:
    """Extract the first matching branch key from LLM output.

    Args:
        output: Raw stdout from the AI tool subprocess.
        valid_keys: Branch keys declared on the agent_router node.

    Returns:
        The first matching branch key found in ``output``.

    Raises:
        NodeExecutionError: If no valid branch key is found in the output.
    """
    stripped = output.strip()
    for key in valid_keys:
        if stripped == key:
            return key
    for key in valid_keys:
        if key in stripped:
            return key
    raise NodeExecutionError(
        f"Agent router node output did not contain a valid branch key. "
        f"Expected one of {valid_keys}, got: {stripped!r}"
    )
