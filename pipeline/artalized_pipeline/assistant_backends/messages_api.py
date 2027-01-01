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

"""Built-in Messages API backend for ``single_shot`` nodes (REQ-FEATURE-004).

A single-shot node turns a short input into a short output, so it needs none of
a Claude Code session's preamble. This backend sends the node's own prompt as
one user message through the official Anthropic SDK and reads the answer back.

The API key is resolved from the server's environment only and lives inside the
engine process: it is never granted to a node, never read from a workspace and
never written to output, errors or logs. The backend is deliberately *not*
registered under an ``ai_tool`` name; it is reached only through per-node
routing (``single_shot_routing``), so a binding can never select it for a whole pipeline.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from typing import TYPE_CHECKING

from ..node_support import NodeExecutionError, NodeUsage, parse_branch_key
from . import single_shot
from .base import (
    AgentInvocation,
    AgentRouterInvocation,
    InProcessBackend,
    TurnRequest,
    TurnResult,
    TurnSink,
)

if TYPE_CHECKING:
    import anthropic

DEDICATED_KEY_ENV_VAR = "ARTALIZED_MESSAGES_API_KEY"
SHARED_KEY_ENV_VAR = "ANTHROPIC_API_KEY"

# A short answer is the point of a single-shot node, but the ceiling must not
# truncate a legitimate JSON object of several fields.
DEFAULT_MAX_TOKENS = 8192


def resolve_messages_api_key(environ: Mapping[str, str] | None = None) -> str | None:
    """Return the single-shot API key from the server environment, or ``None``.

    ``ARTALIZED_MESSAGES_API_KEY`` wins, else ``ANTHROPIC_API_KEY`` when it is
    already set. An empty value counts as unset. No workspace file is ever read.
    """
    source = os.environ if environ is None else environ
    resolved: str | None = None
    for variable in (DEDICATED_KEY_ENV_VAR, SHARED_KEY_ENV_VAR):
        value = source.get(variable, "").strip()
        if value:
            resolved = value
            break
    return resolved


def build_client(api_key: str) -> anthropic.Anthropic:
    """Build the SDK client; tests replace this seam to inject a mock HTTP transport."""
    # Imported here so the SDK loads only when a node is actually routed to the
    # Messages API, not for every consumer of the backends package.
    import anthropic

    return anthropic.Anthropic(api_key=api_key)


def _answer_text(response: anthropic.types.Message) -> str:
    return "".join(block.text for block in response.content if block.type == "text")


def _usage_from_response(response: anthropic.types.Message) -> NodeUsage:
    usage = response.usage
    return NodeUsage(
        input_tokens=usage.input_tokens,
        output_tokens=usage.output_tokens,
        cache_creation_tokens=usage.cache_creation_input_tokens,
        cache_read_tokens=usage.cache_read_input_tokens,
        served_model=response.model,
    )


class MessagesApiBackend(InProcessBackend):
    """Serve one single-shot node turn with one Messages API call."""

    name = "messages-api"

    def __init__(self, api_key: str) -> None:
        """Hold the credential the router resolved once from the server environment."""
        if not api_key:
            raise ValueError("the Messages API backend needs a non-empty API key")
        self.__api_key = api_key

    def run_turn(self, request: TurnRequest, sink: TurnSink) -> TurnResult:
        if not request.model_id:
            raise NodeExecutionError(
                f"node '{request.node_id}': no model resolved for the Messages API call"
            )
        import anthropic

        try:
            response = build_client(self.__api_key).messages.create(
                model=request.model_id,
                max_tokens=DEFAULT_MAX_TOKENS,
                messages=[{"role": "user", "content": request.prompt}],
            )
        except anthropic.APIError as exc:
            raise NodeExecutionError(
                f"node '{request.node_id}': Messages API call failed: {exc.message}"
            ) from exc
        answer = _answer_text(response)
        sink.emit_chunk("stdout", answer)
        sink.record_usage(_usage_from_response(response))
        return TurnResult(output=answer)

    def run_agent_node(self, inv: AgentInvocation) -> tuple[str, str | None]:
        """Ask for the declared outputs as one JSON object and persist each key."""
        result = self._turn(inv, single_shot.build_agent_prompt(inv))
        outputs = single_shot.parse_outputs(result.output, inv.node.id)
        single_shot.persist_outputs(inv, outputs)
        return result.output, None

    def run_agent_router_node(self, inv: AgentRouterInvocation) -> str:
        """Ask for one branch key; the node's resolved inputs ride in the prompt."""
        result = self._turn(
            inv, single_shot.build_single_shot_agent_router_prompt(inv, inv.resolved_inputs)
        )
        return parse_branch_key(result.output, inv.branch_keys)
