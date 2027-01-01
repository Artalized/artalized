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
"""Per-turn interaction ledger captured from a Claude ``stream-json`` transcript.

REQ-PIPELINE-090 (AC-002, AC-006), REQ-PIPELINE-119. Each main-agent
``assistant`` message is one turn. The first turn answers the node prompt, a
turn following a ``human_input`` tool result answers a HITL reply (both
``human_prompt`` turns), and every other turn is a ``tool_round_trip`` labelled
by the tool whose result it follows.

The ``assistant`` events of a message carry the usage snapshot taken when the
message started, whose output figure is a placeholder. The message's final
figures arrive in a ``message_delta`` stream event (requested with
``--include-partial-messages``) and replace the snapshot. A message repeated as
several events (one per content block) is one turn.

A helper agent (sub-agent) dispatched through the Agent or Task tool emits
sidechain events carrying ``parent_tool_use_id``. Each of its messages is a turn
of its own, marked with the dispatching tool-use id, the sub-agent type and the
index of the main-agent turn that dispatched it, and is never folded into that
turn. The stream surfaces only some of a sub-agent's messages, with start
snapshots; :meth:`TurnLedger.finalize` rebuilds a sub-agent's turns from its
own transcript on disk, the one complete measured source.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

TURN_KIND_HUMAN_PROMPT = "human_prompt"
TURN_KIND_TOOL_ROUND_TRIP = "tool_round_trip"
PROMPT_SOURCE_NODE_PROMPT = "node_prompt"
PROMPT_SOURCE_HITL_REPLY = "hitl_reply"

_USAGE_FIELDS = (
    ("input_tokens", "input_tokens"),
    ("output_tokens", "output_tokens"),
    ("cache_write_tokens", "cache_creation_input_tokens"),
    ("cache_read_tokens", "cache_read_input_tokens"),
)


@dataclass
class NodeTurn:
    """One agent turn and its token usage.

    ``sub_agent_tool_use_id`` is ``None`` for a main-agent turn; for a
    sub-agent turn it is the dispatching tool-use id, with the sub-agent's type
    and the index of the main-agent turn that dispatched it alongside.
    """

    turn_index: int
    turn_kind: str
    prompt_source: str | None
    tool_name: str | None
    message_id: str | None = None
    input_tokens: int = 0
    output_tokens: int = 0
    cache_write_tokens: int = 0
    cache_read_tokens: int = 0
    sub_agent_tool_use_id: str | None = None
    sub_agent_type: str | None = None
    sub_agent_parent_turn_index: int | None = None


@dataclass
class _SubAgent:
    """The turns of one dispatched sub-agent."""

    tool_use_id: str
    agent_type: str | None
    agent_id: str | None
    parent_turn_index: int
    turns: list[NodeTurn] = field(default_factory=list)


def _token_count(usage: dict, key: str) -> int:
    value = usage.get(key)
    return value if isinstance(value, int) and not isinstance(value, bool) else 0


def sub_agent_marker(row) -> dict | None:
    """Return the wire marker of a ``node_run_turns`` row, ``None`` for a main-agent turn.

    A row read from a ledger created before the marker existed has no such
    column and reads as a main-agent turn.
    """
    if "sub_agent_tool_use_id" not in row.keys() or row["sub_agent_tool_use_id"] is None:
        return None
    return {
        "tool_use_id": row["sub_agent_tool_use_id"],
        "type": row["sub_agent_type"],
        "parent_turn_index": row["sub_agent_parent_turn_index"],
    }


def sidechain_transcript_locator(config_dir: Path) -> Callable[[str], Path | None]:
    """Return a lookup from a sub-agent id to its transcript under ``config_dir``.

    Claude Code keeps a sub-agent's complete transcript at
    ``<config_dir>/projects/<project>/<session>/subagents/agent-<id>.jsonl``.
    """

    def locate(agent_id: str) -> Path | None:
        matches = sorted(config_dir.glob(f"projects/*/*/subagents/agent-{agent_id}.jsonl"))
        return matches[0] if matches else None

    return locate


def _transcript_message_usages(path: Path) -> list[tuple[str, dict]]:
    """Return ``(message_id, final usage)`` per message of a transcript, in order.

    A transcript line is written per content block and repeats its message's
    usage; the final figure is the one the message's last line carries.
    """
    usages: dict[str, dict] = {}
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return []
    for line in lines:
        try:
            event = json.loads(line)
        except ValueError:
            continue
        message = event.get("message") if isinstance(event, dict) else None
        if not isinstance(message, dict) or event.get("type") != "assistant":
            continue
        message_id = message.get("id")
        usage = message.get("usage")
        if isinstance(message_id, str) and isinstance(usage, dict) and usage:
            usages[message_id] = usage
    return list(usages.items())


class TurnLedger:
    """Accumulates :class:`NodeTurn` records from stream-json events."""

    def __init__(self, is_human_input_tool=None) -> None:
        self._is_human_input_tool = is_human_input_tool or (lambda name: False)
        self.turns: list[NodeTurn] = []
        self._tool_names_by_id: dict[str, str] = {}
        # Describes the event that opened the next turn: (kind, source, tool).
        self._pending_origin: tuple[str, str | None, str | None] | None = None
        self._sub_agents: dict[str, _SubAgent] = {}
        self._sub_agent_info: dict[str, dict] = {}
        self._dispatch_turn_index: dict[str, int] = {}
        self._turns_by_message_id: dict[str, NodeTurn] = {}
        self._final_usage: dict[str, dict] = {}
        self._streaming_message_id: dict[str | None, str] = {}

    def observe(self, event: dict) -> None:
        """Fold one stream-json event into the ledger; unknown shapes are ignored."""
        event_type = event.get("type")
        if event_type == "assistant":
            self._observe_assistant(event)
        elif event_type == "user":
            self._observe_user(event)
        elif event_type == "stream_event":
            self._observe_stream_event(event)
        elif event_type == "system" and event.get("subtype") == "task_started":
            self._observe_task_started(event)

    def all_turns(self) -> list[NodeTurn]:
        """Return every turn to persist: main-agent turns, then each sub-agent's."""
        sub_agent_turns = [turn for sub in self._sub_agents.values() for turn in sub.turns]
        return [*self.turns, *sub_agent_turns]

    def total_usage(self) -> dict[str, int]:
        """Return each token field summed over :meth:`all_turns`, helper-agent turns included.

        The figures are the per-message ones the agent reported (the final ``message_delta``
        figures where the stream carried them), so the sum is what the agent had spent when
        its stream ended, whether or not it ever sent a terminal result.
        """
        turns = self.all_turns()
        return {
            attribute: sum(getattr(turn, attribute) for turn in turns)
            for attribute, _key in _USAGE_FIELDS
        }

    def finalize(self, locate_transcript: Callable[[str], Path | None]) -> list[str]:
        """Rebuild each sub-agent's turns from its own transcript where readable.

        Returns a description of every sub-agent whose transcript could not be
        read; its turns keep what the stream surfaced and nothing is
        apportioned to make them add up.
        """
        unresolved: list[str] = []
        for sub in self._sub_agents.values():
            usages = self._read_sub_agent_usages(sub, locate_transcript)
            if usages:
                sub.turns = [
                    self._sub_agent_turn(sub, index, message_id, usage)
                    for index, (message_id, usage) in enumerate(usages)
                ]
            else:
                unresolved.append(f"{sub.agent_type or 'sub-agent'} {sub.tool_use_id}")
        return unresolved

    def _read_sub_agent_usages(self, sub: _SubAgent, locate_transcript) -> list[tuple[str, dict]]:
        if sub.agent_id is None:
            return []
        path = locate_transcript(sub.agent_id)
        return _transcript_message_usages(path) if path is not None else []

    def _sub_agent_turn(
        self, sub: _SubAgent, turn_index: int, message_id: str | None, usage: dict
    ) -> NodeTurn:
        turn = NodeTurn(
            turn_index=turn_index,
            turn_kind=TURN_KIND_TOOL_ROUND_TRIP,
            prompt_source=None,
            tool_name=None,
            message_id=message_id,
            sub_agent_tool_use_id=sub.tool_use_id,
            sub_agent_type=sub.agent_type,
            sub_agent_parent_turn_index=sub.parent_turn_index,
        )
        self._replace_usage(turn, usage)
        return turn

    def _observe_task_started(self, event: dict) -> None:
        tool_use_id = event.get("tool_use_id")
        if isinstance(tool_use_id, str):
            self._sub_agent_info[tool_use_id] = event

    def _observe_stream_event(self, event: dict) -> None:
        inner = event.get("event")
        if not isinstance(inner, dict):
            return
        parent = event.get("parent_tool_use_id") or None
        inner_type = inner.get("type")
        if inner_type == "message_start":
            message = inner.get("message")
            message_id = message.get("id") if isinstance(message, dict) else None
            if isinstance(message_id, str):
                self._streaming_message_id[parent] = message_id
        elif inner_type == "message_delta":
            usage = inner.get("usage")
            message_id = self._streaming_message_id.get(parent)
            if message_id is not None and isinstance(usage, dict) and usage:
                self._final_usage[message_id] = usage
                turn = self._turns_by_message_id.get(message_id)
                if turn is not None:
                    self._merge_usage(turn, usage)

    def _observe_assistant(self, event: dict) -> None:
        message = event.get("message")
        if not isinstance(message, dict):
            return
        usage = message.get("usage")
        usage = usage if isinstance(usage, dict) else {}
        message_id = message.get("id") if isinstance(message.get("id"), str) else None
        parent = event.get("parent_tool_use_id")
        if parent:
            self._observe_sub_agent_message(parent, message_id, usage)
            return
        self._record_tool_uses(message.get("content"))
        current = self.turns[-1] if self.turns else None
        if current is not None and message_id is not None and current.message_id == message_id:
            # One assistant message streamed as several events repeats its usage.
            self._apply_snapshot(current, message_id, usage)
        elif usage:
            turn = self._open_turn(message_id)
            self._apply_snapshot(turn, message_id, usage)
        self._record_dispatch_turn(message.get("content"))

    def _observe_sub_agent_message(
        self, parent_tool_use_id: str, message_id: str | None, usage: dict
    ) -> None:
        if not usage:
            return
        sub = self._sub_agents.get(parent_tool_use_id)
        if sub is None:
            info = self._sub_agent_info.get(parent_tool_use_id, {})
            task_id = info.get("task_id")
            agent_type = info.get("subagent_type") or info.get("description")
            sub = _SubAgent(
                tool_use_id=parent_tool_use_id,
                agent_type=agent_type if isinstance(agent_type, str) else None,
                agent_id=task_id if isinstance(task_id, str) else None,
                parent_turn_index=self._dispatch_turn_index.get(
                    parent_tool_use_id, max(len(self.turns) - 1, 0)
                ),
            )
            self._sub_agents[parent_tool_use_id] = sub
        existing = sub.turns[-1] if sub.turns else None
        if existing is not None and message_id is not None and existing.message_id == message_id:
            self._apply_snapshot(existing, message_id, usage)
            return
        turn = self._sub_agent_turn(sub, len(sub.turns), message_id, {})
        sub.turns.append(turn)
        self._apply_snapshot(turn, message_id, usage)

    def _apply_snapshot(self, turn: NodeTurn, message_id: str | None, usage: dict) -> None:
        """Record a message's usage snapshot unless its final figures are already known."""
        final = self._final_usage.get(message_id) if message_id is not None else None
        if message_id is not None:
            self._turns_by_message_id[message_id] = turn
        self._replace_usage(turn, usage)
        if final is not None:
            self._merge_usage(turn, final)

    def _open_turn(self, message_id: str | None) -> NodeTurn:
        if self._pending_origin is not None:
            kind, source, tool = self._pending_origin
        elif not self.turns:
            kind, source, tool = TURN_KIND_HUMAN_PROMPT, PROMPT_SOURCE_NODE_PROMPT, None
        else:
            kind, source, tool = TURN_KIND_TOOL_ROUND_TRIP, None, None
        self._pending_origin = None
        turn = NodeTurn(
            turn_index=len(self.turns),
            turn_kind=kind,
            prompt_source=source,
            tool_name=tool,
            message_id=message_id,
        )
        self.turns.append(turn)
        return turn

    def _record_tool_uses(self, content: object) -> None:
        if not isinstance(content, list):
            return
        for block in content:
            if isinstance(block, dict) and block.get("type") == "tool_use":
                tool_id = block.get("id")
                name = block.get("name")
                if isinstance(tool_id, str) and isinstance(name, str):
                    self._tool_names_by_id[tool_id] = name

    def _record_dispatch_turn(self, content: object) -> None:
        """Remember which main-agent turn issued each tool use, for sub-agent marking."""
        if not isinstance(content, list) or not self.turns:
            return
        for block in content:
            tool_id = block.get("id") if isinstance(block, dict) else None
            if (
                isinstance(block, dict)
                and block.get("type") == "tool_use"
                and isinstance(tool_id, str)
            ):
                self._dispatch_turn_index[tool_id] = self.turns[-1].turn_index

    def _observe_user(self, event: dict) -> None:
        if event.get("parent_tool_use_id"):
            return
        message = event.get("message")
        content = message.get("content") if isinstance(message, dict) else None
        if not isinstance(content, list):
            return
        for block in content:
            if not isinstance(block, dict) or block.get("type") != "tool_result":
                continue
            name = self._tool_names_by_id.get(block.get("tool_use_id"))
            if name is None:
                continue
            if self._is_human_input_tool(name):
                self._pending_origin = (
                    TURN_KIND_HUMAN_PROMPT,
                    PROMPT_SOURCE_HITL_REPLY,
                    None,
                )
            else:
                self._pending_origin = (TURN_KIND_TOOL_ROUND_TRIP, None, name)

    @staticmethod
    def _replace_usage(turn: NodeTurn, usage: dict) -> None:
        if not usage:
            return
        for attribute, key in _USAGE_FIELDS:
            setattr(turn, attribute, _token_count(usage, key))

    @staticmethod
    def _merge_usage(turn: NodeTurn, usage: dict) -> None:
        """Overwrite only the figures ``usage`` actually reports."""
        for attribute, key in _USAGE_FIELDS:
            if key in usage:
                setattr(turn, attribute, _token_count(usage, key))
