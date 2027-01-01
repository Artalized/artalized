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
"""Offered-context report for one agent invocation attempt.

REQ-PLATFORM-062 (AC-001). `node_run_turns` carries what an agent used; this
module carries what it was offered: built-in tools, MCP servers and their
tools, loaded instruction files and the size of the turn-0 prefix. ``None``
always means "unknown", never "empty", so an assistant that reports nothing is
distinguishable from one that was offered nothing.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, replace
from pathlib import Path

import yaml

from .invocation_evidence import InvocationEvidence

SOURCE_CLAUDE_CODE_INIT = "claude_code.init"
SOURCE_UNREPORTED = "unreported"
PREFIX_DERIVATION = "turn0.input+cache_write+cache_read"
_MCP_PREFIX = "mcp__"

_CHARS_PER_TOKEN_ESTIMATE = 4
DERIVATION_ESTIMATE = "estimated:chars/4"
DERIVATION_TOTAL = "measured:" + PREFIX_DERIVATION
DERIVATION_BEST_EFFORT_SUFFIX = ";best_effort"
DERIVATION_NONE_LOADED = "exact:none_loaded"
DERIVATION_REPORTED_EMPTY = "reported_empty"
DERIVATION_RESIDUAL_BASE = "residual:total_minus_components"
DERIVATION_RESIDUAL_UNATTRIBUTED = "residual:assistant_base+unknown_components"
DERIVATION_MCP_UNKNOWN = "unknown:schemas_not_reported_by_backend"

# Agents and commands whose descriptions are part of the assistant's own
# built-in tool schema, so they are not separate listing text the engine can size.
_BUILTIN_LISTED_NAMES = frozenset(
    {
        "general-purpose",
        "Explore",
        "Plan",
        "statusline-setup",
        "claude-code-guide",
        "compact",
        "context",
        "cost",
        "init",
        "review",
        "security-review",
        "clear",
        "help",
    }
)

_COMPONENT_KEYS = ("mcp_tool_schemas", "instruction_files", "listings", "node_prompt")


@dataclass(frozen=True)
class OfferedContext:
    """What one agent invocation attempt was offered."""

    builtin_tools: list[str] | None = None
    mcp_servers: list[dict] | None = None
    instruction_files: list[str] | None = None
    instruction_files_best_effort: bool = False
    prefix_tokens: int | None = None
    prefix_derivation: dict[str, str] | str | None = None
    prefix_assistant_base_tokens: int | None = None
    prefix_mcp_tool_schema_tokens: int | None = None
    prefix_instruction_file_tokens: int | None = None
    prefix_instruction_sources: list[dict] | None = None
    prefix_listing_tokens: int | None = None
    prefix_node_prompt_tokens: int | None = None
    prefix_unattributed_tokens: int | None = None
    listed_skills: list[str] | None = None
    listed_agents: list[str] | None = None
    listed_commands: list[str] | None = None
    source: str = SOURCE_UNREPORTED


def _mcp_server_of(tool_name: str) -> str | None:
    if not tool_name.startswith(_MCP_PREFIX):
        return None
    server, separator, _tool = tool_name[len(_MCP_PREFIX) :].partition("__")
    return server if separator and server else None


def offered_context_from_init(event: object) -> OfferedContext | None:
    """Parse a Claude Code stream-json ``system``/``init`` event.

    Returns ``None`` for any other or malformed event.
    """
    if not isinstance(event, dict):
        return None
    if event.get("type") != "system" or event.get("subtype") != "init":
        return None
    tools = event.get("tools")
    if not isinstance(tools, list):
        return None
    builtin_tools: list[str] = []
    tools_by_server: dict[str, list[str]] = {}
    for tool in tools:
        if not isinstance(tool, str):
            continue
        server = _mcp_server_of(tool)
        if server is None:
            builtin_tools.append(tool)
        else:
            tools_by_server.setdefault(server, []).append(tool)
    servers: list[dict] = []
    reported = event.get("mcp_servers")
    seen: set[str] = set()
    for entry in reported if isinstance(reported, list) else []:
        if not isinstance(entry, dict) or not isinstance(entry.get("name"), str):
            continue
        name = entry["name"]
        seen.add(name)
        servers.append(
            {"name": name, "status": entry.get("status"), "tools": tools_by_server.get(name, [])}
        )
    for name, server_tools in tools_by_server.items():
        if name not in seen:
            servers.append({"name": name, "status": None, "tools": server_tools})
    return OfferedContext(
        builtin_tools=builtin_tools,
        mcp_servers=servers,
        listed_skills=_string_list(event.get("skills")),
        listed_agents=_string_list(event.get("agents")),
        listed_commands=_string_list(event.get("slash_commands")),
        source=SOURCE_CLAUDE_CODE_INIT,
    )


def _string_list(value: object) -> list[str] | None:
    """Return the string entries of a reported list; ``None`` when not reported as a list."""
    return [item for item in value if isinstance(item, str)] if isinstance(value, list) else None


def estimate_tokens(text: str) -> int:
    """Estimate the token count of ``text`` as ``ceil(chars / 4)``.

    This is an estimate, not a tokenizer count: no Claude tokenizer ships with
    the engine, so figures derived from it must carry ``DERIVATION_ESTIMATE``.
    """
    return math.ceil(len(text) / _CHARS_PER_TOKEN_ESTIMATE)


def prefix_from_turns(turns: list) -> tuple[int | None, str | None]:
    """Measure the main agent's turn-0 prefix as ``(tokens, derivation)``; ``(None, None)`` without turns.

    Sub-agent turns (REQ-PIPELINE-119) are the sub-agent's own context, never the node's prefix.
    """
    main_agent_turns = [turn for turn in turns if turn.sub_agent_tool_use_id is None]
    if not main_agent_turns:
        return None, None
    first = main_agent_turns[0]
    if first.turn_kind != "human_prompt" or first.prompt_source != "node_prompt":
        return None, None
    total = first.input_tokens + first.cache_write_tokens + first.cache_read_tokens
    return total, PREFIX_DERIVATION


def discover_instruction_files(
    *, isolate: bool, exec_cwd: Path | None, injected: tuple[str, ...] = ()
) -> tuple[list[str], bool]:
    """Return ``(files, best_effort)`` of instruction files the assistant loads.

    ``isolated`` loads none beyond engine-injected files (exact). ``ambient``
    discovers what the tool would load from the working directory and the home
    directory; that discovery is best-effort.
    """
    files = list(injected)
    if isolate:
        return files, False
    candidates: list[Path] = []
    if exec_cwd is not None:
        candidates.append(exec_cwd / "CLAUDE.md")
        candidates.append(exec_cwd / "CLAUDE.local.md")
        rules_dir = exec_cwd / ".claude" / "rules"
        if rules_dir.is_dir():
            candidates.extend(sorted(rules_dir.glob("*.md")))
    candidates.append(Path.home() / ".claude" / "CLAUDE.md")
    files.extend(str(path) for path in candidates if path.is_file())
    return files, True


def _read_text(path: Path) -> str | None:
    try:
        return path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None


def _definition_listing_text(name: str, path: Path) -> str | None:
    """Return ``name + description`` from a skill/agent/command file's frontmatter."""
    content = _read_text(path)
    if content is None or not content.startswith("---"):
        return None
    parts = content.split("---", 2)
    if len(parts) < 3:
        return None
    try:
        frontmatter = yaml.safe_load(parts[1])
    except yaml.YAMLError:
        return None
    description = frontmatter.get("description") if isinstance(frontmatter, dict) else None
    return name + str(description) if description is not None else None


def _definition_candidates(kind: str, name: str, exec_cwd: Path | None) -> list[Path]:
    relative = {
        "skill": Path("skills") / name / "SKILL.md",
        "agent": Path("agents") / f"{name}.md",
        "command": Path("commands") / f"{name}.md",
    }[kind]
    roots = [Path.home() / ".claude"]
    if exec_cwd is not None:
        roots.insert(0, exec_cwd / ".claude")
    return [root / relative for root in roots]


def _listing_component(reported: OfferedContext, exec_cwd: Path | None) -> tuple[int | None, str]:
    """Estimate the skill/agent/command listing text; ``(None, unknown:...)`` when unsizable."""
    groups = (
        ("skill", reported.listed_skills),
        ("agent", reported.listed_agents),
        ("command", reported.listed_commands),
    )
    if any(names is None for _kind, names in groups):
        return None, "unknown:not_reported"
    if all(not names for _kind, names in groups):
        return 0, DERIVATION_REPORTED_EMPTY
    total = 0
    for kind, names in groups:
        for name in names or []:
            if name in _BUILTIN_LISTED_NAMES:
                continue
            listing = None
            for candidate in _definition_candidates(kind, name, exec_cwd):
                listing = _definition_listing_text(name, candidate)
                if listing is not None:
                    break
            if listing is None:
                return None, "unknown:unresolved_listing"
            total += estimate_tokens(listing)
    return total, DERIVATION_ESTIMATE


def _instruction_component(
    files: list[str], best_effort: bool, injected_text: str | None, isolate: bool
) -> tuple[int | None, str]:
    """Estimate the instruction-file text the assistant loads."""
    if isolate and not injected_text and not files:
        return 0, DERIVATION_NONE_LOADED
    total = estimate_tokens(injected_text) if injected_text else 0
    for file_name in files:
        content = _read_text(Path(file_name))
        if content is None:
            return None, "unknown:unreadable_instruction_file"
        total += estimate_tokens(content)
    label = DERIVATION_ESTIMATE + (DERIVATION_BEST_EFFORT_SUFFIX if best_effort else "")
    return total, label


def _residual_components(
    total: int | None, components: dict[str, int | None], resumed: bool
) -> tuple[tuple[int | None, str], tuple[int | None, str]]:
    """Return ``(assistant_base, unattributed)`` as ``(figure, label)`` pairs."""
    unknown_label = "unknown:needs_all_components"
    if total is None:
        unknown_label = "unknown:no_turn0"
    elif resumed:
        unknown_label = "unknown:resumed_session_history_in_total"
    if total is None or resumed:
        return (None, unknown_label), (None, unknown_label)
    known_sum = sum(figure for figure in components.values() if figure is not None)
    unattributed = total - known_sum
    if unattributed < 0:
        return (None, "unknown:negative_residual"), (None, "unknown:negative_residual")
    unattributed_pair = (unattributed, DERIVATION_RESIDUAL_UNATTRIBUTED)
    if any(figure is None for figure in components.values()):
        return (None, unknown_label), unattributed_pair
    return (unattributed, DERIVATION_RESIDUAL_BASE), unattributed_pair


def complete_offered_context(
    reported: OfferedContext | None,
    *,
    turns: list,
    evidence: InvocationEvidence | None,
) -> OfferedContext:
    """Merge the backend report with engine-known files and the prefix composition.

    Each prefix component carries its own derivation label; a component that
    cannot be obtained is ``None`` with an ``unknown:...`` label, never 0.
    """
    base = reported if reported is not None else OfferedContext()
    isolate = evidence.isolate if evidence is not None else False
    exec_cwd = evidence.exec_cwd if evidence is not None else None
    files, best_effort = discover_instruction_files(isolate=isolate, exec_cwd=exec_cwd)
    total, _measured = prefix_from_turns(turns)
    derivation = {"total": DERIVATION_TOTAL if total is not None else "unknown:no_turn0"}

    if evidence is None:
        no_evidence: tuple[int | None, str] = (None, "unknown:no_evidence")
        prompt_pair = instruction_pair = listing_pair = no_evidence
    else:
        prompt_pair = (
            (estimate_tokens(evidence.node_prompt), DERIVATION_ESTIMATE)
            if evidence.node_prompt
            else (None, "unknown:no_prompt")
        )
        instruction_pair = _instruction_component(
            files, best_effort, evidence.instructions_text, isolate
        )
        listing_pair = _listing_component(base, exec_cwd)
    instruction_sources = None
    if evidence is not None and evidence.instruction_sources:
        # The per-source figures partition the injected text, so they replace the
        # component's estimate and sum to it exactly.
        instruction_sources = [dict(entry) for entry in evidence.instruction_sources]
        instruction_pair = (
            sum(entry["tokens"] for entry in instruction_sources),
            DERIVATION_ESTIMATE,
        )
    pairs: dict[str, tuple[int | None, str]] = {
        "mcp_tool_schemas": (None, DERIVATION_MCP_UNKNOWN),
        "instruction_files": instruction_pair,
        "listings": listing_pair,
        "node_prompt": prompt_pair,
    }
    resumed = evidence is not None and evidence.resumed_session_id is not None
    base_pair, unattributed_pair = _residual_components(
        total, {key: pairs[key][0] for key in _COMPONENT_KEYS}, resumed
    )
    pairs["assistant_base"] = base_pair
    pairs["unattributed"] = unattributed_pair
    derivation.update({key: label for key, (_figure, label) in pairs.items()})
    return replace(
        base,
        instruction_files=files,
        instruction_files_best_effort=best_effort,
        prefix_tokens=total,
        prefix_derivation=derivation,
        prefix_assistant_base_tokens=pairs["assistant_base"][0],
        prefix_mcp_tool_schema_tokens=pairs["mcp_tool_schemas"][0],
        prefix_instruction_file_tokens=pairs["instruction_files"][0],
        prefix_instruction_sources=instruction_sources,
        prefix_listing_tokens=pairs["listings"][0],
        prefix_node_prompt_tokens=pairs["node_prompt"][0],
        prefix_unattributed_tokens=pairs["unattributed"][0],
    )
