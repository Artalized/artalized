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

"""Claude Code assistant backend: every concern specific to the ``claude`` CLI.

Runner-owned services (sandboxed launch, MCP config, chunk and usage
persistence) are reached through ``_runner.<name>`` attribute lookups at call
time so tests that monkeypatch them on ``artalized_pipeline.runner`` still
intercept.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from ..agent_context import (
    FILE_SOURCE_KIND,
    OPTIONAL_SOURCE_KIND,
    PRESET_SOURCE_KIND,
    build_source_report,
    join_sections,
    render_context_sections,
    resolve_agent_context_files,
    resolve_mcp_servers,
)
from ..contract import parse_node_reference
from ..ended_agent_calls import (
    end_cause_of_exit_without_result,
    forget_live_agent_call,
    register_live_agent_call,
)
from ..engine_config import load_sandbox_settings
from ..failure_diagnostic import ASSISTANT_LOGIN_MISSING_MARKER
from ..host_claude_session import (
    CLAUDE_CODE_OAUTH_TOKEN_ENV_VAR,
    CLAUDE_CONFIG_DIR_ENV_VAR,
    CLAUDE_HOME_CONFIG_DIRNAME,
    CLAUDE_OAUTH_CREDENTIALS_FILENAME,
    HostSessionLockUnavailableError,
    HostSessionNotRenewableError,
    describe_lock_unavailable,
    describe_not_renewable,
    ensure_host_session_fresh,
    host_claude_config_dir,
    host_credentials_path,
    keeping_session_copy_current,
    uses_dedicated_token,
    write_session_copy_without_refresh_token,
)
from ..identity import IdentityStore
from ..invocation_evidence import InvocationEvidence, node_prompt_of, secret_values
from ..invocation_transcript import redact
from ..model_mapping import resolve_model, served_model_mismatch_warning
from ..models import (
    AgentEnvironment,
    CacheTtl,
    ContextMode,
    PipelineConfig,
    PipelineNode,
    effective_agent_context_origin,
    effective_context_sources,
    effective_instruction_files,
    effective_mcp_servers,
    effective_optional_instruction_files,
    effective_tools,
    storage_key,
)
from ..node_support import (
    NodeExecutionError,
    NodeUsage,
    compose_agent_router_prompt,
    parse_branch_key,
    resolve_node_bundle_text,
)
from ..node_turns import TurnLedger, sidechain_transcript_locator
from ..offered_context import (
    OfferedContext,
    complete_offered_context,
    offered_context_from_init,
)
from ..replay_snapshot import capture_parts, capture_session_transcript
from ..repository_binding import (
    granted_directories,
    node_reach_scope,
    node_repository_access,
    owner_link_directories,
)
from ..sandbox import (
    SandboxPolicy,
    _terminate_process_group,
    end_started_processes,
    exit_code_of,
)
from ..step_writable_file import replace_file
from ..stream import OutputChunk, StreamRegistry
from .base import (
    AgentInvocation,
    AgentRouterInvocation,
    AssistantBackend,
    BackendCapabilities,
)
from .registry import set_execution_fallback


class _LazyRunner:
    """Resolves ``runner`` attributes at call time (runner imports this module)."""

    def __getattr__(self, name: str):
        from .. import runner

        return getattr(runner, name)


_runner: Any = _LazyRunner()

# Longest part of an agent's own error text a node failure quotes.
_REPORTED_ERROR_MAX_CHARACTERS = 500


# Standard directive injected into the prompt of `interactive: true` agent
# nodes (REQ-PIPELINE-048). Behavioral guidance only: the engine's
# `human_input` tool is callable on the first turn because the spawn loads it
# up front (REQ-PIPELINE-115, `build_mcp_config` `always_load_tools`), so the
# directive no longer names it for discovery (REQ-PIPELINE-061's exact-id
# advertisement is removed).
_INTERACTIVE_AGENT_DIRECTIVE = (
    "This node is interactive. When you need information or a decision from "
    "the human operator, ask them with the engine's human-input tool, giving "
    "your question (optionally with type/choices); the call pauses the "
    "pipeline until the human replies and returns their answer. You may ask "
    "multiple times during this run. Continue your work after each answer."
)


# Permission rule pre-allowing every tool served by the engine's own MCP
# server (the ``artalized`` key written by `_runner.build_mcp_config`). Claude Code's
# ``-p`` (print) mode denies un-allowed MCP tools without any interactive
# approval prompt, and Artalized ships no permission UI, so the framework
# must grant its own engine-shipped tools when building the CLI invocation
# (bug-008). The server-level rule ``mcp__<server>`` matches every tool the
# server advertises (write_output, read_input, signal_confidence,
# write_feedback_item, write_draft, and human_input in interactive mode),
# so future engine tools are covered without an enumeration that could
# drift from the server's tool list.
_ENGINE_MCP_ALLOWED_TOOLS = "mcp__artalized"


# Claude Code flags that stop a node session from loading anything ambient:
# no user/project/local settings (which also carry CLAUDE.md, CLAUDE.local.md,
# rules, plugins and their MCP servers) and no MCP server beyond the engine's
# own `--mcp-config`. `--bare` would be stricter still but refuses OAuth auth.
# Public so tools/measure_agent_session_prefix.py measures exactly what the engine passes.
CLAUDE_ISOLATION_FLAGS = ("--setting-sources", "", "--strict-mcp-config")

# The Claude Code auto-memory index loads from the user's per-project memory
# directory, which `--setting-sources ""` does not cover. An isolated node
# gets no index unless a future node-level opt-in declares one (REQ-EXTENSION-096).
# Public so tools/measure_agent_session_prefix.py measures exactly what the engine passes.
CLAUDE_AUTO_MEMORY_DISABLE_VARIABLE = "CLAUDE_CODE_DISABLE_AUTO_MEMORY"

# The skills bundled with Claude Code itself are listed to every session that
# offers the Skill tool, and `--setting-sources ""` does not drop them
# (REQ-PIPELINE-110 measured 17 still listed). An isolated node runs the work
# its prompt declares, never a bundled skill, so it gets none of them.
CLAUDE_BUNDLED_SKILLS_DISABLE_VARIABLE = "CLAUDE_CODE_DISABLE_BUNDLED_SKILLS"

CLAUDE_ISOLATION_ENV = {
    CLAUDE_AUTO_MEMORY_DISABLE_VARIABLE: "1",
    CLAUDE_BUNDLED_SKILLS_DISABLE_VARIABLE: "1",
}

# The CLI tools that write files; a read-only directory grant denies each of them.
_FILE_EDITING_TOOLS = ("Write", "Edit", "NotebookEdit")


def _allowed_tools(tools: "tuple[str, ...] | None", mcp_servers: "tuple[str, ...]" = ()) -> str:
    """Return ``--allowedTools``: the engine's MCP tools, declared built-in tools and servers.

    Declared tools and MCP servers (REQ-PIPELINE-085) are pre-allowed so the
    node's permission comes from its own contract, never from whatever the
    workspace's settings happen to allow. A server-level ``mcp__<name>`` rule
    covers every tool that server advertises, like the engine's own rule.
    """
    server_rules = tuple(f"mcp__{name}" for name in mcp_servers)
    return ",".join((_ENGINE_MCP_ALLOWED_TOOLS, *(tools or ()), *server_rules))


def _read_only_directory_flags(read_only_directories: "tuple[Path, ...]") -> list[str]:
    """Return the flags that let a session read ``read_only_directories`` and nothing more.

    ``--add-dir`` is what makes the CLI's own permission layer treat a directory
    outside the workspace as readable; without it an isolated session is refused
    a read there even when the OS-level sandbox would allow it. It also widens
    the directory for every *editing* tool the node declares, so each directory
    is paired with deny rules for the file-editing tools. The sandbox's read-only
    bind is what enforces the grant at the kernel; these rules keep the CLI layer
    consistent with it, and keep the grant read-only when the sandbox is disabled.
    """
    flags: list[str] = []
    deny_rules: list[str] = []
    for directory in read_only_directories:
        flags += ["--add-dir", str(directory)]
        # A leading `//` is the CLI's spelling of an absolute filesystem path.
        deny_rules += [f"{tool}(/{directory}/**)" for tool in _FILE_EDITING_TOOLS]
    if deny_rules:
        flags += ["--disallowedTools", ",".join(deny_rules)]
    return flags


def _granted_directory_flags(granted_dirs: "tuple[Path, ...]") -> list[str]:
    """Return the flags that let a session read and edit ``granted_dirs`` (REQ-PIPELINE-153).

    A granted repository is the node's to change, so it gets ``--add-dir`` alone: no
    edit-deny rules, unlike :func:`_read_only_directory_flags`. The sandbox's writable bind
    is what confines the grant at the kernel.
    """
    flags: list[str] = []
    for directory in granted_dirs:
        flags += ["--add-dir", str(directory)]
    return flags


# File name, inside a node invocation's private tmp dir, of the declared
# instruction files' content handed to ``--append-system-prompt-file``.
_INSTRUCTION_FILES_PROMPT_FILENAME = "instruction-files.md"


@dataclass(frozen=True)
class _AgentContext:
    """What an isolated invocation loads back in (REQ-PIPELINE-085)."""

    mcp_servers: "dict[str, dict]" = field(default_factory=dict)
    instructions: str | None = None
    source_report: "tuple[dict, ...]" = ()

    def write_instructions(self, tmp_path: Path) -> Path | None:
        """Write the instruction content into ``tmp_path``; ``None`` when none is declared."""
        if self.instructions is None:
            return None
        prompt_path = tmp_path / _INSTRUCTION_FILES_PROMPT_FILENAME
        prompt_path.write_text(self.instructions, encoding="utf-8")
        return prompt_path


def _origin_level(origin: dict[str, dict[str, object]], field_name: str) -> str | None:
    """The level an agent-context field's effective value came from, or ``None`` when unset."""
    level = origin.get(field_name, {}).get("level")
    return level if isinstance(level, str) else None


def _resolve_agent_context(
    pipeline_config: PipelineConfig,
    node: PipelineNode,
    workspace_root: Path,
    supports_session_control: bool,
) -> _AgentContext:
    """Resolve the node's effective MCP servers and instruction content for one invocation.

    Empty outside an isolated pipeline on a session-control backend: startup
    validation refuses the declarations everywhere else. Instruction files
    are read fresh on every invocation, so an edit between runs takes effect.
    """
    if (
        not supports_session_control
        or pipeline_config.agent_environment != AgentEnvironment.ISOLATED
    ):
        return _AgentContext()
    declared_servers = effective_mcp_servers(pipeline_config, node) or ()
    declared_presets = effective_context_sources(pipeline_config, node) or ()
    declared_files = effective_instruction_files(pipeline_config, node) or ()
    declared_optional = effective_optional_instruction_files(pipeline_config, node) or ()
    instructions = None
    source_report: tuple[dict, ...] = ()
    if declared_presets or declared_files or declared_optional:
        resolved = resolve_agent_context_files(
            declared_presets,
            declared_files,
            node_reach_scope(workspace_root, node_repository_access(pipeline_config, node)),
            optional_entries=declared_optional,
        )
        sections = render_context_sections(resolved, workspace_root)
        origin = effective_agent_context_origin(pipeline_config, node)
        levels = {
            PRESET_SOURCE_KIND: _origin_level(origin, "context_sources"),
            FILE_SOURCE_KIND: _origin_level(origin, "instruction_files"),
            OPTIONAL_SOURCE_KIND: _origin_level(origin, "optional_instruction_files"),
        }
        source_report = build_source_report(resolved, sections, levels)
        instructions = join_sections(sections) if sections else None
    return _AgentContext(
        mcp_servers=resolve_mcp_servers(declared_servers, workspace_root)
        if declared_servers
        else {},
        instructions=instructions,
        source_report=source_report,
    )


def _isolation_requested(pipeline_config: PipelineConfig, supports_session_control: bool) -> bool:
    """Return whether an invocation under ``pipeline_config`` must carry the isolation flags.

    REQ-PIPELINE-117: isolation is the default, so an undeclared environment on
    a stand-in tool without session control (scripted, claude-compatible
    fallback) requests nothing -- it loads nothing ambient anyway. An explicit
    ``agent_environment: isolated`` is always requested, so a tool that cannot
    isolate still refuses it.
    """
    if pipeline_config.agent_environment != AgentEnvironment.ISOLATED:
        return False
    return pipeline_config.agent_environment_declared or supports_session_control


def _isolation_env(isolate: bool) -> dict[str, str]:
    """Return the environment an isolated invocation carries; empty when ``isolate`` is false."""
    return dict(CLAUDE_ISOLATION_ENV) if isolate else {}


def _session_control_flags(
    *, ai_tool: str, supports_session_control: bool, isolate: bool, tools: "tuple[str, ...] | None"
) -> list[str]:
    """Return the flags that bound what an AI-tool session loads and may use.

    Raises:
        NodeExecutionError: If isolation or a declared tool set is requested for
            an AI tool whose CLI has no equivalent flags -- running it with its
            full ambient context instead would silently break the pipeline's
            declared contract.
    """
    if (isolate or tools is not None) and not supports_session_control:
        raise NodeExecutionError(
            f"AI tool '{ai_tool}' does not support 'agent_environment: isolated' or a "
            f"declared 'tools:' set; only 'claude' does"
        )
    flags: list[str] = []
    if isolate:
        flags += list(CLAUDE_ISOLATION_FLAGS)
    if tools is not None:
        flags += ["--tools", ",".join(tools)]
    return flags


def _session_continuation_flags(
    context: ContextMode, predecessor_session_id: str | None
) -> list[str]:
    """Return the flags that continue (``shared``) or copy (``fork``) an earlier session."""
    if context not in _runner._SESSION_CONTINUING_MODES or not predecessor_session_id:
        return []
    flags = ["--resume", predecessor_session_id]
    if context == ContextMode.FORK:
        flags.append("--fork-session")
    return flags


def _build_llm_command(
    ai_tool: str,
    skill: str | None,
    model_id: str | None,
    context: ContextMode,
    additional_context: str | None,
    predecessor_session_id: str | None,
    mcp_config_path: Path,
    pipeline_context: str | None = None,
    interactive: bool = False,
    inline_prompt: str | None = None,
    node_bundle_context: str | None = None,
    io_manifest: str | None = None,
    output_format: str | None = None,
    isolate: bool = False,
    tools: "tuple[str, ...] | None" = None,
    *,
    supports_session_control: bool = True,
    mcp_servers: "tuple[str, ...]" = (),
    instructions_path: Path | None = None,
    read_only_directories: "tuple[Path, ...]" = (),
    granted_dirs: "tuple[Path, ...]" = (),
) -> list[str]:
    """Build the Claude Code CLI command list for an LLM-invoking node.

    The command always pre-allows the engine-shipped ``artalized`` MCP
    server's tools via ``--allowedTools`` (see
    :data:`_ENGINE_MCP_ALLOWED_TOOLS`): the CLI's print mode has no
    interactive approval prompt and Artalized has no permission UI, so
    engine-tool permission is the framework's responsibility (bug-008).

    Args:
        ai_tool: The CLI tool name (e.g. ``"claude"``).
        skill: Skill name to invoke (e.g. ``"example.review"``), or
            ``None`` for agent_router nodes using the built-in check.
        model_id: Resolved versioned model ID, or ``None`` to use the tool default.
        context: ``fresh`` starts a new session; ``shared`` continues the
            predecessor's session via ``--resume``.
        additional_context: Extra instructions injected into the session.
        predecessor_session_id: Session ID from the predecessor node, used
            when ``context == shared``.
        mcp_config_path: Path to the MCP config JSON file.
        pipeline_context: Pipeline-level context (REQ-PIPELINE-011) prepended
            to the prompt when starting a new session. Ignored when resuming
            a predecessor session — the resumed session already contains it.
        interactive: When ``True``, appends the standard ``human_input``
            directive to the prompt so the agent reliably opens a dialogue
            with the human operator (REQ-PIPELINE-048). Non-interactive
            prompts are unchanged.
        inline_prompt: Resolved inline prompt string for inline-prompt agent
            nodes (REQ-PIPELINE-036). When set, the prompt string is appended
            to the built command as additional instructions. Compatible with
            ``skill`` — when both are provided, the skill slash command is
            emitted first and ``inline_prompt`` follows as additional context.
        node_bundle_context: Content of the node bundle's ``context.md``, when
            present. Replaces the ``/{slash_name}`` prefix so the AI tool
            receives the context as direct instructions rather than an
            unrecognised slash command.
        io_manifest: Generated static I/O manifest (REQ-PIPELINE-064), when
            the node declares any input or output keys. Injected immediately
            after ``node_bundle_context`` (or its ``/{slash_name}`` fallback)
            and ahead of every per-invocation prompt part below, so it stays
            static-content-adjacent and byte-identical across runs.
        output_format: The wire format requested from the tool. ``None``
            leaves the tool default (plain text); ``"json"`` appends
            ``--output-format json`` (a single envelope); ``"stream-json"``
            appends ``--output-format stream-json --verbose`` so the tool emits
            one JSON event per reasoning / tool-call step (REQ-PIPELINE-058).
            Every agent invocation asks for ``"stream-json"`` so one parser
            records turns, offered context and usage whether or not the
            binding forwards live text.
        mcp_servers: Names of the declared MCP servers merged into this
            invocation's ``--mcp-config`` (REQ-PIPELINE-085); each is
            pre-allowed alongside the engine's own server.
        instructions_path: File holding the declared instruction files'
            content (REQ-PIPELINE-085), appended to the system prompt. An
            isolated session discovers no instruction file of its own, so this
            is the only way one reaches it; the system prompt travels with
            every request, so a resumed session carries it too.
        read_only_directories: Directories outside the workspace the session may
            read, never write (:func:`_read_only_directory_flags`) -- an agent
            node's own pack root. Empty for a workspace-local node, which adds
            no flag at all.
        granted_dirs: Repository directories the node is granted to read and
            write (REQ-PIPELINE-153), handed over with ``--add-dir`` only.

    Returns:
        Command and arguments as a list of strings.
    """
    # Pre-allow the engine's own MCP tools: in -p mode un-allowed MCP tools
    # are denied with no approval prompt, and there is no permission UI in
    # Artalized, so tool permission for engine-shipped tools is handled
    # entirely by the framework here (bug-008).
    cmd = [
        ai_tool,
        "--mcp-config",
        str(mcp_config_path),
        "--allowedTools",
        _allowed_tools(tools, mcp_servers),
    ]
    cmd += _session_control_flags(
        ai_tool=ai_tool,
        supports_session_control=supports_session_control,
        isolate=isolate,
        tools=tools,
    )
    cmd += _read_only_directory_flags(read_only_directories)
    cmd += _granted_directory_flags(granted_dirs)
    if instructions_path is not None:
        cmd += ["--append-system-prompt-file", str(instructions_path)]

    if output_format == "stream-json":
        # Claude Code requires --verbose alongside stream-json for -p (print) mode.
        # --include-partial-messages adds the `message_delta` events that carry
        # each message's final usage; its `assistant` events carry only the
        # message-start snapshot (REQ-PIPELINE-119).
        cmd += ["--output-format", "stream-json", "--verbose", "--include-partial-messages"]
    elif output_format == "json":
        cmd += ["--output-format", "json"]

    if model_id:
        cmd += ["--model", model_id]

    cmd += _session_continuation_flags(context, predecessor_session_id)

    prompt_parts: list[str] = []
    if pipeline_context and _runner._is_new_session(context, predecessor_session_id):
        prompt_parts.append(pipeline_context)
    if node_bundle_context:
        prompt_parts.append(node_bundle_context)
    elif skill:
        _, slash_name = parse_node_reference(skill)
        prompt_parts.append(f"/{slash_name}")
    if io_manifest:
        prompt_parts.append(io_manifest)
    if inline_prompt:
        # Inline-prompt node: append the resolved inline string as additional
        # instructions. When a skill is also set, the slash command is emitted
        # first so the workflow pack loads, then the inline prompt follows as
        # per-invocation additional context (amended AC-001).
        prompt_parts.append(inline_prompt)
    if additional_context:
        prompt_parts.append(additional_context)
    if interactive:
        prompt_parts.append(_INTERACTIVE_AGENT_DIRECTIVE)

    if prompt_parts:
        cmd += ["-p", "\n\n".join(prompt_parts)]

    return cmd


def _is_human_input_tool(name: object) -> bool:
    """Return ``True`` for the interactive-agent ``human_input`` MCP tool.

    In stream-json the tool surfaces under its fully-qualified MCP name
    (e.g. ``mcp__artalized_human_input``), so a substring match is used rather
    than an exact comparison. This tool drives a structured HITL dialog that is
    surfaced through a parallel prompt/reply channel, so its ``tool_use`` /
    ``tool_result`` blocks are suppressed from the flat output stream to avoid
    double-rendering the same turn (bug-010).
    """
    return isinstance(name, str) and "human_input" in name


def _parse_usage_block(usage: object) -> NodeUsage:
    """Parse a Claude Code ``usage`` dict into a :class:`NodeUsage`.

    Tolerant like :func:`_render_stream_json_event`: a missing or malformed
    ``usage`` shape yields an all-``None`` :class:`NodeUsage` rather than
    raising, so a partial or future event shape never breaks a run.
    """
    if not isinstance(usage, dict):
        return NodeUsage()

    def _as_int(value: object) -> int | None:
        return value if isinstance(value, int) else None

    thinking_tokens = None
    details = usage.get("output_tokens_details")
    if isinstance(details, dict):
        thinking_tokens = _as_int(details.get("thinking_tokens"))

    return NodeUsage(
        input_tokens=_as_int(usage.get("input_tokens")),
        output_tokens=_as_int(usage.get("output_tokens")),
        cache_creation_tokens=_as_int(usage.get("cache_creation_input_tokens")),
        cache_read_tokens=_as_int(usage.get("cache_read_input_tokens")),
        thinking_tokens=thinking_tokens,
    )


def _parse_model_usage_block(block: dict) -> NodeUsage:
    """Parse one ``modelUsage[<model>]`` entry's *camelCase* usage block.

    ``modelUsage`` entries use a different key casing from the sibling
    top-level ``usage`` field: ``inputTokens``/``outputTokens``/
    ``cacheReadInputTokens``/``cacheCreationInputTokens``/``thinkingTokens``
    rather than ``usage``'s ``input_tokens``/``output_tokens``/
    ``cache_read_input_tokens``/``cache_creation_input_tokens``/
    ``output_tokens_details.thinking_tokens``. Feeding a ``modelUsage`` block
    through :func:`_parse_usage_block` (which reads the snake_case shape)
    silently returns all-``None`` token fields -- only ``costUSD`` (read
    separately by the caller) and the model name (the dict key) survive,
    which is exactly the previously-observed bug: cost and served model
    populated while every token column stayed NULL.
    """

    def _as_int(value: object) -> int | None:
        return value if isinstance(value, int) else None

    return NodeUsage(
        input_tokens=_as_int(block.get("inputTokens")),
        output_tokens=_as_int(block.get("outputTokens")),
        cache_creation_tokens=_as_int(block.get("cacheCreationInputTokens")),
        cache_read_tokens=_as_int(block.get("cacheReadInputTokens")),
        thinking_tokens=_as_int(block.get("thinkingTokens")),
    )


def _parse_model_usage_dict(model_usage: object, main_model: str | None = None) -> NodeUsage:
    """Sum a Claude Code ``modelUsage`` dict (per served model) into one usage.

    ``main_model`` is the model the node's own session was started on, read
    from the stream's ``system`` init event. It names the single ``served_model``
    when ``modelUsage`` lists it, because a dispatched sub-agent that runs on
    another tier (for example a commit hand-off on the haiku tier) adds its own
    entry and must not be recorded as the model the node was served.

    ``modelUsage`` maps each served model name (main agent and any subagents
    invoked during the turn) to its own usage block, and is the only
    complete figure -- the sibling top-level ``usage`` field is scoped to the
    main agent alone and silently excludes subagent spend (OQ-002). A
    missing or malformed ``modelUsage`` yields an all-``None`` result, same
    as :func:`_parse_usage_block`, so a tool that never emits this field
    (or an older CLI version) falls back cleanly to the top-level figure.
    """
    if not isinstance(model_usage, dict) or not model_usage:
        return NodeUsage()
    total = NodeUsage()
    total_cost: float | None = None
    served_models: list[str] = []
    for model_name, block in model_usage.items():
        if not isinstance(block, dict):
            continue
        parsed = _parse_model_usage_block(block)
        # Cost is summed directly across models rather than folded through
        # `_runner._accumulate_usage` (whose `cost` field is last-value-wins for the
        # single-event streaming path) -- each model's own reported cost is
        # additive spend, not a running total to overwrite.
        cost = block.get("costUSD")
        if isinstance(cost, (int, float)):
            total_cost = cost if total_cost is None else total_cost + cost
        total = _runner._accumulate_usage(total, parsed)
        if isinstance(model_name, str) and model_name:
            served_models.append(model_name)
    total = replace(total, cost=total_cost)
    if main_model is not None and main_model in served_models:
        total = replace(total, served_model=main_model)
    elif served_models:
        # Without a known main session model, last-model-wins for the single
        # `served_model` column -- matches `_runner._accumulate_usage`'s
        # convention elsewhere in this module.
        total = replace(total, served_model=served_models[-1])
    return total


def _resolve_node_usage(usage_event: dict, main_model: str | None = None) -> NodeUsage:
    """Resolve one terminal ``result``/completion event into a single :class:`NodeUsage`.

    ``modelUsage`` (summed across every served model, including subagents) is
    authoritative for the token/cost fields; the sibling top-level ``usage``
    fields are parsed too but kept only as the ledger's ``toplevel_*``
    cross-check columns (OQ-002), never blended into the authoritative
    totals. When ``modelUsage`` is absent (older tool versions, or a plain
    top-level-only envelope) the top-level figures are promoted to the
    authoritative fields instead, so usage is never dropped outright.
    """
    model_usage_total = _parse_model_usage_dict(usage_event.get("modelUsage"), main_model)
    toplevel = _parse_usage_block(usage_event.get("usage"))
    toplevel_cost = _extract_reported_cost(usage_event)
    served_model = _extract_served_model(usage_event)

    if not model_usage_total.is_empty():
        authoritative = replace(
            model_usage_total,
            served_model=model_usage_total.served_model or served_model,
        )
    else:
        authoritative = replace(
            toplevel,
            cost=toplevel_cost,
            served_model=served_model,
        )

    return replace(
        authoritative,
        toplevel_input_tokens=toplevel.input_tokens,
        toplevel_output_tokens=toplevel.output_tokens,
        toplevel_cost=toplevel_cost,
    )


def _extract_reported_cost(event: dict) -> float | None:
    """Return the AI tool's own reported cost, verbatim -- no recomputation.

    ``total_cost_usd`` is the current Claude Code field name; ``cost_usd`` is
    an older fallback some tool versions still emit.
    """
    cost = event.get("total_cost_usd", event.get("cost_usd"))
    return cost if isinstance(cost, (int, float)) else None


def _extract_served_model(event: dict) -> str | None:
    """Extract the served model name from an ``assistant`` or ``system`` event."""
    message = event.get("message")
    if isinstance(message, dict):
        model = message.get("model")
        if isinstance(model, str) and model:
            return model
    model = event.get("model")
    if isinstance(model, str) and model:
        return model
    return None


def _render_stream_json_event(
    event: dict, human_input_tool_ids: set[str] | None = None
) -> list[tuple[str, str]]:
    """Render one Claude ``--output-format stream-json`` event as typed chunks.

    The stream-json format emits one JSON object per line. Only the events
    that carry human-readable reasoning or tool activity are rendered; control
    events (``system``/``init``) yield an empty list so they are not shown as
    output chunks. The renderer is deliberately tolerant: unknown shapes yield
    ``[]`` rather than raising, so a partial or future event never breaks the
    stream.

    Each returned element is a ``(kind, text)`` pair, one per content block, in
    order. ``kind`` is one of ``"thinking"``, ``"text"``, ``"tool"``, or
    ``"result"`` so the caller can wire-tag the chunk (thinking is prefixed with
    :data:`_THINKING_CHUNK_PREFIX` so the UI renders it as a distinct segment)
    and keep only answer text in the structured final result.

    ``human_input_tool_ids`` is an optional mutable set threaded across the
    events of a single run so a ``human_input`` ``tool_use`` (recorded here) and
    its later matching ``tool_result`` are both suppressed — that turn is already
    rendered by the parallel HITL dialog channel (bug-010).

    Recognised shapes (Claude Code stream-json):
      - ``{"type": "assistant", "message": {"content": [{"type": "thinking",
        "thinking": ...}, {"type": "text", ...},
        {"type": "tool_use", "name": ..., "input": ...}]}}``
      - ``{"type": "user", "message": {"content": [{"type": "tool_result",
        "tool_use_id": ..., "content": ...}]}}``
      - ``{"type": "result", "result": "<final text>"}`` (final structured result)
    """
    event_type = event.get("type")
    if event_type in ("assistant", "user"):
        message = event.get("message") or {}
        content = message.get("content")
        if isinstance(content, str):
            return [("text", content)] if content else []
        if not isinstance(content, list):
            return []
        rendered: list[tuple[str, str]] = []
        for block in content:
            if not isinstance(block, dict):
                continue
            block_type = block.get("type")
            if block_type == "text":
                text = block.get("text")
                if isinstance(text, str) and text:
                    rendered.append(("text", text))
            elif block_type == "thinking":
                thinking = block.get("thinking")
                if isinstance(thinking, str) and thinking:
                    rendered.append(("thinking", thinking))
            elif block_type == "tool_use":
                name = block.get("name", "tool")
                if _is_human_input_tool(name):
                    tool_id = block.get("id")
                    if human_input_tool_ids is not None and isinstance(tool_id, str):
                        human_input_tool_ids.add(tool_id)
                    continue
                tool_input = block.get("input")
                summary = f"[tool] {name}"
                if tool_input is not None:
                    summary += f" {json.dumps(tool_input, default=str)}"
                rendered.append(("tool", summary))
            elif block_type == "tool_result":
                tool_use_id = block.get("tool_use_id")
                if (
                    human_input_tool_ids is not None
                    and isinstance(tool_use_id, str)
                    and tool_use_id in human_input_tool_ids
                ):
                    continue
                result_content = block.get("content")
                summary = "[tool result]"
                if isinstance(result_content, str) and result_content:
                    summary += f" {result_content}"
                elif result_content is not None:
                    summary += f" {json.dumps(result_content, default=str)}"
                rendered.append(("tool", summary))
        return rendered
    if event_type == "result":
        result = event.get("result")
        if isinstance(result, str) and result:
            return [("result", result)]
        return []
    return []


_KEPT_STREAM_EVENT_TYPES = frozenset({"message_start", "message_delta", "message_stop"})


def _is_per_token_stream_event(event: dict) -> bool:
    """Return True for a partial-message delta that adds no evidence to the transcript.

    ``--include-partial-messages`` emits one ``stream_event`` per few tokens;
    only the message boundary events, which carry each message's final usage,
    are kept in the stored stdout (REQ-PIPELINE-119).
    """
    if event.get("type") != "stream_event":
        return False
    inner = event.get("event")
    return not (isinstance(inner, dict) and inner.get("type") in _KEPT_STREAM_EVENT_TYPES)


def _claude_config_dir(policy: SandboxPolicy) -> Path:
    """Return the config directory the CLI keeps its session transcripts in.

    ``CLAUDE_CONFIG_DIR`` when the policy sets it, else the CLI's own default
    under its ``HOME`` -- never the workspace.
    """
    configured = policy.env.get(_CLAUDE_CONFIG_DIR_ENV_VAR)
    return Path(configured) if configured else Path(policy.home_dir) / CLAUDE_HOME_CONFIG_DIRNAME


def _resumed_session_of(cmd: "list[str]") -> str | None:
    """Return the session id a command resumes (the token after ``--resume``), if any."""
    resumed: str | None = None
    if "--resume" in cmd:
        position = cmd.index("--resume")
        resumed = cmd[position + 1] if position + 1 < len(cmd) else None
    return resumed


def _capture_invocation_snapshot(
    db_path: "Path | None",
    node_run_id: "str | None",
    cmd: "list[str]",
    policy: SandboxPolicy,
    secrets: "tuple[str, ...]" = (),
) -> None:
    """Record the replay snapshot's prompt and node-start session transcript (REQ-PIPELINE-108).

    Called just before the AI tool is spawned, so a resumed or forked session's
    JSONL is copied as it stands before the invocation touches it. The prompt is
    redacted like the invocation transcript, so a secret-bound input never rests
    in the snapshot. Best-effort: a failure never fails the node.
    """
    if db_path is None or node_run_id is None:
        return
    try:
        prompt = node_prompt_of(cmd)
        resumed_session_id = _resumed_session_of(cmd)
        capture_parts(
            db_path,
            node_run_id,
            {
                "rendered_prompt": redact(prompt, secrets) if prompt is not None else None,
                "session_transcript": (
                    capture_session_transcript(_claude_config_dir(policy), resumed_session_id)
                    if resumed_session_id
                    else None
                ),
            },
        )
    except Exception as error:  # best-effort capture must never fail the node
        print(f"warning: replay snapshot not captured: {error}", file=sys.stderr)


def _extract_stream_json_session_id(event: dict) -> str | None:
    """Extract the session id from a stream-json ``system``/``init`` event."""
    if event.get("type") == "system" and event.get("subtype") == "init":
        session_id = event.get("session_id")
        if isinstance(session_id, str) and session_id.strip():
            return session_id.strip()
    session_id = event.get("session_id")
    if isinstance(session_id, str) and session_id.strip():
        return session_id.strip()
    return None


async def _stream_agent_json(
    cmd: list[str],
    *,
    policy: SandboxPolicy,
    run_id: "str | None",
    node_run_id: "str | None",
    registry: StreamRegistry | None,
    chunk_sink: "_runner._ChunkSink | None",
    workspace_root: Path,
    db_path: "Path | None" = None,
    node_id: "str | None" = None,
    invocation_kind: str = "agent_node",
    isolate: bool = False,
    exec_cwd: "Path | None" = None,
    forward_live: bool = True,
    instructions_text: "str | None" = None,
    instruction_sources: "tuple[dict, ...]" = (),
    resumed_session_id: "str | None" = None,
    interpolated_inputs: "dict[str, str] | None" = None,
    missing_outputs_probe: "Callable[[], list[str]] | None" = None,
) -> tuple[int, str, str, str | None, "str | None", "NodeUsage | None"]:
    """Run an agent (``--output-format stream-json``) and parse events.

    Every agent invocation runs through this one parser, whether or not the
    binding streams: ``forward_live`` only decides whether rendered stdout
    chunks are emitted to ``registry`` and persisted through ``chunk_sink``.
    Turns, offered context and usage are recorded either way.

    Each stdout line is a JSON event. Human-readable reasoning / tool-call
    text is rendered per event, emitted to ``registry`` for the live websocket
    path, and persisted through ``chunk_sink`` for post-run replay. Reasoning
    (``thinking``) blocks are wire-tagged so the UI renders them distinctly, and
    the ``human_input`` HITL dialog's tool blocks are suppressed (that turn is
    surfaced through the parallel prompt/reply channel — bug-010). The final
    structured result (from the ``result`` event, else the concatenated
    assistant answer text — never reasoning) is returned separately so
    ``node_runs.output`` stays the final result unchanged (AC-006). stderr is
    streamed verbatim.

    Args:
        policy: Confinement policy carrying the agent's explicit network and
            credential grants. Extended thinking is enabled by injecting
            ``MAX_THINKING_TOKENS`` into its environment (see
            :func:`_execute_ai_tool`).
        workspace_root: Root of the target workspace, forwarded to
            :func:`_runner._sandbox_enforced` (REQ-SECURITY-006).
        db_path: State DB path used to detect that the node run is parked on a
            ``human_input`` call, so an interactive agent is never terminated
            for time the human owns.
        forward_live: When ``False`` rendered stdout chunks are neither emitted
            nor persisted (a binding that does not stream); stderr lines are
            still forwarded to an attached registry.
        instructions_text: Text of the instruction file appended to the system
            prompt, kept in the returned evidence (the file itself is deleted
            with the node's temp dir).
        instruction_sources: Per-source attribution of that text (REQ-PIPELINE-124).
        resumed_session_id: Session this invocation resumed, or ``None``.
        interpolated_inputs: Resolved node inputs; values of secret-bound keys
            are recorded in the evidence so later stages can redact them.
        missing_outputs_probe: Returns the required declared outputs the node has not
            written. Consulted only when the engine ends a stalled process (see
            below); absent means no output is required.

    Stall handling (REQ-PIPELINE-121): a process that has emitted its terminal
    ``result`` event and has not exited within
    :func:`_runner.agent_stall_grace_seconds` is ended by the engine. The invocation
    then counts as a clean exit when every required output was written before the
    stall, and raises a :class:`NodeExecutionError` naming the stall when one
    is missing.

    Returns:
        Tuple of (returncode, raw_stdout, stderr_text, session_id, final_result,
        usage). ``final_result`` is ``None`` when no stdout line was a JSON
        object (a tool that ignored the format flag), so the caller falls back
        to the raw stdout. ``usage`` is a :class:`NodeUsage` (or ``None`` if nothing was
        ever observed) reflecting the terminal ``result`` event's own totals
        when present, else the accumulation of every ``assistant`` message's
        usage seen along the way (AC-004).

    Raises:
        SandboxLimitExceeded: If the agent exceeds its wall-clock or its memory limit.
    """
    _capture_invocation_snapshot(
        db_path, node_run_id, cmd, policy, secret_values(interpolated_inputs)
    )
    proc = await _runner.spawn_extension(
        cmd,
        policy,
        enforced=_runner._sandbox_enforced(workspace_root),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    if proc.pid is not None:
        _runner._record_node_run_pid(db_path, node_run_id, proc.pid)
    # A registry can only carry chunks addressed to a persisted node run.
    live_registry = registry if run_id is not None and node_run_id is not None else None
    live_stdout_registry = live_registry if forward_live else None
    live_stdout_sink = chunk_sink if forward_live else None

    raw_stdout: list[str] = []
    stderr_chunks: list[str] = []
    assistant_text: list[str] = []
    human_input_tool_ids: set[str] = set()
    turn_ledger = TurnLedger(_is_human_input_tool)
    reported_offered_context: OfferedContext | None = None
    final_result: str | None = None
    session_id: str | None = None
    usage_acc = NodeUsage()
    session_model: str | None = None
    final_usage: NodeUsage | None = None
    last_usage_write = 0.0
    is_error_result = False
    saw_json_event = False
    saw_result_event = False
    result_seen_at: float | None = None
    stall_grace = _runner.agent_stall_grace_seconds()
    stall_terminated = False
    ended_call_recorded = False

    async def _read_stdout() -> None:
        nonlocal final_result, session_id, usage_acc, final_usage, session_model
        nonlocal last_usage_write, is_error_result, reported_offered_context
        nonlocal saw_json_event, result_seen_at, saw_result_event
        while True:
            line = await proc.stdout.readline()
            if not line:
                break
            decoded = line.decode(errors="replace")
            stripped = decoded.strip()
            if not stripped:
                raw_stdout.append(decoded)
                continue
            try:
                event = json.loads(stripped)
            except (json.JSONDecodeError, ValueError):
                raw_stdout.append(decoded)
                # Tolerate non-JSON / partial lines: surface them verbatim so
                # nothing is silently dropped (edge case).
                if forward_live:
                    _runner._emit_and_persist(
                        stripped, live_stdout_registry, live_stdout_sink, run_id, node_run_id
                    )
                continue
            if not isinstance(event, dict):
                raw_stdout.append(decoded)
                continue
            if not _is_per_token_stream_event(event):
                raw_stdout.append(decoded)
            # A stream-json event names its type; a bare JSON document printed
            # by a tool that ignored the format flag is plain output.
            saw_json_event = saw_json_event or isinstance(event.get("type"), str)
            if session_id is None:
                session_id = _extract_stream_json_session_id(event)
            event_type = event.get("type")
            served_model = _extract_served_model(event)
            turn_ledger.observe(event)
            if reported_offered_context is None:
                reported_offered_context = offered_context_from_init(event)
            if event_type == "result":
                saw_result_event = True
                result_seen_at = time.monotonic()
                # A terminal `result` event carries usage regardless of
                # whether the turn ended in error (`is_error: true`, e.g. an
                # auth failure) -- an error exit still spent tokens and must
                # not be recorded as absent (AC-002/bug: 800K cache reads
                # previously stored as 0 on an auth-error exit).
                result = event.get("result")
                if isinstance(result, str):
                    final_result = result
                is_error_result = bool(event.get("is_error"))
                _runner.register_permission_denials(node_run_id, event.get("permission_denials"))
                result_usage = event.get("usage")
                model_usage = event.get("modelUsage")
                if (
                    isinstance(result_usage, dict)
                    or isinstance(model_usage, dict)
                    or served_model
                    or (_extract_reported_cost(event) is not None)
                ):
                    resolved = _resolve_node_usage(event, session_model)
                    final_usage = replace(
                        resolved,
                        served_model=resolved.served_model
                        if resolved.served_model is not None
                        else (served_model or usage_acc.served_model),
                    )
            elif event_type == "assistant":
                # The agent is still working: an earlier result did not end the turn.
                result_seen_at = None
                message = event.get("message") or {}
                message_usage = message.get("usage") if isinstance(message, dict) else None
                if event.get("parent_tool_use_id") is not None:
                    # A dispatched sub-agent's turn: its tokens still count, but the
                    # model it ran on is not the model this node was served.
                    served_model = None
                if isinstance(message_usage, dict) or served_model:
                    usage_acc = _runner._accumulate_usage(
                        usage_acc,
                        replace(
                            _parse_usage_block(message_usage),
                            served_model=served_model,
                        ),
                    )
                    # No throttled ledger write here (task-02): the ledger is
                    # append-only, one row per completed invocation attempt
                    # (AC-001) -- appending on every debounce tick would
                    # fabricate many rows for a single attempt. The
                    # unconditional write below, once the attempt completes,
                    # is the ledger's only append for this invocation; live
                    # mid-stream usage display is task-05's concern.
                    last_usage_write = time.monotonic()
            elif event_type == "system" and served_model:
                if event.get("subtype") == "init" and session_model is None:
                    session_model = served_model
                usage_acc = replace(usage_acc, served_model=served_model)
            is_assistant = event.get("type") == "assistant"
            for kind, text in _render_stream_json_event(event, human_input_tool_ids):
                # The terminal `result` event repeats the assistant's final
                # `text` block(s), which have already streamed live. Its text is
                # captured separately as `final_result` (returned for
                # node_runs.output above), so re-emitting it as an output chunk
                # would double-render the closing message in the thread view
                # (bug-011). Skip the wire chunk; node_runs.output is unaffected.
                if kind == "result":
                    continue
                # The structured final-result fallback is answer text only —
                # reasoning and tool activity never leak into node_runs.output.
                if is_assistant and kind == "text":
                    assistant_text.append(text)
                if forward_live:
                    _runner._emit_and_persist(
                        _runner._wire_chunk(kind, text),
                        live_stdout_registry,
                        live_stdout_sink,
                        run_id,
                        node_run_id,
                    )

    async def _read_stderr() -> None:
        while True:
            line = await proc.stderr.readline()
            if not line:
                break
            text = line.decode(errors="replace")
            stderr_chunks.append(text)
            if live_registry is not None and run_id is not None and node_run_id is not None:
                live_registry.emit(
                    OutputChunk(
                        run_id=run_id,
                        node_run_id=node_run_id,
                        text=text,
                        stream="stderr",
                    )
                )

    async def _end_stalled_process() -> None:
        """End the process once it has idled past the grace period after its result."""
        nonlocal stall_terminated
        poll_seconds = min(0.25, stall_grace)
        while True:
            await asyncio.sleep(poll_seconds)
            if result_seen_at is None or proc.returncode is not None:
                continue
            if time.monotonic() - result_seen_at >= stall_grace:
                stall_terminated = True
                # First, while the agent still links its commands to their mark.
                end_started_processes(proc)
                _terminate_process_group(proc.pid)
                return

    async def _drain() -> None:
        watchdog = (
            asyncio.ensure_future(_end_stalled_process()) if stall_grace is not None else None
        )
        try:
            await asyncio.gather(_read_stdout(), _read_stderr())
            await proc.wait()
        finally:
            if watchdog is not None:
                watchdog.cancel()

    def _invocation_evidence() -> InvocationEvidence:
        return InvocationEvidence(
            command=tuple(cmd),
            node_prompt=node_prompt_of(cmd),
            instructions_text=instructions_text,
            instruction_sources=instruction_sources,
            resumed_session_id=resumed_session_id,
            session_id=session_id,
            stdout="".join(raw_stdout),
            stderr="".join(stderr_chunks),
            isolate=isolate,
            exec_cwd=exec_cwd,
            secret_values=secret_values(interpolated_inputs),
        )

    def _record_ended_call(cause: str) -> None:
        """Record the one partial ledger row of a call the engine ended (REQ-BUG-034).

        The usage is the sum of the turns the agent reported on its stream up to the
        end, helper-agent turns included; it is never ``usage_acc``, whose message
        snapshots carry a placeholder output figure. Runs once per call, whichever of
        the end paths reaches it first.

        On the SIGTERM path this runs in the signal handler, on the main thread, between
        two bytecodes of the frame that was reading the stream. The turn ledger is only
        ever appended to, or a turn's figures replaced whole, so the sums it yields
        are a consistent floor of what the agent had reported (at worst missing the event
        being folded in); a failure to write is suppressed by the caller and never keeps
        the engine from dying.
        """
        nonlocal ended_call_recorded
        if ended_call_recorded:
            return
        ended_call_recorded = True
        turn_ledger.finalize(sidechain_transcript_locator(_claude_config_dir(policy)))
        reported_totals = turn_ledger.total_usage()
        evidence = _invocation_evidence()
        _runner._record_node_run_usage(
            db_path,
            run_id,
            node_id,
            node_run_id,
            NodeUsage(
                input_tokens=reported_totals["input_tokens"],
                output_tokens=reported_totals["output_tokens"],
                cache_creation_tokens=reported_totals["cache_write_tokens"],
                cache_read_tokens=reported_totals["cache_read_tokens"],
                served_model=usage_acc.served_model,
            ),
            invocation_kind=invocation_kind,
            outcome_status="error",
            turns=turn_ledger.all_turns(),
            offered_context=complete_offered_context(
                reported_offered_context,
                turns=turn_ledger.turns,
                evidence=evidence,
            ),
            evidence=evidence,
            partial_cause=cause,
        )

    live_call_token = register_live_agent_call(_record_ended_call)
    try:
        await _runner._guard_wall_clock_excluding_human_waits(
            _drain(), proc, policy.limits, db_path=db_path, node_run_id=node_run_id
        )
    except _runner.SandboxLimitExceeded as limit_exceeded:
        _record_ended_call(limit_exceeded.limit)
        raise
    except asyncio.CancelledError:
        _record_ended_call("engine_terminated")
        raise
    finally:
        forget_live_agent_call(live_call_token)

    # A process that exited without its terminal result was ended for a reason the
    # engine reads off its exit: its usage is what it had reported by then, marked
    # partial. A process the stall watchdog ended already sent its complete usage
    # in its result and is not partial.
    returncode: int = exit_code_of(proc)
    exit_end_cause = (
        None
        if saw_result_event or stall_terminated
        else end_cause_of_exit_without_result(
            returncode, "".join(raw_stdout) + "".join(stderr_chunks), "".join(stderr_chunks)
        )
    )
    if exit_end_cause is not None:
        _record_ended_call(exit_end_cause)

    if not saw_json_event:
        # A tool that ignored the format flag printed plain text: leave the
        # result unset so the caller falls back to the raw stdout.
        final_result = None
    elif final_result is None:
        final_result = "\n".join(assistant_text)

    unresolved_sub_agents = (
        []
        if ended_call_recorded
        else turn_ledger.finalize(sidechain_transcript_locator(_claude_config_dir(policy)))
    )
    if unresolved_sub_agents:
        print(
            "warning: sub-agent transcript not readable; per-turn figures for "
            + ", ".join(unresolved_sub_agents)
            + " are the stream's partial view and may not add up to the node's usage",
            file=sys.stderr,
        )
    # The terminal result event's own totals are authoritative when present;
    # otherwise the accumulation across assistant messages is the best
    # available figure. An all-None accumulation (nothing ever observed)
    # resolves to `None` rather than an empty NodeUsage (AC-005: absent, not
    # a measured zero).
    resolved_usage: NodeUsage | None
    if final_usage is not None:
        resolved_usage = final_usage
    elif not usage_acc.is_empty():
        resolved_usage = usage_acc
    else:
        resolved_usage = None
    # Single ledger append for this invocation attempt (AC-001): classify by
    # the result event's own `is_error` flag when one was seen, falling back
    # to the process exit code (e.g. a crash with no terminal `result` event
    # at all).
    stall_failure: str | None = None
    if stall_terminated:
        _runner._record_node_run_stall_terminated(db_path, node_run_id)
        missing_outputs = missing_outputs_probe() if missing_outputs_probe is not None else []
        if missing_outputs or is_error_result:
            reasons = []
            if is_error_result:
                reported = (final_result or "").strip()[:_REPORTED_ERROR_MAX_CHARACTERS]
                reasons.append(f"its final result reported an error: {reported or 'no text given'}")
            if missing_outputs:
                reasons.append(f"required output(s) {missing_outputs} were not written")
            reason = " and ".join(reasons)
            stall_failure = (
                f"Agent node '{node_id}' stalled: its process emitted its final result but did "
                f"not exit within {stall_grace:g} seconds, so the engine ended it, and {reason}"
            )
        else:
            # Every declared output was written before the stall: the node's work is
            # done, and the kill the engine delivered is not a failure.
            returncode = 0
    outcome_status = "error" if is_error_result or returncode != 0 else "success"
    stdout_text = "".join(raw_stdout)
    stderr_text = "".join(stderr_chunks)
    if not ended_call_recorded:
        evidence = _invocation_evidence()
        _runner._record_node_run_usage(
            db_path,
            run_id,
            node_id,
            node_run_id,
            resolved_usage,
            invocation_kind=invocation_kind,
            outcome_status=outcome_status,
            turns=turn_ledger.all_turns(),
            offered_context=complete_offered_context(
                reported_offered_context,
                turns=turn_ledger.turns,
                evidence=evidence,
            ),
            evidence=evidence,
        )

    if stall_failure is not None:
        raise NodeExecutionError(stall_failure)

    return (
        returncode,
        stdout_text,
        stderr_text,
        session_id,
        final_result,
        resolved_usage,
    )


def _parse_json_result_envelope(stdout: str) -> "tuple[str | None, str | None]":
    """Split a ``--output-format json`` response into (result text, session id).

    The blocking agent invocation asks the tool for a single JSON envelope
    (REQ-PIPELINE-076 bug-001) so its usage block is recoverable. That
    envelope is transport, not the node's output: the node's output is the
    envelope's ``result`` text, matching what the plain-text invocation used
    to return and what the streaming path's parsed final result returns.

    Args:
        stdout: Raw stdout from the AI tool subprocess.

    Returns:
        ``(result_text, session_id)``. Both are ``None`` when stdout is not a
        JSON object (a tool that ignored the format flag, or the ``noop``/
        stub tools), leaving the caller's pre-existing raw-stdout fallback
        and ``Session ID:`` line scan in charge.
    """
    stripped = stdout.strip()
    if not stripped:
        return (None, None)
    try:
        envelope = json.loads(stripped)
    except (json.JSONDecodeError, ValueError):
        return (None, None)
    if not isinstance(envelope, dict):
        return (None, None)
    result = envelope.get("result")
    session_id = envelope.get("session_id")
    return (
        result if isinstance(result, str) else None,
        session_id if isinstance(session_id, str) and session_id else None,
    )


def _parse_completed_output_usage(stdout: str) -> "NodeUsage | None":
    """Best-effort parse of a non-streaming AI-tool response for usage data.

    A non-streaming (``claude -p`` without ``--output-format stream-json``)
    invocation whose response is a single JSON object carries the same
    ``usage``/``total_cost_usd``/``model`` fields as the streaming path's
    terminal ``result`` event. A plain-text response (no JSON, or JSON with
    none of these fields) yields ``None`` -- absent, never a measured zero
    (AC-005).
    """
    stripped = stdout.strip()
    if not stripped:
        return None
    try:
        event = json.loads(stripped)
    except (json.JSONDecodeError, ValueError):
        return None
    if not isinstance(event, dict):
        return None
    # Parsed unconditionally -- a non-zero-exit envelope (an error exit that
    # still reported spend) carries the same `usage`/`modelUsage` shape as a
    # clean completion, and must not be treated as having reported nothing.
    resolved = _resolve_node_usage(event)
    return None if resolved.is_empty() else resolved


def _run_streaming_agent(
    cmd: list[str],
    *,
    policy: SandboxPolicy,
    run_id: "str | None",
    node_run_id: "str | None",
    registry: StreamRegistry | None,
    chunk_sink: "_runner._ChunkSink | None",
    workspace_root: Path,
    db_path: "Path | None" = None,
    node_id: "str | None" = None,
    invocation_kind: str = "agent_node",
    isolate: bool = False,
    exec_cwd: "Path | None" = None,
    forward_live: bool = True,
    instructions_text: "str | None" = None,
    instruction_sources: "tuple[dict, ...]" = (),
    resumed_session_id: "str | None" = None,
    interpolated_inputs: "dict[str, str] | None" = None,
    missing_outputs_probe: "Callable[[], list[str]] | None" = None,
) -> tuple[int, str, str, str | None, "str | None", "NodeUsage | None"]:
    """Synchronous wrapper around :func:`_stream_agent_json` (asyncio.run).

    The final structured result is computed once inside
    :func:`_stream_agent_json` (from the ``result`` event, else the assembled
    assistant text) and returned verbatim here, so the wrapper never re-parses.
    """
    return asyncio.run(
        _stream_agent_json(
            cmd,
            policy=policy,
            run_id=run_id,
            node_run_id=node_run_id,
            node_id=node_id,
            registry=registry,
            chunk_sink=chunk_sink,
            workspace_root=workspace_root,
            db_path=db_path,
            invocation_kind=invocation_kind,
            isolate=isolate,
            exec_cwd=exec_cwd,
            forward_live=forward_live,
            instructions_text=instructions_text,
            instruction_sources=instruction_sources,
            resumed_session_id=resumed_session_id,
            interpolated_inputs=interpolated_inputs,
            missing_outputs_probe=missing_outputs_probe,
        )
    )


def _extract_session_id(output: str) -> str | None:
    """Extract the Claude Code session ID from tool output, if present.

    Claude Code CLI prints ``Session ID: <id>`` when a session is started.
    This function extracts that ID for ``shared`` context continuation.

    Args:
        output: Raw stdout from the AI tool subprocess.

    Returns:
        Session ID string, or ``None`` if not found in output.
    """
    for line in output.splitlines():
        if line.startswith("Session ID:"):
            return line.split(":", 1)[1].strip()
    return None


# REQ-PIPELINE-088: the Claude Code CLI env vars a node's resolved cache_ttl
# is injected as. `context: fork` sessions fall in the CLI's "everything
# else" TTL bucket (the subagent var); every other context mode (`shared`,
# `fresh`) is a main-conversation session and takes the primary var.
_CACHE_TTL_ENV_VAR = "CLAUDE_CODE_PROMPT_CACHE_TTL"


_SUBAGENT_CACHE_TTL_ENV_VAR = "CLAUDE_CODE_SUBAGENT_PROMPT_CACHE_TTL"


def _cache_ttl_env(
    node: PipelineNode,
    pipeline_config: PipelineConfig,
    engine_default: CacheTtl | None = None,
) -> dict[str, str]:
    """Return the env var (if any) injecting ``node``'s resolved cache TTL.

    Empty only when no tier (node, pipeline, engine default) yields a TTL.
    REQ-EXTENSION-049 supersedes REQ-PIPELINE-088 AC-004's "nothing is
    injected on its own behalf": the engine default is the third tier.
    ``context: fork`` writes the subagent-bucket var; every other
    context mode writes the main-conversation var.
    """
    cache_ttl = _runner._resolve_cache_ttl(node, pipeline_config, engine_default)
    if cache_ttl is None:
        return {}
    env_var = (
        _SUBAGENT_CACHE_TTL_ENV_VAR if node.context == ContextMode.FORK else _CACHE_TTL_ENV_VAR
    )
    return {env_var: cache_ttl.value}


# REQ-PIPELINE-091: env var that turns prompt caching off for one spawned
# ``claude`` process. Set only for nodes the engine classified as single-shot
# at startup, where the cache write could never be read back.
_DISABLE_PROMPT_CACHING_ENV_VAR = "DISABLE_PROMPT_CACHING"


def _prompt_caching_env(
    node: PipelineNode,
    pipeline_config: PipelineConfig,
    engine_default: CacheTtl | None = None,
) -> dict[str, str]:
    """Return the prompt-caching env for an agent node's spawn.

    A single-shot node (``PipelineConfig.single_shot_agent_ids``) disables
    caching and gets no cache TTL var, since a TTL is meaningless with caching
    off. Every other node keeps the REQ-PIPELINE-088 ``cache_ttl`` behavior
    unchanged.
    """
    if node.id in pipeline_config.single_shot_agent_ids:
        return {_DISABLE_PROMPT_CACHING_ENV_VAR: "1"}
    return _cache_ttl_env(node, pipeline_config, engine_default)


# Host environment variables an `agent` node's execution may receive. An AI
# tool CLI legitimately needs a model-API credential and its proxy/telemetry
# configuration, and the open question on this requirement resolved that agent
# nodes get no blanket exemption: these arrive as an explicit, enumerated
# injection for that one execution rather than as an inherited environment.
# A variable absent from this list never reaches an extension. A further
# credential such as GH_TOKEN is never added here: an agent node reaches one
# only through its own per-node `capabilities.credentials` declaration,
# conveyed through operator policy (`runner._agent_extension_policy`).
_AGENT_CREDENTIAL_ENV_GRANTS: tuple[str, ...] = (
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_BASE_URL",
    "ANTHROPIC_MODEL",
    "AWS_BEARER_TOKEN_BEDROCK",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "CLAUDE_CODE_USE_BEDROCK",
    "CLAUDE_CODE_USE_VERTEX",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "NO_PROXY",
)

# The variables that, on their own, let the Claude Code CLI authenticate (or
# select a cloud provider that does). The base URL, model and proxy variables
# are in the grant list above but never authenticate by themselves.
_AUTHENTICATING_ENV_VARS: tuple[str, ...] = (
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "CLAUDE_CODE_USE_BEDROCK",
    "CLAUDE_CODE_USE_VERTEX",
)


# REQ-SECURITY-003: the Claude Code CLI reads its config root -- including its
# OAuth session credentials -- from CLAUDE_CONFIG_DIR when set, else ~/.claude.
# The engine mirrors that exact resolution order when reading the *host's*
# session, and grants a sandboxed execution the scoped copy by setting the
# same variable, which the CLI already understands.
_CLAUDE_CONFIG_DIR_ENV_VAR = CLAUDE_CONFIG_DIR_ENV_VAR


_CLAUDE_OAUTH_CREDENTIALS_FILENAME = CLAUDE_OAUTH_CREDENTIALS_FILENAME


_CLAUDE_HOME_CONFIG_DIRNAME = CLAUDE_HOME_CONFIG_DIRNAME


# REQ-SECURITY-007: the file and key the `claude` CLI itself reads to decide
# whether a project path is trusted. Confirmed empirically against the real
# CLI (undocumented on-disk format -- no contract to import): pointed at a
# `CLAUDE_CONFIG_DIR` with no such record for the running cwd, the CLI prints
# `Ignoring N permissions.allow entry from .claude/settings.json: this
# workspace has not been trusted... or set projects["<path>"].
# hasTrustDialogAccepted: true in <CLAUDE_CONFIG_DIR>/.claude.json` -- both
# the filename and the exact key below are read directly from that message.
_CLAUDE_TRUST_CONFIG_FILENAME = ".claude.json"


_CLAUDE_TRUST_PROJECTS_KEY = "projects"


_CLAUDE_TRUST_ACCEPTED_KEY = "hasTrustDialogAccepted"


# Subdirectory of a run's oauth-session directory (see
# _runner._oauth_session_run_dir) the scoped OAuth session copy is materialised
# under. Kept in its own subdirectory (rather than dropped directly into the
# run directory root) so the grant can be described and audited as "this
# directory holds nothing but the credential file", matching the
# "individually-named files, never the containing directory" shape of every grant.
_OAUTH_SESSION_SCRATCH_SUBDIR = "claude-oauth-session"


_CLAUDE_CODE_OAUTH_TOKEN_ENV_VAR = CLAUDE_CODE_OAUTH_TOKEN_ENV_VAR


_host_claude_config_dir = host_claude_config_dir


def _claude_oauth_session_env(
    run_id: "str | None",
    pipeline_id: str,
    db_path: "Path | None",
    workspace_root: Path,
    exec_cwd: Path,
) -> dict[str, str]:
    """Return the env grant for a scoped Claude Code OAuth-session copy.

    Only :class:`ClaudeCodeBackend` calls this (``grants_oauth_session``):
    ``CLAUDE_CONFIG_DIR`` means nothing to any other tool, and granting it
    regardless would hand an unrelated execution host credential material it
    has no use for.

    REQ-SECURITY-003: a developer authenticated via a claude.ai OAuth session
    rather than an API key still needs a sandboxed ``agent`` node to
    authenticate -- today it fails immediately with "Not logged in" even
    though the host machine is fully authenticated. This grant is additive to
    :data:`_AGENT_CREDENTIAL_ENV_GRANTS` and, like every capability grant in
    this module, is opt-in. The credential file being present on the host is
    ambient state, not a deliberate per-process signal the way an exported env
    var is, so it is never granted implicitly.

    REQ-SECURITY-004: the opt-in is per pack and denied by default --
    :func:`_runner._pack_capability_granted` checks whether the executing
    pipeline's pack holds the ``oauth_session`` sandbox capability. Above it,
    :attr:`engine_config.SandboxSettings.grant_oauth_session` is a server-wide
    off switch: it is on by default, and once denied no pack receives the
    session, whatever it was granted.

    Grants individually-named files, never the containing directory: rather than
    exposing the host's real config directory (``CLAUDE_CONFIG_DIR`` or
    ``~/.claude``) -- which also holds conversation history, settings, and
    plugin state -- a copy of exactly the one credential file
    is materialised under an engine-owned, run-scoped directory
    (:func:`_runner._oauth_session_run_dir`), removed once the whole run completes
    (:func:`cleanup_run_home_dirs`). Every node execution within one
    run shares this same directory -- deliberately, not per-node: the
    ``claude`` CLI's own session store lives under the ``HOME`` this grant
    points at, so a ``context: shared`` node resuming a predecessor's
    session (``--resume <session_id>``) needs that predecessor's session
    store still present under the same ``HOME``. Isolation is still
    per-run: two concurrent runs get two distinct directories (keyed by
    ``run_id``) and so can neither observe nor race one another's copy.
    REQ-BUG-024: the host login is renewed on the host first, by the host's
    own ``claude`` CLI under a cross-process lock, when it is inside the
    renewal window, and the copy carries no refresh token, so a node can never
    rotate the operator's login. The copy is otherwise a snapshot, matching
    the existing env-var credential grant's own snapshot semantics. A host
    login that cannot be renewed raises an ``assistant_login_missing`` error.

    ``CLAUDE_CONFIG_DIR`` is the Claude Code CLI's own environment variable
    for relocating its config root, so injecting it on the granted execution
    is what makes the scoped copy discoverable -- binding a file at its
    original host path is not enough, because the sandboxed ``HOME`` is never
    the host home directory. This
    variable is unrelated to, and must never be confused with, the server's
    own ``auth_mode`` client-authentication policy.

    REQ-SECURITY-007: authentication alone is not enough for a granted
    execution to behave like a trusted host session -- with no trust record
    for the sandboxed CLI's actual working directory in the scoped config
    copy, the CLI silently drops every ``permissions.allow`` entry from the
    workspace's own ``.claude/settings.json`` and cannot resolve project
    slash commands (skills), so pipelines that depend on either fail with
    "Unknown command" even though the credential grant above succeeded. This
    grant closes that gap by seeding a minimal trust record -- scoped to
    exactly the one ``exec_cwd`` bound into this execution, never the host's
    own trust state for any other workspace -- into the same fresh,
    per-execution scoped config copy the credentials above are written into.
    ``exec_cwd``, not ``workspace_root``, is the correct key: it is the path
    :meth:`SandboxPolicy.for_execution` binds to ``--chdir``
    (:func:`sandbox.build_sandbox_argv`), so it is what the CLI actually
    resolves as its own working directory inside the sandbox -- the two
    diverge whenever a caller supplies its own invocation worktree via
    ``exec_root`` (see ``execute_agent_node``'s own ``exec_root`` parameter),
    and keying on ``workspace_root`` in that case seeds a trust entry the CLI
    never looks up. There is nothing to seed interactively: the CLI reads
    this record exactly as it would read one an operator produced by
    accepting the trust dialog by hand, so the granted execution starts
    already trusted for its one working directory and never opens that
    dialog itself. See :func:`_claude_trust_record` for the exact on-disk
    shape.

    Confirmed empirically -- and not discoverable from the trust record's
    schema alone -- the CLI never honours a seeded trust record when its
    working directory is identical to ``HOME``: it treats ``cwd == HOME`` as
    a standing "this is somebody's home directory, never auto-trust it"
    says. ``HOME`` is therefore pointed at the scoped config directory (already
    writable -- it is ``scoped_dir``, the same run-scoped directory the
    credentials and trust record are written into), which differs from the
    working directory and so never trips the guard. Without this grant a Claude
    execution gets the same shape of directory with no credential copy
    (:func:`_runner._claude_run_home_dir`); no execution ever has the workspace
    as ``HOME``.

    Args:
        run_id: The executing run's identifier, used to key the run-scoped
            OAuth-session directory (:func:`_runner._oauth_session_run_dir`), or
            ``None`` when the caller has none to offer -- the grant is then
            skipped rather than guessed at.
        pipeline_id: The running pipeline's YAML identifier; resolved to the
            server-registered ``pipelines.id`` row via ``run_id`` to find its
            pack (REQ-SECURITY-004, REQ-SECURITY-008).
        db_path: The shared state-db path, or ``None`` when this execution has
            no persisted db to read a pack grant from -- treated identically
            to "pack has no grant" (deny), per the requirement's recorded
            default for this case.
        workspace_root: Root of the target workspace, forwarded to
            :func:`load_sandbox_settings` so the engine-wide kill switch can
            also resolve from the workspace's ``server.local.json``
            (REQ-SECURITY-006), not only the environment variable. This is
            deliberately *not* the path the trust record is keyed on -- see
            ``exec_cwd`` below.
        exec_cwd: The path :meth:`SandboxPolicy.for_execution` binds to
            ``--chdir`` -- the sandboxed CLI's real working directory.
            Defaults to ``workspace_root`` at every call site unless the
            caller supplied its own ``exec_root``, in which case the two
            diverge and this is the one that must be used to key the trust
            record (:func:`_claude_trust_record`), since that is the path
            the CLI actually looks up.

    Returns:
        ``{"CLAUDE_CONFIG_DIR": <scoped path>, "HOME": <scoped path>}`` when
        the grant applies, else an empty mapping.
    """
    if run_id is None:
        return {}
    if not load_sandbox_settings(workspace_root).grant_oauth_session:
        return {}
    if not _runner._pack_may_use_claude_login(
        db_path,
        pipeline_id,
        run_id=run_id,
        workspace_root=workspace_root,
    ):
        return {}

    # A dedicated long-lived token (`claude setup-token`) reaches the node
    # through the env-var grant, so the interactive session file is never
    # copied: with no refresh token inside the sandbox, nothing a node does
    # can rotate the operator's own login.
    uses_token = uses_dedicated_token()
    source = host_credentials_path()
    if not uses_token:
        if not source.exists():
            return {}
        try:
            ensure_host_session_fresh(source)
        except HostSessionLockUnavailableError as exc:
            # A local environment problem, not an invalid login: no assistant_login_missing marker.
            raise NodeExecutionError(describe_lock_unavailable(exc)) from exc
        except HostSessionNotRenewableError as exc:
            raise NodeExecutionError(
                f"{ASSISTANT_LOGIN_MISSING_MARKER} the host Claude login itself is invalid: "
                f"{describe_not_renewable(exc)}"
            ) from exc

    scoped_dir = _runner._oauth_session_run_dir(run_id)
    try:
        scoped_credentials = scoped_dir / _CLAUDE_OAUTH_CREDENTIALS_FILENAME
        if uses_token:
            scoped_credentials.unlink(missing_ok=True)
        else:
            write_session_copy_without_refresh_token(source, scoped_credentials)
        scoped_trust_config = scoped_dir / _CLAUDE_TRUST_CONFIG_FILENAME
        replace_file(scoped_trust_config, json.dumps(_claude_trust_record(exec_cwd)))
    except (OSError, ValueError) as exc:
        # The pre-existing (no-grant) behaviour is always a safe fallback --
        # a corrupted or unreadable host session file, or a failure to write
        # the trust record alongside it, must not fail the node outright,
        # only leave it exactly as unauthenticated as it was before this
        # grant existed.
        print(
            f"warning: could not materialise a scoped Claude OAuth session "
            f"copy from {source}: {exc}",
            file=sys.stderr,
        )
        return {}

    # REQ-SECURITY-007: HOME must differ from the CLI's working directory or
    # its cwd-equals-HOME guard silently defeats the trust record seeded
    # above, regardless of its content. The scoped config directory is already
    # writable and shared by this run's nodes, so it doubles as a safe HOME.
    return {
        _CLAUDE_CONFIG_DIR_ENV_VAR: str(scoped_dir),
        "HOME": str(scoped_dir),
    }


def _following_host_login(policy: SandboxPolicy) -> "contextlib.AbstractContextManager[None]":
    """Keep this execution's login copy current while it runs; a no-op when it holds none."""
    config_dir = _claude_config_dir(policy)
    # Only the granted directory may receive the host login; the CLI's other home never does.
    if uses_dedicated_token() or config_dir.name != _OAUTH_SESSION_SCRATCH_SUBDIR:
        return contextlib.nullcontext()
    return keeping_session_copy_current(
        host_credentials_path(), config_dir / _CLAUDE_OAUTH_CREDENTIALS_FILENAME
    )


def _claude_trust_record(exec_cwd: Path) -> dict:
    """Return the minimal ``.claude.json`` trust record for one working directory.

    REQ-SECURITY-007: the CLI's own on-disk trust-record schema, confirmed
    empirically (see :data:`_CLAUDE_TRUST_CONFIG_FILENAME`) -- a top-level
    ``projects`` map keyed by the absolute project path, each value carrying
    ``hasTrustDialogAccepted``. Only the one key this execution needs is
    ever present: unlike the credentials file, this record is synthesised
    fresh rather than copied from the host, so there is no host trust state
    for any other workspace to accidentally carry across (AC-002).

    ``exec_cwd`` must be the same path :meth:`SandboxPolicy.for_execution`
    resolves into its own ``exec_cwd`` field -- the one bound to ``--chdir``
    (:func:`sandbox.build_sandbox_argv`) -- so the key here is guaranteed to
    match the path the CLI actually sees as its working directory inside the
    sandbox. This is deliberately *not* always ``workspace_root``: a caller
    that supplies its own ``exec_root`` (see ``execute_agent_node``) makes
    the two diverge, and keying on ``workspace_root`` in that case seeds a
    trust entry the CLI never looks up (bug-001). ``HOME`` is deliberately
    not this same path either -- see the ``HOME`` override in
    :func:`_oauth_session_credential_grant`, which this record's key must
    stay independent of.
    """
    resolved_exec_cwd = str(Path(exec_cwd).resolve())
    return {_CLAUDE_TRUST_PROJECTS_KEY: {resolved_exec_cwd: {_CLAUDE_TRUST_ACCEPTED_KEY: True}}}


# --- backend class ---
def _announce_served_model_mismatch(
    message: str,
    registry: StreamRegistry | None,
    db_path: "Path | None",
    run_id: "str | None",
    node_run_id: "str | None",
) -> None:
    """Surface a served-model mismatch on the node's stderr output channel."""
    print(message, file=sys.stderr)
    if run_id is None or node_run_id is None:
        return
    chunk_sink = (
        _runner._ChunkSink(IdentityStore(db_path), run_id, node_run_id) if db_path else None
    )
    _runner._emit_and_persist(
        message + "\n", registry, chunk_sink, run_id, node_run_id, stream="stderr"
    )


class ClaudeCodeBackend(AssistantBackend):
    """The Claude Code CLI."""

    name = "claude"
    executable = "claude"
    capabilities = BackendCapabilities(
        records_sessions=True,
        requires_agent_directory=True,
        supports_session_control=True,
        grants_oauth_session=True,
        execution="subprocess",
        reroutes=frozenset({"single_shot", "batch"}),
    )

    is_human_input_tool = staticmethod(_is_human_input_tool)

    def credential_env(
        self,
        *,
        run_id: str,
        pipeline_id: str,
        db_path: "Path | None",
        workspace_root: Path,
        exec_cwd: Path,
    ) -> dict[str, str]:
        """Enumerated host credentials plus the run-scoped Claude directory.

        ``HOME`` and ``CLAUDE_CONFIG_DIR`` are always the same run-scoped
        directory outside the workspace: the OAuth-session directory when that
        grant materialised a credential copy, else the credential-free Claude
        home. Every node of a run shares it, so ``--resume`` finds the session.
        """
        granted = {
            name: os.environ[name] for name in _AGENT_CREDENTIAL_ENV_GRANTS if name in os.environ
        }
        session_env: dict[str, str] = {}
        if self.capabilities.grants_oauth_session:
            session_env = _claude_oauth_session_env(
                run_id, pipeline_id, db_path, workspace_root, exec_cwd
            )
        if not session_env:
            claude_home = str(_runner._claude_run_home_dir(run_id))
            session_env = {_CLAUDE_CONFIG_DIR_ENV_VAR: claude_home, "HOME": claude_home}
        granted.update(session_env)
        return granted

    def ensure_session_reachable(
        self,
        env: dict[str, str],
        *,
        pipeline_id: str,
        db_path: "Path | None",
        run_id: str,
        workspace_root: Path,
    ) -> None:
        """Refuse before any spawn when the CLI has no way to authenticate.

        A session is reachable when the granted config directory holds a
        credential copy, or one of :data:`_AUTHENTICATING_ENV_VARS` is present.
        Only a backend that grants the OAuth session is checked: a
        Claude-shaped CLI under another executable name may authenticate its
        own way.
        """
        if not self.capabilities.grants_oauth_session:
            return
        config_dir = env.get(_CLAUDE_CONFIG_DIR_ENV_VAR, "")
        has_login_copy = (
            bool(config_dir) and (Path(config_dir) / _CLAUDE_OAUTH_CREDENTIALS_FILENAME).exists()
        )
        if has_login_copy or any(env.get(name) for name in _AUTHENTICATING_ENV_VARS):
            return
        remedy = self._login_remedy(
            workspace_root,
            _runner.pack_awaiting_login_grant(
                db_path, pipeline_id, run_id=run_id, workspace_root=workspace_root
            ),
        )
        raise _runner.AssistantLoginMissingError(
            f"{ASSISTANT_LOGIN_MISSING_MARKER} the Claude Code CLI has no way to "
            f"authenticate in this sandbox, so the node was not started. {remedy}"
        )

    def needs_pack_login_grant(self, workspace_root: Path) -> bool:
        """True unless the environment authenticates or the owner withholds the login from all."""
        return (
            self.capabilities.grants_oauth_session
            and not any(os.environ.get(name) for name in _AUTHENTICATING_ENV_VARS)
            and load_sandbox_settings(workspace_root).grant_oauth_session
        )

    def missing_login_at_run_start(
        self,
        *,
        pipeline_id: str,
        db_path: "Path | None",
        run_id: str | None,
        workspace_root: Path,
        step_pack: str,
    ) -> str | None:
        """Return what gives the steps of *step_pack* a login in this run, or ``None``."""
        if not self.capabilities.grants_oauth_session:
            return None
        if any(os.environ.get(name) for name in _AUTHENTICATING_ENV_VARS):
            return None
        can_be_granted = (
            load_sandbox_settings(workspace_root).grant_oauth_session
            and host_credentials_path().exists()
        )
        pack = _runner.pack_awaiting_login_grant(
            db_path,
            pipeline_id,
            run_id=run_id,
            workspace_root=workspace_root,
            step_pack=step_pack,
        )
        if can_be_granted and pack is None:
            return None
        return self._login_remedy(workspace_root, pack)

    def _login_remedy(self, workspace_root: Path, pack: str | None) -> str:
        """Name what gives a step a login: the switch, the grant, the sign-in, or a variable.

        *pack* is the one that still needs a grant, or ``None`` when none does.
        """
        grant_command = "artalized pack grant --capability oauth_session"
        if pack is None:
            login_remedy = "Sign in with `claude` on the machine the server runs on"
        elif pack == _runner._NO_PACK:
            # A pipeline of the repository itself has no pack to name; the grant without one
            # also covers it.
            login_remedy = (
                f"Let your own pipelines, and every installed pack, use the host login with "
                f"`{grant_command}`, with `claude` signed in on the host"
            )
        else:
            login_remedy = (
                f"Let the pack use the host login with `{grant_command} --pack {pack}`, "
                f"with `claude` signed in on the host"
            )
        switched_off = not load_sandbox_settings(workspace_root).grant_oauth_session
        switch_remedy = (
            "The engine setting sandbox.grant_oauth_session is denied, which withholds the "
            "host login from every pack: remove ARTALIZED_SANDBOX_OAUTH_SESSION=denied, or "
            '`sandbox_oauth_session: "denied"` in .artalized/server.local.json, and restart '
            "the server. "
            if switched_off
            else ""
        )
        return (
            f"{switch_remedy}{login_remedy}; or provide "
            f"one of {', '.join(_AUTHENTICATING_ENV_VARS)} to the engine instead."
        )

    def oauth_session_env(self, *args) -> dict[str, str]:
        """The scoped OAuth-session grant alone (see :func:`_claude_oauth_session_env`)."""
        return _claude_oauth_session_env(*args)

    def credential_paths(self, env: dict[str, str]) -> tuple[Path, ...]:
        """The run-scoped config directory the execution's ``CLAUDE_CONFIG_DIR`` names."""
        if CLAUDE_CONFIG_DIR_ENV_VAR in env:
            return (Path(env[CLAUDE_CONFIG_DIR_ENV_VAR]),)
        return ()

    def resolve_model_id(self, logical, model_mapping):
        if not logical:
            return None
        return resolve_model(logical, model_mapping)

    def offered_context_from_event(self, event: dict) -> "OfferedContext | None":
        return offered_context_from_init(event)

    def thinking_env(self, budget_tokens: int) -> dict[str, str]:
        """Env asking the CLI to surface extended thinking (arch-005).

        Adaptive-thinking models ignore a fixed budget unless adaptive
        thinking is disabled, so both variables are set.
        """
        if budget_tokens <= 0:
            return {}
        return {
            "MAX_THINKING_TOKENS": str(budget_tokens),
            "CLAUDE_CODE_DISABLE_ADAPTIVE_THINKING": "1",
        }

    def cache_env(
        self,
        node: PipelineNode,
        pipeline_config: PipelineConfig,
        engine_default: "CacheTtl | None" = None,
    ) -> dict[str, str]:
        """Prompt-caching env for an agent node (REQ-PIPELINE-088/091)."""
        return _prompt_caching_env(node, pipeline_config, engine_default)

    def agent_router_cache_env(
        self,
        node: PipelineNode,
        pipeline_config: PipelineConfig,
        engine_default: "CacheTtl | None" = None,
    ) -> dict[str, str]:
        """Cache-TTL env for an agent_router node (REQ-PIPELINE-088)."""
        return _cache_ttl_env(node, pipeline_config, engine_default)

    def _runtime_executable_path(self) -> "Path | None":
        resolved = shutil.which(self.executable)
        return Path(resolved).resolve() if resolved is not None else None

    def sandbox_runtime_paths(self) -> tuple[Path, ...]:
        """The CLI binary and its directory, readable inside the sandbox."""
        real_path = self._runtime_executable_path()
        return (real_path, real_path.parent) if real_path is not None else ()

    def sandbox_executables(self) -> dict[str, Path]:
        """Grant that makes the CLI invocable by bare name inside the sandbox.

        A tool configured as a path needs none: it is invoked by that path,
        which :meth:`sandbox_runtime_paths` already binds. Empty when the tool
        is absent from the engine's PATH -- a host configuration problem the
        exec failure reports better than a bwrap mount error would.
        """
        if os.sep in self.executable:
            return {}
        real_path = self._runtime_executable_path()
        return {self.executable: real_path} if real_path is not None else {}

    def _agent_context(
        self, pipeline_config: PipelineConfig, node: PipelineNode, workspace_root: Path
    ) -> _AgentContext:
        """Resolve what this invocation loads back in under isolation (REQ-PIPELINE-085)."""
        return _resolve_agent_context(
            pipeline_config,
            node,
            workspace_root,
            self.capabilities.supports_session_control,
        )

    def build_agent_command(self, *args, **kwargs) -> list[str]:
        """Build the argv of an agent invocation."""
        return _build_llm_command(
            self.executable,
            *args,
            supports_session_control=self.capabilities.supports_session_control,
            **kwargs,
        )

    def build_agent_router_command(
        self,
        *,
        mcp_config_path: Path,
        model_id: str | None,
        context: ContextMode,
        predecessor_session_id: str | None,
        prompt: str,
        isolate: bool,
        tools: "tuple[str, ...] | None",
        mcp_servers: "tuple[str, ...]" = (),
        instructions_path: Path | None = None,
    ) -> list[str]:
        """Build the argv of an agent_router-node invocation (always a JSON envelope)."""
        cmd = [
            self.executable,
            "--mcp-config",
            str(mcp_config_path),
            "--allowedTools",
            _allowed_tools(tools, mcp_servers),
        ]
        cmd += _session_control_flags(
            ai_tool=self.executable,
            supports_session_control=self.capabilities.supports_session_control,
            isolate=isolate,
            tools=tools,
        )
        if instructions_path is not None:
            cmd += ["--append-system-prompt-file", str(instructions_path)]
        if model_id:
            cmd += ["--model", model_id]
        cmd += _session_continuation_flags(context, predecessor_session_id)
        # REQ-PIPELINE-082 AC-001: request the JSON envelope so this
        # invocation's usage is recoverable; the branch key is parsed from
        # the envelope's `result` text.
        cmd += ["--output-format", "json"]
        cmd += ["-p", prompt]
        return cmd

    def run_agent_node(self, inv: AgentInvocation) -> tuple[str, str | None]:
        """Run an agent node through the Claude Code CLI."""
        node = inv.node
        pipeline_config = inv.pipeline_config
        workspace_root = inv.workspace_root
        model_mapping = inv.model_mapping
        pipeline_id = inv.pipeline_id
        predecessor_session_id = inv.predecessor_session_id
        node_run_id = inv.node_run_id
        run_id = inv.run_id
        registry = inv.registry
        db_path = inv.db_path
        exec_cwd = inv.exec_cwd
        mcp_node_id = inv.mcp_node_id
        interpolated_inputs = inv.interpolated_inputs
        invocation_kind = inv.invocation_kind
        engine_default_cache_ttl = inv.engine_default_cache_ttl
        effective_variable_scope = inv.effective_variable_scope

        model_id = self.resolve_model_id(
            _runner._resolve_model(node, pipeline_config), model_mapping
        )
        effective_run_id = run_id if run_id is not None else pipeline_id
        # REQ-PIPELINE-062 AC-002/AC-003: an interior fan-out branch invocation
        # passes its branch-qualified storage key here to give each branch
        # instance of the same agent node a distinct MCP identity; every other
        # call site leaves `mcp_node_id` unset and gets the node's own key.
        mcp_node_id = mcp_node_id if mcp_node_id is not None else storage_key(node)
        agent_context = self._agent_context(pipeline_config, node, workspace_root)
        mcp_config = _runner.build_mcp_config(
            effective_run_id,
            mcp_node_id,
            db_path,
            interactive=node.interactive,
            variable_scope=effective_variable_scope,
            workspace_root=workspace_root,
            extra_servers=agent_context.mcp_servers,
            always_load_tools=_runner._certainly_needed_engine_tools(
                node, workspace_root, interpolated_inputs
            ),
        )
        # REQ-PIPELINE-143: the bundle's config regions and sites resolve from the run's
        # resolved settings, so the agent never sees a marker or a `${config.*}` token.
        resolved_bundle = resolve_node_bundle_text(workspace_root, node, pipeline_config)
        node_bundle_context = (
            _runner._load_node_bundle_context(
                workspace_root,
                node.skill,
                interpolate_inputs=interpolated_inputs is not None,
                bundle_text=resolved_bundle.text if resolved_bundle is not None else None,
                interactive=node.interactive,
            )
            if node.skill
            else None
        )
        io_manifest = _runner._build_io_manifest(node, workspace_root, interpolated_inputs)
        # The node's own pack, read-only (REQ-PIPELINE-114): a bundle that comes
        # from a pack ships files beyond `context.md` the agent is told to read.
        # `None` for a workspace-local or inline-prompt node, which gets nothing.
        pack_root = _runner._agent_pack_read_root(workspace_root, node.skill)

        with (
            _runner._node_tmp_dir(effective_run_id, mcp_node_id) as tmp_path,
            _runner.host_engine_tools(mcp_config, workspace_root) as engine_tools,
        ):
            mcp_path = _runner.write_mcp_config_file(mcp_config, tmp_path, engine_tools.socket_path)
            instructions_path = agent_context.write_instructions(tmp_path)
            instructions_text = agent_context.instructions
            cmd = self.build_agent_command(
                skill=node.skill,
                model_id=model_id,
                context=node.context,
                additional_context=node.additional_context,
                predecessor_session_id=predecessor_session_id,
                mcp_config_path=mcp_path,
                pipeline_context=pipeline_config.pipeline_context,
                interactive=node.interactive,
                # REQ-PIPELINE-036: inline-prompt agents pass the resolved prompt
                # string directly instead of a /skill slash command.
                inline_prompt=node.prompt,
                node_bundle_context=node_bundle_context,
                io_manifest=io_manifest,
                # REQ-PIPELINE-111 D-1: every agent invocation is parsed as
                # stream-json; the binding's `streaming` flag only decides
                # whether stdout chunks are forwarded live.
                output_format="stream-json",
                isolate=_isolation_requested(
                    pipeline_config, self.capabilities.supports_session_control
                ),
                tools=effective_tools(pipeline_config, node),
                mcp_servers=tuple(agent_context.mcp_servers),
                instructions_path=instructions_path,
                read_only_directories=(pack_root,) if pack_root is not None else (),
                granted_dirs=tuple(
                    dict.fromkeys(
                        (
                            *granted_directories(node_repository_access(pipeline_config, node)),
                            *owner_link_directories(node_repository_access(pipeline_config, node)),
                        )
                    )
                ),
            )
            # Extended thinking (arch-005): a binding may request the agent surface
            # its reasoning by declaring a positive `thinking_budget_tokens`. The
            # Claude CLI reads MAX_THINKING_TOKENS; adaptive-thinking models ignore
            # a fixed budget unless adaptive thinking is disabled, so set both.
            agent_env: dict[str, str] = self.thinking_env(pipeline_config.thinking_budget_tokens)
            if pack_root is not None:
                # The same variable a script node learns its pack root through,
                # so the agent's instructions name one path for both node types.
                agent_env[_runner.PACK_ROOT_ENV_VAR] = str(pack_root.resolve())
            # REQ-PIPELINE-088 AC-001/AC-002/AC-004: a node's resolved cache_ttl
            # (its own override, or the pipeline-level default) is injected as
            # the context-appropriate Claude Code TTL env var. Absent entirely
            # when no cache_ttl is configured anywhere -- the ambient auth-mode
            # default then applies exactly as before this field existed.
            # REQ-PIPELINE-091: a provably single-shot node instead disables
            # prompt caching outright (no cache TTL var is injected for it).
            agent_env.update(self.cache_env(node, pipeline_config, engine_default_cache_ttl))
            agent_env.update(
                _isolation_env(
                    _isolation_requested(
                        pipeline_config, self.capabilities.supports_session_control
                    )
                )
            )
            # Runtime headline channel: expose the headline file to the agent
            # subprocess and tail it for the duration (persisted runs only).
            headline_stack = contextlib.ExitStack()
            if run_id is None:
                # No real run owns the synthesized id, so no run driver will
                # remove the run-scoped Claude home: this node does.
                headline_stack.callback(_runner.cleanup_run_home_dirs, effective_run_id)
            headline_env = headline_stack.enter_context(
                _runner._headline_capture(run_id, node_run_id, registry, db_path)
            )
            if headline_env:
                agent_env.update(headline_env)
            stream_session_id: str | None = None
            final_result: str | None
            _usage: NodeUsage | None = None
            repository_access = node_repository_access(pipeline_config, node)
            try:
                agent_policy = _runner._agent_extension_policy(
                    workspace_root=workspace_root,
                    exec_cwd=exec_cwd,
                    ai_tool=pipeline_config.ai_tool,
                    pipeline_id=pipeline_id,
                    injected_env=agent_env,
                    writable_paths=(tmp_path,) + _runner._headline_channel_paths(headline_env),
                    readable_paths=(pack_root,) if pack_root is not None else (),
                    db_path=db_path,
                    run_id=effective_run_id,
                    git_signing_resources=headline_stack,
                    node_capabilities=node.capabilities,
                    node_id=node.id,
                    registry=registry,
                    node_run_id=node_run_id,
                    repository_access=repository_access,
                ).with_socket_binds({engine_tools.socket_path: engine_tools.socket_path})
                _runner.prepare_owner_link_reach(
                    agent_policy,
                    repository_access.owner_links if repository_access is not None else (),
                    workspace_root,
                    exec_cwd,
                )
                headline_stack.enter_context(_following_host_login(agent_policy))
                # Persistence is DB-mediated and never gated on an attached UI
                # (registry may be None; AC-007 Headless-First). Live forwarding
                # of stdout chunks is the only thing `streaming` controls.
                forward_live = (
                    pipeline_config.streaming and run_id is not None and node_run_id is not None
                )
                chunk_sink: _runner._ChunkSink | None = None
                if forward_live and db_path is not None:
                    chunk_sink = _runner._ChunkSink(IdentityStore(db_path), run_id, node_run_id)
                resumed_session_id = (
                    None
                    if _runner._is_new_session(node.context, predecessor_session_id)
                    else predecessor_session_id
                )
                # `usage` is captured and recorded entirely inside
                # `_stream_agent_json`; it is not re-derived or re-written here.
                returncode, stdout, stderr, stream_session_id, final_result, _usage = (
                    _run_streaming_agent(
                        cmd,
                        policy=agent_policy,
                        run_id=run_id,
                        node_run_id=node_run_id,
                        registry=registry,
                        chunk_sink=chunk_sink,
                        workspace_root=workspace_root,
                        db_path=db_path,
                        node_id=node.id,
                        invocation_kind=invocation_kind,
                        isolate=_isolation_requested(
                            pipeline_config, self.capabilities.supports_session_control
                        ),
                        exec_cwd=exec_cwd,
                        forward_live=forward_live,
                        instructions_text=instructions_text,
                        instruction_sources=agent_context.source_report,
                        resumed_session_id=resumed_session_id,
                        interpolated_inputs=interpolated_inputs,
                        missing_outputs_probe=lambda: _runner._missing_required_outputs(
                            node,
                            workspace_root,
                            db_path,
                            effective_variable_scope
                            if effective_variable_scope is not None
                            else effective_run_id,
                            f"nodes.{mcp_node_id}.output",
                        ),
                    )
                )
            finally:
                headline_stack.close()

        served_usage = _usage
        mismatch_warning = served_model_mismatch_warning(
            _runner._resolve_model(node, pipeline_config),
            model_id,
            served_usage.served_model if served_usage else None,
        )
        if mismatch_warning is not None:
            _announce_served_model_mismatch(
                mismatch_warning, registry, db_path, run_id, node_run_id
            )

        _runner._raise_on_agent_failure(
            node,
            returncode,
            stdout,
            stderr,
            db_path,
            node_run_id,
            run_id=effective_variable_scope
            if effective_variable_scope is not None
            else effective_run_id,
            output_scope=f"nodes.{mcp_node_id}.output",
        )

        # For the streaming path the structured final result comes from the
        # parsed `result` event (or the assembled assistant text), keeping
        # node_runs.output the final result unchanged from blocking behavior.
        output = final_result if final_result is not None else (stdout + stderr)
        session_id = stream_session_id or _extract_session_id(stdout)
        return output, session_id

    def run_agent_router_node(self, inv: AgentRouterInvocation) -> str:
        """Run an agent_router node and return the chosen branch key."""
        node = inv.node
        pipeline_config = inv.pipeline_config
        workspace_root = inv.workspace_root
        model_mapping = inv.model_mapping
        pipeline_id = inv.pipeline_id
        branch_keys = inv.branch_keys
        predecessor_session_id = inv.predecessor_session_id
        node_run_id = inv.node_run_id
        run_id = inv.run_id
        db_path = inv.db_path
        exec_cwd = inv.exec_cwd
        effective_variable_scope = inv.effective_variable_scope
        invocation_kind = inv.invocation_kind
        engine_default_cache_ttl = inv.engine_default_cache_ttl

        new_session = _runner._is_new_session(node.context, predecessor_session_id)
        # A single_shot node embeds its inputs, the same content the Messages API
        # route sends, so the serving path never changes what the node decides from.
        prompt = compose_agent_router_prompt(
            node.additional_context or "",
            branch_keys,
            resolved_inputs=inv.resolved_inputs if node.single_shot else None,
            pipeline_context=pipeline_config.pipeline_context if new_session else None,
        )
        model_id = self.resolve_model_id(
            _runner._resolve_model(node, pipeline_config), model_mapping
        )
        effective_run_id = run_id if run_id is not None else pipeline_id
        mcp_node_id = storage_key(node)
        agent_context = self._agent_context(pipeline_config, node, workspace_root)
        mcp_config = _runner.build_mcp_config(
            effective_run_id,
            mcp_node_id,
            db_path,
            variable_scope=effective_variable_scope,
            workspace_root=workspace_root,
            extra_servers=agent_context.mcp_servers,
        )

        with (
            contextlib.ExitStack() as home_cleanup,
            _runner._node_tmp_dir(effective_run_id, mcp_node_id) as tmp_path,
            _runner.host_engine_tools(mcp_config, workspace_root) as engine_tools,
        ):
            if run_id is None:
                home_cleanup.callback(_runner.cleanup_run_home_dirs, effective_run_id)
            mcp_path = _runner.write_mcp_config_file(mcp_config, tmp_path, engine_tools.socket_path)
            cmd = self.build_agent_router_command(
                mcp_config_path=mcp_path,
                model_id=model_id,
                context=node.context,
                predecessor_session_id=predecessor_session_id,
                prompt=prompt,
                isolate=_isolation_requested(
                    pipeline_config, self.capabilities.supports_session_control
                ),
                tools=effective_tools(pipeline_config, node),
                mcp_servers=tuple(agent_context.mcp_servers),
                instructions_path=agent_context.write_instructions(tmp_path),
            )

            # An executed agent_router branch invokes the same AI tool CLI an agent node
            # does, so it crosses the same boundary under the same explicit
            # network and credential grants.
            agent_router_policy = _runner._agent_extension_policy(
                workspace_root=workspace_root,
                exec_cwd=exec_cwd,
                ai_tool=pipeline_config.ai_tool,
                pipeline_id=pipeline_id,
                # REQ-PIPELINE-088: same cache_ttl resolution/injection as an
                # agent node -- an agent_router node is an AI-invoking node type too.
                injected_env={
                    **self.agent_router_cache_env(node, pipeline_config, engine_default_cache_ttl),
                    **_isolation_env(
                        _isolation_requested(
                            pipeline_config, self.capabilities.supports_session_control
                        )
                    ),
                }
                or None,
                writable_paths=(tmp_path,),
                db_path=db_path,
                run_id=effective_run_id,
                node_run_id=node_run_id,
            ).with_socket_binds({engine_tools.socket_path: engine_tools.socket_path})
            home_cleanup.enter_context(_following_host_login(agent_router_policy))
            _capture_invocation_snapshot(db_path, node_run_id, cmd, agent_router_policy)
            with _runner._usage_recorded_when_the_call_is_ended(
                db_path, run_id, node.id, node_run_id, invocation_kind=invocation_kind
            ):
                result = _runner.run_extension(
                    cmd, agent_router_policy, enforced=_runner._sandbox_enforced(workspace_root)
                )

        stdout = result.stdout or ""
        _runner._record_node_run_usage(
            db_path,
            run_id,
            node.id,
            node_run_id,
            _parse_completed_output_usage(stdout),
            invocation_kind=invocation_kind,
            outcome_status="error" if result.returncode != 0 else "success",
        )
        result_text, _envelope_session_id = _parse_json_result_envelope(stdout)
        branch_text = result_text if result_text is not None else stdout

        if result.returncode != 0:
            output = branch_text + (result.stderr or "")
            _runner._check_extension_failure_cause(
                node.id, result.returncode, output, result.stderr or ""
            )
            raise NodeExecutionError(
                f"Agent router node '{node.id}' exited with code {result.returncode}: {output}"
            )

        return parse_branch_key(branch_text, branch_keys)


class ClaudeCompatibleCliBackend(ClaudeCodeBackend):
    """Claude-shaped CLI under another executable name (runtime fallback).

    Reproduces the pre-backend behaviour for an unregistered executable: the
    Claude argv, with session control and the OAuth grant switched off.
    """

    capabilities = BackendCapabilities(
        records_sessions=True,
        requires_agent_directory=True,
        supports_session_control=False,
        grants_oauth_session=False,
        execution="subprocess",
    )

    def __init__(self, executable: str) -> None:
        self.name = executable
        self.executable = executable


set_execution_fallback(ClaudeCompatibleCliBackend)
