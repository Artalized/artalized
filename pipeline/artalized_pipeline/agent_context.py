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

"""Resolves the context an ``agent_environment: isolated`` pipeline opts back in.

An isolated AI-tool session loads nothing ambient. A pipeline or node may still
declare ``mcp_servers`` (names of MCP servers configured for the workspace or
the user) and ``instruction_files`` (workspace files by path or glob) that the
session does load (REQ-PIPELINE-085). Startup validation and the assistant
backend both call this module, so what a declaration resolves to -- and what
makes it invalid -- is decided in exactly one place.

``context_sources`` names workspace-context presets (``project_memory``,
``local_memory``, ``rules``) that resolve leniently next to the strict
``instruction_files``: a preset whose files are absent loads nothing, and a
match that escapes the workspace through a symlink is skipped. Files reached
through the memory presets have the tool-managed blocks removed.
``optional_instruction_files`` entries resolve just as leniently and render
after every preset and ``instruction_files`` file (REQ-PIPELINE-150). Every
loaded ``.md`` file has its YAML frontmatter removed.

The strict resolvers raise :class:`AgentContextError` naming the offending entry.
"""

import json
import re
from dataclasses import dataclass
from pathlib import Path

from .offered_context import estimate_tokens
from .repository_types import ReachScope

# The engine's own MCP server key in every node's ``--mcp-config``; a declared
# server of the same name would replace it.
RESERVED_MCP_SERVER_NAME = "artalized"

WORKSPACE_MCP_CONFIG_FILENAME = ".mcp.json"
USER_MCP_CONFIG_FILENAME = ".claude.json"


# Named workspace-context presets, in canonical order (also the attribution order).
# No preset names a location outside the workspace, and there is deliberately no
# user-level preset: ``~/.claude/CLAUDE.md`` is never loadable by name.
CONTEXT_PRESETS: dict[str, tuple[str, ...]] = {
    "project_memory": ("CLAUDE.md", ".claude/CLAUDE.md"),
    "local_memory": ("CLAUDE.local.md",),
    "rules": (".claude/rules/**/*.md",),
}

# Presets whose files have the tool-managed blocks removed.
MANAGED_BLOCK_PRESETS = frozenset({"project_memory", "local_memory"})

#: A marker line of a block a tool manages inside a memory file, whatever the tool is named.
_MANAGED_OPENING = re.compile(r"<!-- >>> (?P<tool>[A-Za-z0-9_.-]+) managed >>> -->")
_MANAGED_CLOSING = re.compile(r"<!-- <<< (?P<tool>[A-Za-z0-9_.-]+) managed <<< -->")

NOTE_MANAGED_BLOCK_EXCLUDED = "managed_block_excluded"
NOTE_UNPAIRED_MANAGED_MARKER = "unpaired_managed_marker"
SKIP_RESOLVES_OUTSIDE_WORKSPACE = "resolves_outside_workspace"

# The kinds of context source; a source is named ``<kind>:<preset or entry>``.
PRESET_SOURCE_KIND = "preset"
FILE_SOURCE_KIND = "file"
OPTIONAL_SOURCE_KIND = "optional"
PRESET_SOURCE_PREFIX = f"{PRESET_SOURCE_KIND}:"
FILE_SOURCE_PREFIX = f"{FILE_SOURCE_KIND}:"
OPTIONAL_SOURCE_PREFIX = f"{OPTIONAL_SOURCE_KIND}:"

FRONTMATTER_DELIMITER = "---"


class AgentContextError(ValueError):
    """A declared MCP server, context source or instruction-file entry cannot be resolved."""


def _read_json_object(path: Path) -> dict:
    """Return the JSON object stored at ``path``; ``{}`` when absent, unreadable or not an object."""
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return {}
    return data if isinstance(data, dict) else {}


def _server_map(container: object) -> dict[str, dict]:
    """Return ``container['mcpServers']`` when it is a mapping of server definitions."""
    if not isinstance(container, dict):
        return {}
    servers = container.get("mcpServers")
    if not isinstance(servers, dict):
        return {}
    return {
        name: definition for name, definition in servers.items() if isinstance(definition, dict)
    }


def _user_mcp_servers(workspace: Path) -> dict[str, dict]:
    """Servers the user configured: ``~/.claude.json``'s top level plus this workspace's project entry."""
    user_config = _read_json_object(Path.home() / USER_MCP_CONFIG_FILENAME)
    servers = _server_map(user_config)
    projects = user_config.get("projects")
    if isinstance(projects, dict):
        servers.update(_server_map(projects.get(str(workspace.resolve()))))
    return servers


def configured_mcp_servers(workspace: Path) -> dict[str, dict]:
    """Every MCP server a declaration may name, by name.

    The workspace's ``.mcp.json`` wins over a same-named user server, so a
    project can pin its own definition.
    """
    servers = _user_mcp_servers(workspace)
    servers.update(_server_map(_read_json_object(workspace / WORKSPACE_MCP_CONFIG_FILENAME)))
    return servers


def resolve_mcp_servers(names: tuple[str, ...], workspace: Path) -> dict[str, dict]:
    """Return the definition of every declared server, keyed by name, in declaration order.

    Raises:
        AgentContextError: For the reserved engine server name, or a name
            configured in neither the workspace's ``.mcp.json`` nor the user's
            ``~/.claude.json``.
    """
    configured = configured_mcp_servers(workspace)
    resolved: dict[str, dict] = {}
    for name in names:
        if name == RESERVED_MCP_SERVER_NAME:
            raise AgentContextError(
                f"mcp server '{name}' is the engine's own server and cannot be declared"
            )
        if name not in configured:
            raise AgentContextError(
                f"mcp server '{name}' is not configured in the workspace's "
                f"{WORKSPACE_MCP_CONFIG_FILENAME} or the user's ~/{USER_MCP_CONFIG_FILENAME}"
            )
        resolved[name] = configured[name]
    return resolved


def _refuse_escaping_entry(entry: str) -> None:
    """Refuse an entry that names a location outside the workspace by its spelling alone."""
    entry_path = Path(entry)
    if entry_path.is_absolute() or ".." in entry_path.parts:
        raise AgentContextError(
            f"instruction file '{entry}' must be a workspace-relative path or glob "
            f"with no '..' segment"
        )


def _resolve_entry_strict(entry: str, scope: ReachScope) -> tuple[Path, ...]:
    """Return the files one explicit entry matches; refuse an escaping or empty entry.

    A match may resolve into a root the node's grants occupy (a repository the node is
    granted, REQ-PIPELINE-153); any other resolution outside the workspace is refused,
    naming the file and where it resolves.
    """
    _refuse_escaping_entry(entry)
    matches = [candidate for candidate in scope.workspace_root.glob(entry) if candidate.is_file()]
    if not matches:
        raise AgentContextError(f"instruction file '{entry}' matches no file in the workspace")
    for match in matches:
        resolved = match.resolve()
        if not scope.contains(resolved):
            raise AgentContextError(
                f"instruction file '{entry}' matches "
                f"'{match.relative_to(scope.workspace_root).as_posix()}', which resolves "
                f"outside the workspace, to {resolved}{scope.refusal_detail(match)}"
            )
    return tuple(sorted(matches))


def resolve_instruction_files(entries: tuple[str, ...], scope: ReachScope) -> tuple[Path, ...]:
    """Return the files the declared entries match, sorted and de-duplicated.

    Each entry is a workspace-relative path or glob (``**`` included). A match
    that resolves outside the workspace -- through a symlink -- is refused unless the
    scope reaches it (REQ-PIPELINE-153); an entry that matches no file is refused.

    Raises:
        AgentContextError: Naming the first entry that escapes the workspace or
            matches nothing.
    """
    resolved: set[Path] = set()
    for entry in entries:
        resolved.update(_resolve_entry_strict(entry, scope))
    return tuple(sorted(resolved))


def _read_instruction_text(path: Path) -> str:
    """The file's text as it enters a prompt: frontmatter removed from ``.md`` files."""
    content = path.read_text(encoding="utf-8")
    return strip_frontmatter(content) if path.suffix == ".md" else content


def render_instruction_files(paths: tuple[Path, ...], workspace: Path) -> str:
    """Concatenate the files' content, each under a heading naming its workspace path."""
    workspace_root = workspace.resolve()
    sections = [
        f"# {path.relative_to(workspace_root).as_posix()}\n\n{_read_instruction_text(path)}"
        for path in paths
    ]
    return "\n\n".join(sections)


@dataclass(frozen=True)
class ResolvedFile:
    """One context file, with every source that reached it."""

    path: Path
    sources: tuple[str, ...]
    strip_managed: bool


@dataclass(frozen=True)
class SkippedMatch:
    """A preset match that was left out rather than loaded."""

    source: str
    path: str
    reason: str


@dataclass(frozen=True)
class ResolvedSource:
    """The files one source loaded and skipped.

    A source is ``preset:<name>``, ``file:<entry>`` or ``optional:<entry>``.
    """

    source: str
    files: tuple[Path, ...]
    skipped: tuple[SkippedMatch, ...]


@dataclass(frozen=True)
class ResolvedContext:
    """Everything a node's context declaration resolves to."""

    sources: tuple[ResolvedSource, ...]
    files: tuple[ResolvedFile, ...]


@dataclass(frozen=True)
class RenderedSection:
    """One file's rendered prompt section and the sources that reached it."""

    path: str
    sources: tuple[str, ...]
    text: str
    note: str | None


def validate_context_source_names(names: tuple[str, ...]) -> None:
    """Refuse a context source name that is not a known preset.

    Raises:
        AgentContextError: Naming the unknown source and the known presets.
    """
    for name in names:
        if name not in CONTEXT_PRESETS:
            raise AgentContextError(
                f"context source '{name}' is not a known preset; "
                f"known presets: {', '.join(CONTEXT_PRESETS)}"
            )


def resolve_context_sources(
    presets: tuple[str, ...], scope: ReachScope
) -> tuple[ResolvedSource, ...]:
    """Resolve preset names leniently, in canonical preset order.

    A pattern matching nothing contributes nothing. A match whose real path is outside
    the scope is skipped and reported, never loaded and never refused.

    Raises:
        AgentContextError: For a name that is not a known preset.
    """
    validate_context_source_names(presets)
    return tuple(
        _resolve_lenient(f"{PRESET_SOURCE_PREFIX}{name}", patterns, scope)
        for name, patterns in CONTEXT_PRESETS.items()
        if name in presets
    )


def _resolve_lenient(source: str, patterns: tuple[str, ...], scope: ReachScope) -> ResolvedSource:
    """Load every in-scope file the patterns match; skip and report symlink escapes."""
    loaded: set[Path] = set()
    skipped: list[SkippedMatch] = []
    for pattern in patterns:
        for candidate in scope.workspace_root.glob(pattern):
            if not candidate.is_file():
                continue
            if scope.contains(candidate.resolve()):
                loaded.add(candidate)
            else:
                skipped.append(
                    SkippedMatch(
                        source=source,
                        path=candidate.relative_to(scope.workspace_root).as_posix(),
                        reason=SKIP_RESOLVES_OUTSIDE_WORKSPACE,
                    )
                )
    return ResolvedSource(
        source=source,
        files=tuple(sorted(loaded)),
        skipped=tuple(sorted(skipped, key=lambda match: match.path)),
    )


def resolve_optional_instruction_files(
    entries: tuple[str, ...], scope: ReachScope
) -> tuple[ResolvedSource, ...]:
    """Resolve ``optional_instruction_files`` entries leniently, in declaration order.

    An entry matching nothing loads nothing; a match whose real path is outside the
    scope is skipped and reported.

    Raises:
        AgentContextError: For an absolute entry or one with a ``..`` segment.
    """
    resolved_sources: list[ResolvedSource] = []
    for entry in entries:
        _refuse_escaping_entry(entry)
        source = f"{OPTIONAL_SOURCE_PREFIX}{entry}"
        resolved_sources.append(_resolve_lenient(source, (entry,), scope))
    return tuple(resolved_sources)


def resolve_agent_context_files(
    presets: tuple[str, ...],
    entries: tuple[str, ...],
    scope: ReachScope,
    *,
    optional_entries: tuple[str, ...] = (),
) -> ResolvedContext:
    """Resolve presets (lenient), entries (strict) and optional entries (lenient).

    Files reached by a preset or an entry come first, then files only an optional
    entry reached; each group is in path order. A file reached by several sources
    is listed once; its ``sources`` follow the canonical order (presets, entries,
    optional entries, each in declaration order). The managed block is stripped
    whenever a managed-block preset reached the file.

    Raises:
        AgentContextError: For an unknown preset, or an explicit entry that
            escapes the workspace or matches nothing.
    """
    sources = list(resolve_context_sources(presets, scope))
    for entry in entries:
        matches = _resolve_entry_strict(entry, scope)
        sources.append(
            ResolvedSource(source=f"{FILE_SOURCE_PREFIX}{entry}", files=matches, skipped=())
        )

    required_paths = {path for resolved_source in sources for path in resolved_source.files}
    sources.extend(resolve_optional_instruction_files(optional_entries, scope))

    reached_by: dict[Path, list[str]] = {}
    for resolved_source in sources:
        for path in resolved_source.files:
            reached_by.setdefault(path, []).append(resolved_source.source)

    managed_sources = {f"{PRESET_SOURCE_PREFIX}{name}" for name in MANAGED_BLOCK_PRESETS}
    files = tuple(
        ResolvedFile(
            path=path,
            sources=tuple(reached_by[path]),
            strip_managed=any(source in managed_sources for source in reached_by[path]),
        )
        for path in sorted(reached_by, key=lambda path: (path not in required_paths, path))
    )
    return ResolvedContext(sources=tuple(sources), files=files)


def strip_managed_block(text: str) -> tuple[str, str | None]:
    """Remove every complete managed block (marker lines included).

    Returns the text and a note: ``managed_block_excluded`` when a block was
    removed, ``unpaired_managed_marker`` (text unchanged) when a marker has no
    partner, ``None`` when the text carries no marker.
    """
    kept: list[str] = []
    open_tool: str | None = None
    removed_block = False
    unpaired = False
    for line in text.splitlines(keepends=True):
        marker = line.rstrip()
        opening = _MANAGED_OPENING.fullmatch(marker)
        closing = _MANAGED_CLOSING.fullmatch(marker)
        if opening is not None and open_tool is None:
            open_tool = opening["tool"]
        elif closing is not None:
            if closing["tool"] == open_tool:
                open_tool = None
                removed_block = True
            else:
                unpaired = True
        elif open_tool is None:
            kept.append(line)
    if unpaired or open_tool is not None:
        return text, NOTE_UNPAIRED_MANAGED_MARKER
    if removed_block:
        return "".join(kept), NOTE_MANAGED_BLOCK_EXCLUDED
    return text, None


def strip_frontmatter(text: str) -> str:
    """Remove a leading YAML frontmatter block.

    The block runs from a first line that is exactly ``---`` through the next
    such line. Without that closing line the text is returned unchanged.
    """
    lines = text.splitlines(keepends=True)
    if not lines or lines[0].rstrip("\r\n") != FRONTMATTER_DELIMITER:
        return text
    for index, line in enumerate(lines[1:], start=1):
        if line.rstrip("\r\n") == FRONTMATTER_DELIMITER:
            return "".join(lines[index + 1 :])
    return text


def render_context_sections(
    resolved: ResolvedContext, workspace: Path
) -> tuple[RenderedSection, ...]:
    """Render each file as ``# <relative path>`` plus its content.

    Frontmatter is removed from ``.md`` files, and the managed block where due.
    """
    workspace_root = workspace.resolve()
    sections: list[RenderedSection] = []
    for context_file in resolved.files:
        relative_path = context_file.path.relative_to(workspace_root).as_posix()
        content = _read_instruction_text(context_file.path)
        note = None
        if context_file.strip_managed:
            content, note = strip_managed_block(content)
        sections.append(
            RenderedSection(
                path=relative_path,
                sources=context_file.sources,
                text=f"# {relative_path}\n\n{content}",
                note=note,
            )
        )
    return tuple(sections)


def join_sections(sections: tuple[RenderedSection, ...]) -> str:
    """Join rendered sections into the prompt text the session receives."""
    return "\n\n".join(section.text for section in sections)


def build_source_report(
    resolved: ResolvedContext,
    sections: tuple[RenderedSection, ...],
    levels: dict[str, str | None],
) -> tuple[dict, ...]:
    """Attribute each rendered file's tokens to the first source that reached it.

    One entry per declared source in canonical order. A file reached by a later
    source too is listed there with ``tokens: 0`` and ``attributed_to`` naming the
    first, so the per-source figures sum to the rendered text exactly. A preset
    or optional entry that loaded nothing still appears (zero tokens, no files).
    ``levels`` maps each source kind (``*_SOURCE_KIND``) to the level the
    declaring field was set at.
    """
    workspace_relative = {
        context_file.path: section
        for context_file, section in zip(resolved.files, sections, strict=True)
    }
    report: list[dict] = []
    for source in resolved.sources:
        kind = source.source.partition(":")[0]
        file_entries: list[dict] = []
        for path in source.files:
            section = workspace_relative[path]
            first_source = section.sources[0]
            owned = first_source == source.source
            file_entries.append(
                {
                    "path": section.path,
                    "tokens": estimate_tokens(section.text) if owned else 0,
                    "note": section.note,
                    "attributed_to": None if owned else first_source,
                }
            )
        report.append(
            {
                "source": source.source,
                "level": levels.get(kind),
                "tokens": sum(entry["tokens"] for entry in file_entries),
                "files": file_entries,
                "skipped": [
                    {"path": match.path, "reason": match.reason} for match in source.skipped
                ],
            }
        )
    return tuple(report)
