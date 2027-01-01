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

"""Administration classifier for agent tool calls (REQ-PLATFORM-062).

A deterministic, ordered rule table decides whether one recorded tool call is
workflow administration (git, gh, branch/worktree handling, progress and
feedback bookkeeping, input reading, CLI discovery) or task work. First match
wins; every classification keeps the recorded call as evidence. Stdlib only.
"""

from __future__ import annotations

import json
import re
from typing import Any, NamedTuple

from improver_trace import _GH_PR_CREATE

KIND_ADMINISTRATION = "administration"
KIND_TASK = "task"
CATEGORIES = (
    "git",
    "gh",
    "worktree_branch",
    "progress",
    "feedback_state",
    "input_reading",
    "cli_discovery",
)
_EVIDENCE_CHARS = 200
_FILE_TOOLS = frozenset({"Read", "Write", "Edit", "MultiEdit"})
_TOOL_LINE = re.compile(r"^\[tool\]\s+(\S+)(?:\s+(.*))?$", re.DOTALL)


class Rule(NamedTuple):
    rule_id: str
    category: str
    scope: str  # "bash", "file", "tool" or "any"
    pattern: re.Pattern


_WORKTREE_BRANCH = re.compile(
    r"\bgit\s+(?:-C\s+\S+\s+)?(?:worktree\b|checkout\s+-b\b|switch\b|branch\b)"
)
_GIT = re.compile(r"(?:^|[;&|]\s*|\s)git\s")
_GH = re.compile(r"(?:^|[;&|]\s*|\s)gh\s")
# Framework-neutral conventions only (REQ-PLATFORM-052 AC 9): the improver
# targets any pipeline, so a rule names a convention (a CLI's ``progress``
# subcommand, a hidden tool directory's ``state/``), never one framework.
_PROGRESS = re.compile(r"progress\.md|tasks/task-\d+\.md")
_PROGRESS_CLI = re.compile(r"(?:^|[;&|]\s*)(?:\S*/)?[\w.-]+\s+progress\s+[\w-]+")
_FEEDBACK_STATE = re.compile(
    r"feedback\.md|(?:^|/)review/[^/\s]+\.md|(?<![\w.])\.[\w-]+/state\b|orchestrator[-_]state"
)
_READ_INPUT = re.compile(r"^(?:mcp__[^\s]*__)?read_input$")
_TOOL_SEARCH = re.compile(r"^ToolSearch$")
_DISCOVERY = re.compile(
    r"--help\b|(?:^|[;&|]\s*)which\s|command\s+-v\b|ls\s+\S*\.venv/bin|(?:^|[;&|]\s*)type\s+-a\b"
)

# Ordered: the worktree/branch rule must precede the generic git rule, and the
# gh rule reuses improver_trace's PR-create pattern where they overlap.
RULES: tuple[Rule, ...] = (
    Rule("input_reading.tool", "input_reading", "tool", _READ_INPUT),
    Rule("cli_discovery.tool_search", "cli_discovery", "tool", _TOOL_SEARCH),
    Rule("worktree_branch.git", "worktree_branch", "bash", _WORKTREE_BRANCH),
    Rule("gh.pr_create", "gh", "bash", _GH_PR_CREATE),
    Rule("gh.cli", "gh", "bash", _GH),
    Rule("git.cli", "git", "bash", _GIT),
    Rule("progress.any", "progress", "any", _PROGRESS),
    Rule("progress.cli", "progress", "bash", _PROGRESS_CLI),
    Rule("feedback_state.any", "feedback_state", "any", _FEEDBACK_STATE),
    Rule("cli_discovery.bash", "cli_discovery", "bash", _DISCOVERY),
)


class Classification(dict):
    """``{"kind", "category", "rule", "evidence"}`` mapping."""


def _input_text(tool_input: Any) -> str:
    if tool_input is None:
        return ""
    if isinstance(tool_input, str):
        return tool_input
    return json.dumps(tool_input, sort_keys=True, default=str)


def _surface(tool_name: str, tool_input: Any, scope: str) -> str | None:
    """Return the text a rule of ``scope`` examines, or ``None`` when out of scope."""
    if scope == "tool":
        return tool_name
    if scope == "bash":
        if tool_name != "Bash":
            return None
        if isinstance(tool_input, dict):
            return str(tool_input.get("command", ""))
        return _input_text(tool_input)
    if scope == "any" and (tool_name == "Bash" or tool_name in _FILE_TOOLS):
        return _input_text(tool_input)
    return None


def classify_call(tool_name: str, tool_input: Any = None) -> Classification:
    """Classify one tool call as administration (with category) or task work."""
    evidence = {"tool": tool_name, "input": _input_text(tool_input)[:_EVIDENCE_CHARS]}
    result = Classification(kind=KIND_TASK, category=None, rule="task.default", evidence=evidence)
    for rule in RULES:
        text = _surface(tool_name, tool_input, rule.scope)
        if text is not None and rule.pattern.search(text):
            result = Classification(
                kind=KIND_ADMINISTRATION,
                category=rule.category,
                rule=rule.rule_id,
                evidence=evidence,
            )
            break
    return result


def parse_tool_chunk(text: str) -> tuple[str, Any] | None:
    """Parse a rendered ``[tool] <name> <json input>`` chunk; others return ``None``."""
    if not isinstance(text, str) or text.startswith("[tool result]"):
        return None
    match = _TOOL_LINE.match(text.strip())
    if match is None:
        return None
    name, raw_input = match.group(1), match.group(2)
    parsed: Any = None
    if raw_input:
        try:
            parsed = json.loads(raw_input)
        except ValueError:
            parsed = raw_input
    return name, parsed


def classify_calls(calls: list[tuple[str, Any]]) -> list[Classification]:
    """Classify each ``(tool_name, tool_input)`` call in order."""
    return [classify_call(name, tool_input) for name, tool_input in calls]


def administration_list(classifications: list[Classification]) -> dict[str, Any]:
    """Return only the administration entries (with evidence) and per-category counts."""
    entries = [item for item in classifications if item["kind"] == KIND_ADMINISTRATION]
    counts: dict[str, int] = {}
    for item in entries:
        counts[item["category"]] = counts.get(item["category"], 0) + 1
    return {"entries": entries, "counts": counts}
