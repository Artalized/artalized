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

"""File effects a scripted mock agent leaves, so a stub run exercises the checks that follow it.

A flat workflow's agent unit declares ``mock_effect`` (the files it writes, the sections it fills,
the frontmatter it sets). The generator projects that into an ``effect`` step of the unit's mock
workflow, and this module applies it: it creates or completes the file deterministically, never
touches content it did not declare, and resolves ``${NAME}`` in the path from the ``name: value``
lines of the node's input. A relative path is resolved against ``base`` when one is given, else against the
directory the agent started in (the node's ``working_directory``, REQ-PIPELINE-126).

An exercise's preparation hook can also script what a real agent does to a repository: an effect with
``content`` writes the file's full text (a resolved conflict), and an effect with ``git`` runs git
commands in the agent's directory (stage the resolved file, continue the rebase).
"""

from __future__ import annotations

import os
import re
import subprocess
from collections.abc import Mapping
from pathlib import Path
from typing import TypedDict

_INPUT_LINE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*):\s*(.*)$")
_FRONTMATTER = re.compile(r"\A---\n(.*?)\n---\n", re.DOTALL)
EFFECT_TOOL = "mock_effect"


class EffectError(Exception):
    """A scripted effect that could not be applied, with the reason."""


class Effect(TypedDict, total=False):
    """The declared shape of a ``mock_effect`` step; :func:`parse_effect` builds it from the step's arguments."""

    path: str
    base: str
    content: str
    frontmatter: dict[str, object]
    sections: list[str]
    git: list[list[str]]


def _list_field(name: str, value: object) -> list[object]:
    if not isinstance(value, list):
        raise EffectError(f"the effect field '{name}' must be a list, not {type(value).__name__}")
    return value


def parse_effect(arguments: Mapping[str, object]) -> Effect:
    """Return the effect a step's untyped ``arguments`` describe, refusing a field of the wrong shape.

    An effect that names neither a ``path`` nor ``git`` commands is refused too.
    An empty ``base``, ``frontmatter``, ``sections`` or ``git`` counts as not given, except that
    ``git`` stays present, because its presence makes the step a git effect.
    """
    if "path" not in arguments and "git" not in arguments:
        raise EffectError("the effect names neither a 'path' nor 'git' commands")
    effect: Effect = {}
    if "path" in arguments:
        effect["path"] = str(arguments["path"])
    if "content" in arguments:
        effect["content"] = str(arguments["content"])
    if base := arguments.get("base"):
        effect["base"] = str(base)
    if frontmatter := arguments.get("frontmatter"):
        if not isinstance(frontmatter, dict):
            raise EffectError(
                "the effect field 'frontmatter' must be a mapping, "
                f"not {type(frontmatter).__name__}"
            )
        effect["frontmatter"] = {str(key): value for key, value in frontmatter.items()}
    if sections := arguments.get("sections"):
        effect["sections"] = [str(section) for section in _list_field("sections", sections)]
    if "git" in arguments:
        effect["git"] = [
            [str(argument) for argument in _list_field("git", command)]
            for command in _list_field("git", arguments["git"] or [])
        ]
    return effect


def input_values(input_content: str) -> dict[str, str]:
    """Return the ``name: value`` lines of a node's input, keyed by the upper-cased name."""
    values: dict[str, str] = {}
    for line in input_content.splitlines():
        match = _INPUT_LINE.match(line)
        if match:
            values[match.group(1).upper()] = match.group(2).strip()
    return values


def _set_frontmatter(text: str, frontmatter: dict[str, object]) -> str:
    match = _FRONTMATTER.match(text)
    lines = match.group(1).splitlines() if match else []
    body = text[match.end() :] if match else text
    for key, value in frontmatter.items():
        entry = f"{key}: {value}"
        index = next(
            (position for position, line in enumerate(lines) if line.startswith(f"{key}:")), None
        )
        if index is None:
            lines.append(entry)
        else:
            lines[index] = entry
    return "---\n" + "\n".join(lines) + "\n---\n" + body if lines else body


def apply_file_effect(effect: Effect) -> Path:
    """Create or complete the file ``effect`` names: the frontmatter keys, then each missing ``## section``."""
    if "${" in effect["path"]:
        raise EffectError(
            f"the effect path {effect['path']!r} names a variable the node input does not carry"
        )
    target = Path(effect["path"])
    base = effect.get("base", "")
    if base and not base.startswith("${") and not target.is_absolute():
        target = Path(base) / target
    target.parent.mkdir(parents=True, exist_ok=True)
    if "content" in effect:
        target.write_text(effect["content"], encoding="utf-8")
        return target
    text = target.read_text(encoding="utf-8") if target.exists() else f"# {target.stem}\n"
    if frontmatter := effect.get("frontmatter"):
        text = _set_frontmatter(text, frontmatter)
    for section in effect.get("sections", []):
        if not re.search(rf"^## {re.escape(section)}\s*$", text, re.MULTILINE):
            text = text.rstrip("\n") + f"\n\n## {section}\n\nmock {section.lower()} section\n"
    target.write_text(text, encoding="utf-8")
    return target


def apply_git_effect(effect: Effect) -> None:
    """Run each ``git`` argument list of ``effect`` in the agent's directory, never opening an editor."""
    environment = {**os.environ, "GIT_EDITOR": "true", "GIT_TERMINAL_PROMPT": "0"}
    for arguments in effect.get("git", []):
        completed = subprocess.run(
            ["git", *arguments],
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        if completed.returncode != 0:
            raise EffectError(
                f"git {' '.join(arguments)} failed with exit code "
                f"{completed.returncode}: {(completed.stdout + completed.stderr).strip()}"
            )


def apply_effect(arguments: Mapping[str, object]) -> None:
    """Apply one ``mock_effect`` step: its git commands when it declares ``git``, else its file effect."""
    effect = parse_effect(arguments)
    if "git" in effect:
        apply_git_effect(effect)
    else:
        apply_file_effect(effect)
