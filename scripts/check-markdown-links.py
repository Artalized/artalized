#!/usr/bin/env python3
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

"""Verify that every relative link in git-tracked Markdown resolves to tracked content.

A target counts as resolved only when it names a tracked file or a directory that
contains tracked files. A link into a git-ignored or untracked path is therefore
broken on purpose: a fresh clone does not have it. External URLs, ``mailto:`` links
and pure ``#anchor`` links are ignored, as are links inside fenced code blocks and
inline code spans.

A checked or superseded acceptance criterion under ``requirements/`` is a fixed record
of delivered work that must not be edited, so links on those lines are skipped. Every
other line of a requirement file is checked.

A Markdown file that is a symbolic link is skipped: its text is checked at the file it points
to, from whose folder the relative links resolve. A target with a ``<placeholder>`` in it
names no file and is skipped as well.

Exit status is 0 when no link is broken and 1 otherwise.
"""

import argparse
import posixpath
import re
import subprocess
import sys
from pathlib import Path

_INLINE_LINK_RE = re.compile(r"\]\((<[^>]*>|[^)\s]*)(?:\s+(?:\"[^\"]*\"|'[^']*'))?\)")
_REFERENCE_DEFINITION_RE = re.compile(r"^\s{0,3}\[[^\]]+\]:\s*(<[^>]*>|\S+)")
_INLINE_CODE_RE = re.compile(r"`[^`]*`")
_FENCE_RE = re.compile(r"^\s*(```|~~~)")
_PLACEHOLDER_RE = re.compile(r"<[^>]+>")
_EXTERNAL_PREFIXES = ("http://", "https://", "mailto:", "ftp://", "tel:", "data:")
_REQUIREMENTS_PREFIX = "requirements/"
_CRITERIA_SECTIONS = ("Acceptance Criteria", "Amendments")
_SECTION_HEADING_RE = re.compile(r"^##\s+(.+?)\s*$")
_DELIVERED_CRITERION_RE = re.compile(r"^\s*- \[[xX-]\]\s")


def list_tracked_files(root: Path) -> list[str]:
    """Return every tracked path, relative to ``root`` with forward slashes."""
    result = subprocess.run(
        ["git", "ls-files", "-z"], cwd=root, capture_output=True, text=True, check=True
    )
    return [entry for entry in result.stdout.split("\0") if entry]


def extract_link_targets(markdown_text: str) -> list[tuple[int, str]]:
    """Return ``(line_number, raw_target)`` for every link outside code."""
    targets: list[tuple[int, str]] = []
    inside_fence = False
    for line_number, line in enumerate(markdown_text.splitlines(), start=1):
        if _FENCE_RE.match(line):
            inside_fence = not inside_fence
            continue
        if inside_fence:
            continue
        searchable = _INLINE_CODE_RE.sub("", line)
        for match in _INLINE_LINK_RE.finditer(searchable):
            targets.append((line_number, match.group(1)))
        definition = _REFERENCE_DEFINITION_RE.match(searchable)
        if definition:
            targets.append((line_number, definition.group(1)))
    return targets


def delivered_criterion_lines(markdown_text: str) -> set[int]:
    """Return the line numbers of checked or superseded criteria in a requirement file."""
    delivered: set[int] = set()
    inside_criteria = False
    for line_number, line in enumerate(markdown_text.splitlines(), start=1):
        heading = _SECTION_HEADING_RE.match(line)
        if heading:
            inside_criteria = heading.group(1) in _CRITERIA_SECTIONS
        elif inside_criteria and _DELIVERED_CRITERION_RE.match(line):
            delivered.add(line_number)
    return delivered


def resolve_target(source_file: str, raw_target: str) -> str | None:
    """Return the repo-relative path a target names, or ``None`` when it is not a file link."""
    target = raw_target.strip()
    if target.startswith("<") and target.endswith(">"):
        target = target[1:-1]
    if not target or target.startswith("#") or target.lower().startswith(_EXTERNAL_PREFIXES):
        return None
    target = target.split("#", 1)[0].split("?", 1)[0]
    if not target or _PLACEHOLDER_RE.search(target):
        return None
    if target.startswith("/"):
        resolved = posixpath.normpath(target.lstrip("/"))
    else:
        resolved = posixpath.normpath(posixpath.join(posixpath.dirname(source_file), target))
    return resolved


def is_tracked_target(resolved: str, tracked_files: set[str], tracked_directories: set[str]) -> bool:
    """Return whether ``resolved`` is a tracked file or a directory holding tracked files."""
    return resolved in tracked_files or resolved in tracked_directories


def collect_directories(tracked_files: list[str]) -> set[str]:
    """Return every directory that contains at least one tracked file."""
    directories: set[str] = set()
    for tracked in tracked_files:
        parent = posixpath.dirname(tracked)
        while parent and parent not in directories:
            directories.add(parent)
            parent = posixpath.dirname(parent)
    return directories


def find_broken_links(root: Path, absent_prefixes: list[str]) -> list[str]:
    """Return one ``BROKEN: file:line -> target`` message per unresolved link."""
    tracked_list = list_tracked_files(root)
    tracked_files = set(tracked_list)
    tracked_directories = collect_directories(tracked_list)
    broken: list[str] = []
    for markdown_file in sorted(path for path in tracked_list if path.endswith(".md")):
        file_path = root / markdown_file
        if file_path.is_symlink() or not file_path.is_file():
            continue
        text = file_path.read_text(encoding="utf-8", errors="replace")
        is_requirement = markdown_file.startswith(_REQUIREMENTS_PREFIX)
        skipped_lines = delivered_criterion_lines(text) if is_requirement else set()
        for line_number, raw_target in extract_link_targets(text):
            if line_number in skipped_lines:
                continue
            resolved = resolve_target(markdown_file, raw_target)
            if resolved is None:
                continue
            under_absent_prefix = any(
                resolved == prefix.rstrip("/") or resolved.startswith(prefix.rstrip("/") + "/")
                for prefix in absent_prefixes
            )
            if under_absent_prefix or not is_tracked_target(resolved, tracked_files, tracked_directories):
                broken.append(f"BROKEN: {markdown_file}:{line_number} -> {raw_target}")
    return broken


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="Repository root (default: cwd)")
    parser.add_argument(
        "--treat-absent",
        action="append",
        default=[],
        metavar="PREFIX",
        help="Repo-relative path prefix whose contents count as absent; repeatable",
    )
    arguments = parser.parse_args(argv)

    broken = find_broken_links(arguments.root.resolve(), arguments.treat_absent)
    for message in broken:
        print(message)
    if not broken:
        print("No broken Markdown links found.")
    return 1 if broken else 0


if __name__ == "__main__":
    sys.exit(main())
