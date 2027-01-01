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
"""Static guard: no test starts a child on a pipe that may go unread (REQ-CI-008).

A child connected to ``subprocess.PIPE`` blocks on its own write once the OS pipe buffer
is full. Every ``Popen(...)`` call under ``pipeline/tests``, ``server/tests``,
``cli/tests`` and ``tests`` that passes ``stdout=PIPE`` or ``stderr=PIPE`` is therefore
flagged. ``subprocess.run`` and ``check_output`` are not: they drain through
``communicate()``. Start a long-lived child with
``artalized_pipeline.drained_process.DrainedProcess``, or send its output to a file or
``subprocess.DEVNULL``.

A pipe that is fully drained, or whose output is bounded well below the pipe buffer, is
exempted by a comment with a non-empty reason::

    # unread-pipe-ok: <reason>

The comment sits on any line the ``Popen(...)`` call spans, or on the line directly
above it.
"""

from __future__ import annotations

import ast
import io
import re
import tokenize
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCANNED_TREES = ("pipeline/tests", "server/tests", "cli/tests", "tests")
_SKIPPED_DIRS = {".venv", "__pycache__", "node_modules"}
_MARKER = re.compile(r"#\s*unread-pipe-ok:\s*\S")


def _is_named(node: ast.expr, name: str) -> bool:
    if isinstance(node, ast.Attribute):
        return node.attr == name
    return isinstance(node, ast.Name) and node.id == name


def find_unread_pipes(source: str, path: str) -> list[str]:
    """``path:line`` for every unexempted piped ``Popen`` call in ``source``."""
    exempt_lines = {
        token.start[0]
        for token in tokenize.generate_tokens(io.StringIO(source).readline)
        if token.type == tokenize.COMMENT and _MARKER.match(token.string)
    }
    findings = []
    for node in ast.walk(ast.parse(source, path)):
        if not (isinstance(node, ast.Call) and _is_named(node.func, "Popen")):
            continue
        piped = any(
            keyword.arg in ("stdout", "stderr") and _is_named(keyword.value, "PIPE")
            for keyword in node.keywords
        )
        if piped and exempt_lines.isdisjoint(range(node.lineno - 1, node.end_lineno + 1)):
            findings.append((node.lineno, f"{path}:{node.lineno}"))
    return [finding for _, finding in sorted(findings)]


def scan_tree(root: Path) -> list[str]:
    findings: list[str] = []
    for tree in _SCANNED_TREES:
        for path in sorted((root / tree).rglob("*.py")):
            relative = path.relative_to(root)
            if _SKIPPED_DIRS.isdisjoint(relative.parts):
                source = path.read_text(encoding="utf-8")
                findings += find_unread_pipes(source, relative.as_posix())
    return findings


@pytest.mark.parametrize(
    "call",
    [
        "subprocess.Popen(cmd, stdout=subprocess.PIPE)",
        "subprocess.Popen(cmd, stderr=subprocess.PIPE)",
        "Popen(cmd, stdout=PIPE)",
        "subprocess.Popen(cmd, stdout=subprocess.PIPE)  # unread-pipe-ok:",
    ],
)
def test_an_unexempted_pipe_is_flagged_with_its_file_and_line(call: str) -> None:
    source = f"import subprocess\n{call}\n"

    assert find_unread_pipes(source, "harness.py") == ["harness.py:2"]


@pytest.mark.parametrize(
    "source",
    [
        "subprocess.Popen(cmd, stdout=tempfile.TemporaryFile(), stderr=log)",
        "subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)",
        "subprocess.Popen(cmd, stdout=subprocess.PIPE)  # unread-pipe-ok: one line",
        "# unread-pipe-ok: one line\nsubprocess.Popen(cmd, stdout=subprocess.PIPE)",
        "subprocess.Popen(\n    cmd,\n    stdout=subprocess.PIPE,  # unread-pipe-ok: one line\n)",
        "subprocess.run(cmd, stdout=subprocess.PIPE)",
        "subprocess.check_output(cmd, stderr=subprocess.PIPE)",
    ],
)
def test_a_redirected_or_exempted_child_passes(source: str) -> None:
    assert find_unread_pipes(source, "harness.py") == []


def test_real_tree_starts_no_child_on_an_unread_pipe() -> None:
    findings = scan_tree(_REPO_ROOT)

    assert findings == [], "unexempted piped Popen (see module docstring):\n" + "\n".join(findings)
