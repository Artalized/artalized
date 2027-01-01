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

"""REQ-PIPELINE-093 AC-001/AC-003: no ``ai_tool`` name comparisons in runner or engine."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

_PACKAGE = Path(__file__).resolve().parent.parent / "artalized_pipeline"


def _ends_in_ai_tool(node: ast.AST) -> bool:
    if isinstance(node, ast.Attribute):
        return node.attr.endswith("ai_tool")
    if isinstance(node, ast.Name):
        return node.id.endswith("ai_tool")
    return False


def _is_name_literal(node: ast.AST) -> bool:
    if isinstance(node, ast.Constant):
        return isinstance(node.value, str)
    if isinstance(node, ast.Name):
        return node.id.endswith("_AI_TOOL")
    if isinstance(node, (ast.Tuple, ast.List, ast.Set)):
        return bool(node.elts) and all(_is_name_literal(element) for element in node.elts)
    return False


def _offending_lines(source_file: Path) -> list[int]:
    tree = ast.parse(source_file.read_text())
    offending: list[int] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Compare):
            continue
        operands = [node.left, *node.comparators]
        has_ai_tool = any(_ends_in_ai_tool(operand) for operand in operands)
        has_literal = any(_is_name_literal(operand) for operand in operands)
        if has_ai_tool and has_literal:
            offending.append(node.lineno)
    return offending


@pytest.mark.parametrize("module", ["runner.py", "engine.py"])
def test_no_ai_tool_name_comparisons(module: str) -> None:
    assert _offending_lines(_PACKAGE / module) == []


def test_guard_detects_a_comparison(tmp_path: Path) -> None:
    sample = tmp_path / "sample.py"
    sample.write_text(
        "def f(config):\n"
        "    if config.ai_tool == 'claude':\n        pass\n"
        "    if config.ai_tool in ('a', 'b'):\n        pass\n"
        "    if 'ai_tool' in config:\n        pass\n"
    )
    assert _offending_lines(sample) == [2, 4]
