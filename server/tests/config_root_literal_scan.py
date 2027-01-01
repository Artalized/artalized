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
"""AST scan for paths built from a literal `.artalized` segment.

A project's configuration lives under `config_root()`, which may be outside the
repository. Code that builds a path from a literal `.artalized` segment assumes
the in-repo location, so the scan reports every such construction and the caller
compares the result with a reviewed allowlist.

A hit is a path construction that contains the literal segment: a `/` join, a
`Path(...)`, `PurePath(...)`, `os.path.join(...)` or `.joinpath(...)` call, a
`+` concatenation, or an f-string. Module-level string constants are resolved,
so `ROOT / CONFIG_DIRNAME` is a hit when `CONFIG_DIRNAME = ".artalized"`.
Docstrings and comments are not path constructions and are never reported.
"""

import ast
import re
from dataclasses import dataclass
from pathlib import Path

_LITERAL_SEGMENT = re.compile(r"(?:^|/)\.artalized(?:/|$)")
_PATH_CALL_NAMES = {"Path", "PurePath", "PurePosixPath", "join", "joinpath"}


@dataclass(frozen=True)
class LiteralHit:
    """One path construction that contains a literal `.artalized` segment."""

    path: str
    scope: str
    line: int

    @property
    def key(self) -> tuple[str, str]:
        return (self.path, self.scope)


def _module_constants(tree: ast.Module) -> dict[str, str]:
    """Collect module-level `NAME = "literal"` string assignments."""
    constants: dict[str, str] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant):
            if isinstance(node.value.value, str):
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        constants[target.id] = node.value.value
    return constants


def _literal_text(node: ast.expr, constants: dict[str, str]) -> str | None:
    """Return the string a node spells when it is a literal or a known constant."""
    text = None
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        text = node.value
    elif isinstance(node, ast.Name):
        text = constants.get(node.id)
    return text


def _has_segment(node: ast.expr, constants: dict[str, str]) -> bool:
    text = _literal_text(node, constants)
    return text is not None and _LITERAL_SEGMENT.search(text) is not None


def _is_path_call(node: ast.Call) -> bool:
    func = node.func
    name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", "")
    return name in _PATH_CALL_NAMES


def _fstring_has_segment(node: ast.JoinedStr) -> bool:
    return any(
        isinstance(part, ast.Constant)
        and isinstance(part.value, str)
        and _LITERAL_SEGMENT.search(part.value) is not None
        for part in node.values
    )


class _Collector(ast.NodeVisitor):
    def __init__(self, relative_path: str, constants: dict[str, str]) -> None:
        self._relative_path = relative_path
        self._constants = constants
        self._scope: list[str] = []
        self.hits: list[LiteralHit] = []

    def _record(self, node: ast.AST) -> None:
        scope = ".".join(self._scope) or "<module>"
        self.hits.append(LiteralHit(self._relative_path, scope, node.lineno))

    def _visit_scope(self, node: ast.AST, name: str) -> None:
        self._scope.append(name)
        self.generic_visit(node)
        self._scope.pop()

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self._visit_scope(node, node.name)

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self._visit_scope(node, node.name)

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        self._visit_scope(node, node.name)

    def visit_BinOp(self, node: ast.BinOp) -> None:
        if isinstance(node.op, (ast.Div, ast.Add)) and (
            _has_segment(node.left, self._constants) or _has_segment(node.right, self._constants)
        ):
            self._record(node)
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        if _is_path_call(node) and any(_has_segment(arg, self._constants) for arg in node.args):
            self._record(node)
        self.generic_visit(node)

    def visit_JoinedStr(self, node: ast.JoinedStr) -> None:
        # The pieces of an f-string are not re-scanned: one construction, one hit.
        if _fstring_has_segment(node):
            self._record(node)


def scan_source(source: str, relative_path: str) -> list[LiteralHit]:
    """Return the literal-`.artalized` path constructions in one module's source."""
    tree = ast.parse(source)
    collector = _Collector(relative_path, _module_constants(tree))
    collector.visit(tree)
    return collector.hits


def scan_tree(repository_root: Path, package_dirs: list[str]) -> list[LiteralHit]:
    """Scan every production module under the given package directories."""
    hits: list[LiteralHit] = []
    for package_dir in package_dirs:
        for module_path in sorted((repository_root / package_dir).rglob("*.py")):
            relative = module_path.relative_to(repository_root).as_posix()
            hits.extend(scan_source(module_path.read_text(encoding="utf-8"), relative))
    return hits
