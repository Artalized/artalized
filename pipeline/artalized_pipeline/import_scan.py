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

"""Static scan of the pack-local Python modules a node script imports (REQ-PIPELINE-148).

The Agent Watchdog repairs a helper file only when it knows the file exists. A node
script that reaches a defective module through a plain ``import`` (a sibling that
appends ``<pack>/projection/scripts`` to ``sys.path`` and imports from there, say)
names no helper in its text, so the repair has nothing to patch. This module finds
those modules the way the pack-root scan finds ``$ARTALIZED_PACK_ROOT/scripts/<file>``:
statically, deterministically and offline.

The scan parses each Python file with :mod:`ast`, follows ``import`` statements and
literal ``importlib.import_module("name")`` calls, and learns the directories a file
adds to ``sys.path`` from literal path expressions (string literals, ``Path(...)``,
``__file__``, ``.parent``, ``.parents[N]``, ``os.path`` helpers and the
``ARTALIZED_PACK_ROOT`` variable). Every directory and every module must lie inside
the pack root; standard-library, third-party and out-of-pack modules are never listed.
A dynamic import (``importlib`` or ``__import__`` with a computed name) is not
followed and is reported in :attr:`ImportScan.not_followed`.

It is a leaf module and imports nothing from the rest of the package.
"""

import ast
import os
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path

PACK_ROOT_VARIABLE = "ARTALIZED_PACK_ROOT"
_PATH_CONSTRUCTORS = {"Path", "PurePath", "PosixPath"}
_PATH_PASSTHROUGH_METHODS = {"resolve", "absolute", "expanduser"}
_OS_PATH_PASSTHROUGH = {"abspath", "realpath", "normpath"}
_DYNAMIC_IMPORT_NAMES = {"import_module", "__import__"}

PathValue = Path | str | None


@dataclass(frozen=True)
class ImportScan:
    """The outcome of one scan.

    ``modules`` maps a module's pack-relative path to its installed path, the
    roots themselves left out. ``not_followed`` lists each dynamic import as
    ``{"pack_path": <file>, "line": <number>}``.
    """

    modules: dict[str, Path] = field(default_factory=dict)
    not_followed: tuple[dict[str, object], ...] = ()


@dataclass(frozen=True)
class _ImportRequest:
    module: str
    names: tuple[str, ...]
    level: int


class _ParsedFile:
    """One parsed Python file with the facts the scan reads from it."""

    def __init__(self, path: Path, source: str) -> None:
        self.path = path
        self.tree: ast.Module | None
        try:
            self.tree = ast.parse(source)
        except (SyntaxError, ValueError):
            self.tree = None
        self.assignments: dict[str, ast.expr] = {}
        self.imports: list[_ImportRequest] = []
        self.path_additions: list[ast.expr] = []
        self.dynamic_lines: list[int] = []
        if self.tree is not None:
            self._collect(self.tree)

    def _collect(self, tree: ast.Module) -> None:
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign) and len(node.targets) == 1:
                target = node.targets[0]
                if isinstance(target, ast.Name):
                    self.assignments.setdefault(target.id, node.value)
            elif isinstance(node, ast.AnnAssign) and node.value is not None:
                if isinstance(node.target, ast.Name):
                    self.assignments.setdefault(node.target.id, node.value)
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    self.imports.append(_ImportRequest(alias.name, (), 0))
            elif isinstance(node, ast.ImportFrom):
                names = tuple(alias.name for alias in node.names)
                self.imports.append(_ImportRequest(node.module or "", names, node.level))
            elif isinstance(node, ast.AugAssign):
                self._collect_augmented_path(node)
            elif isinstance(node, ast.Call):
                self._collect_call(node)

    def _collect_augmented_path(self, node: ast.AugAssign) -> None:
        if _is_sys_path(node.target) and isinstance(node.value, (ast.List, ast.Tuple)):
            self.path_additions.extend(node.value.elts)

    def _collect_call(self, node: ast.Call) -> None:
        function = node.func
        if isinstance(function, ast.Attribute) and _is_sys_path(function.value):
            self._collect_sys_path_call(function.attr, node)
        elif self._is_dynamic_import(function):
            first = node.args[0] if node.args else None
            if isinstance(first, ast.Constant) and isinstance(first.value, str):
                self.imports.append(_ImportRequest(first.value, (), 0))
            else:
                self.dynamic_lines.append(node.lineno)

    def _collect_sys_path_call(self, attribute: str, node: ast.Call) -> None:
        if attribute == "append" and node.args:
            self.path_additions.append(node.args[0])
        elif attribute == "insert" and len(node.args) >= 2:
            self.path_additions.append(node.args[1])
        elif attribute == "extend" and node.args:
            argument = node.args[0]
            if isinstance(argument, (ast.List, ast.Tuple)):
                self.path_additions.extend(argument.elts)

    @staticmethod
    def _is_dynamic_import(function: ast.expr) -> bool:
        if isinstance(function, ast.Name):
            return function.id in _DYNAMIC_IMPORT_NAMES
        return isinstance(function, ast.Attribute) and function.attr in _DYNAMIC_IMPORT_NAMES


def _is_sys_path(node: ast.expr) -> bool:
    return (
        isinstance(node, ast.Attribute)
        and node.attr == "path"
        and isinstance(node.value, ast.Name)
        and node.value.id == "sys"
    )


class _PathEvaluator:
    """Evaluates the literal path expressions a script uses to extend ``sys.path``."""

    def __init__(self, parsed: _ParsedFile, pack_root: Path) -> None:
        self._parsed = parsed
        self._pack_root = pack_root
        self._active: set[str] = set()

    def evaluate(self, node: ast.expr) -> PathValue:
        handlers = {
            ast.Constant: self._constant,
            ast.Name: self._name,
            ast.Attribute: self._attribute,
            ast.Subscript: self._subscript,
            ast.Call: self._call,
            ast.BinOp: self._binary,
        }
        handler = handlers.get(type(node))
        return handler(node) if handler is not None else None  # type: ignore[operator]

    @staticmethod
    def _constant(node: ast.Constant) -> PathValue:
        return node.value if isinstance(node.value, str) else None

    def _name(self, node: ast.Name) -> PathValue:
        result: PathValue = None
        if node.id == "__file__":
            result = str(self._parsed.path)
        elif node.id in self._parsed.assignments and node.id not in self._active:
            self._active.add(node.id)
            try:
                result = self.evaluate(self._parsed.assignments[node.id])
            finally:
                self._active.discard(node.id)
        return result

    def _attribute(self, node: ast.Attribute) -> PathValue:
        base = self.evaluate(node.value)
        if node.attr == "parent" and base is not None:
            return Path(base).parent
        return None

    def _subscript(self, node: ast.Subscript) -> PathValue:
        if _is_environment(node.value) and _is_pack_root_key(node.slice):
            return self._pack_root
        value = node.value
        index = node.slice
        if (
            isinstance(value, ast.Attribute)
            and value.attr == "parents"
            and isinstance(index, ast.Constant)
            and isinstance(index.value, int)
        ):
            base = self.evaluate(value.value)
            parents = Path(base).parents if base is not None else ()
            return parents[index.value] if 0 <= index.value < len(parents) else None
        return None

    def _binary(self, node: ast.BinOp) -> PathValue:
        left = self.evaluate(node.left)
        right = self.evaluate(node.right)
        result: PathValue = None
        if left is not None and right is not None:
            if isinstance(node.op, ast.Div):
                result = Path(left) / str(right)
            elif isinstance(node.op, ast.Add) and isinstance(left, str):
                result = left + str(right)
        return result

    def _call(self, node: ast.Call) -> PathValue:
        function = node.func
        name = function.id if isinstance(function, ast.Name) else None
        arguments = [self.evaluate(argument) for argument in node.args]
        result: PathValue = None
        if _is_pack_root_lookup(node):
            result = self._pack_root
        elif name in _PATH_CONSTRUCTORS and arguments and None not in arguments:
            result = Path(*[str(argument) for argument in arguments])  # type: ignore[arg-type]
        elif name == "str" and len(arguments) == 1 and arguments[0] is not None:
            result = str(arguments[0])
        elif isinstance(function, ast.Attribute):
            result = self._attribute_call(function, arguments)
        return result

    def _attribute_call(self, function: ast.Attribute, arguments: list[PathValue]) -> PathValue:
        owner = function.value
        result: PathValue = None
        if _is_os_path(owner):
            result = self._os_path_call(function.attr, arguments)
        elif function.attr in _PATH_PASSTHROUGH_METHODS:
            result = self.evaluate(owner)
        elif function.attr == "joinpath" and None not in arguments:
            base = self.evaluate(owner)
            if base is not None:
                result = Path(base).joinpath(*[str(argument) for argument in arguments])  # type: ignore[arg-type]
        return result

    @staticmethod
    def _os_path_call(attribute: str, arguments: list[PathValue]) -> PathValue:
        if not arguments or None in arguments:
            return None
        if attribute == "dirname" and len(arguments) == 1:
            return str(Path(str(arguments[0])).parent)
        if attribute in _OS_PATH_PASSTHROUGH and len(arguments) == 1:
            return os.path.normpath(str(arguments[0]))
        if attribute == "join":
            return os.path.join(*[str(argument) for argument in arguments])
        return None


def _is_os_path(node: ast.expr) -> bool:
    return (
        isinstance(node, ast.Attribute)
        and node.attr == "path"
        and isinstance(node.value, ast.Name)
        and node.value.id == "os"
    )


def _is_environment(node: ast.expr) -> bool:
    return (
        isinstance(node, ast.Attribute)
        and node.attr == "environ"
        and isinstance(node.value, ast.Name)
        and node.value.id == "os"
    )


def _is_pack_root_key(node: ast.expr) -> bool:
    return isinstance(node, ast.Constant) and node.value == PACK_ROOT_VARIABLE


def _is_pack_root_lookup(node: ast.Call) -> bool:
    function = node.func
    if not (isinstance(function, ast.Attribute) and node.args):
        return False
    reads_environment = (_is_environment(function.value) and function.attr == "get") or (
        isinstance(function.value, ast.Name)
        and function.value.id == "os"
        and function.attr == "getenv"
    )
    return reads_environment and _is_pack_root_key(node.args[0])


class _Scanner:
    """Follows imports from a set of root files until no module or directory is new."""

    def __init__(self, roots: Iterable[Path], pack_root: Path, exempt: Iterable[Path] = ()) -> None:
        self._pack_root = pack_root.resolve()
        self._roots = [root.resolve() for root in roots]
        self._exempt = [root.resolve() for root in exempt]
        self._imported: set[Path] = set()
        self._files: dict[Path, _ParsedFile] = {}
        self._search_directories: list[Path] = []
        for root in self._roots:
            self._add_file(root)
            self._add_directory(root.parent)

    def scan(self) -> ImportScan:
        changed = True
        while changed:
            changed = False
            for path in sorted(self._files, key=str):
                changed = self._follow(self._files[path]) or changed
        modules = {
            self._relative(path): path
            for path in sorted(self._files, key=str)
            if self._is_module(path)
        }
        return ImportScan(modules=modules, not_followed=self._not_followed())

    def _is_module(self, path: Path) -> bool:
        return path not in self._exempt and (path not in self._roots or path in self._imported)

    def _follow(self, parsed: _ParsedFile) -> bool:
        changed = False
        evaluator = _PathEvaluator(parsed, self._pack_root)
        for expression in parsed.path_additions:
            changed = (
                self._add_directory(self._as_directory(evaluator.evaluate(expression))) or changed
            )
        for request in parsed.imports:
            for module_path in self._resolve_request(parsed.path, request):
                self._imported.add(module_path)
                changed = self._add_file(module_path) or changed
        return changed

    def _as_directory(self, value: PathValue) -> Path | None:
        if value is None:
            return None
        candidate = Path(os.path.normpath(str(value)))
        return candidate if candidate.is_absolute() and candidate.is_dir() else None

    def _add_directory(self, directory: Path | None) -> bool:
        if directory is None:
            return False
        resolved = directory.resolve()
        if resolved in self._search_directories or not self._inside_pack(resolved):
            return False
        self._search_directories.append(resolved)
        return True

    def _add_file(self, path: Path) -> bool:
        if path in self._files:
            return False
        try:
            source = path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return False
        self._files[path] = _ParsedFile(path, source)
        return True

    def _inside_pack(self, path: Path) -> bool:
        return path == self._pack_root or self._pack_root in path.parents

    def _relative(self, path: Path) -> str:
        return path.relative_to(self._pack_root).as_posix()

    def _resolve_request(self, importer: Path, request: _ImportRequest) -> list[Path]:
        if request.level > 0:
            base = importer.parent
            for _ in range(request.level - 1):
                base = base.parent
            directories = [base]
        else:
            directories = list(self._search_directories)
        found = self._resolve_dotted(request.module, directories) if request.module else []
        for name in request.names:
            dotted = f"{request.module}.{name}" if request.module else name
            found.extend(self._resolve_dotted(dotted, directories))
        return found

    def _resolve_dotted(self, dotted: str, directories: list[Path]) -> list[Path]:
        parts = dotted.split(".")
        for directory in directories:
            target = directory.joinpath(*parts)
            module_file = target.with_suffix(".py") if len(parts) else None
            package_file = target / "__init__.py"
            winner = next(
                (c for c in (module_file, package_file) if c is not None and self._usable(c)), None
            )
            if winner is not None:
                packages = [
                    directory.joinpath(*parts[:depth], "__init__.py")
                    for depth in range(1, len(parts))
                ]
                return [path for path in (*packages, winner) if self._usable(path)]
        return []

    def _usable(self, path: Path) -> bool:
        return (
            path.is_file()
            and not path.is_symlink()
            and self._inside_pack(path.resolve())
            and path.suffix == ".py"
        )

    def _not_followed(self) -> tuple[dict[str, object], ...]:
        return tuple(
            {"pack_path": self._relative(path), "line": line}
            for path in sorted(self._files, key=str)
            for line in sorted(self._files[path].dynamic_lines)
        )


def scan_imported_modules(
    roots: Iterable[Path], pack_root: Path, exempt: Iterable[Path] | None = None
) -> ImportScan:
    """Return the pack-local Python modules *roots* import, transitively, bounded to *pack_root*.

    Only ``.py`` roots are parsed. A module is followed once, an import cycle
    terminates, and a module whose resolved path leaves the pack root, a link or a
    file that is not Python source is never listed.

    A root is left out of the result unless another file imports it; *exempt*
    names the roots never listed even then (default: only the first root, the
    node script).
    """
    python_roots = [root for root in roots if root.suffix == ".py" and root.is_file()]
    if not python_roots:
        return ImportScan()
    exempt_roots = list(exempt) if exempt is not None else python_roots[:1]
    return _Scanner(python_roots, pack_root, exempt_roots).scan()
