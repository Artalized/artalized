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

"""Startup check of the interpreter a ``script:`` file runs under (REQ-PIPELINE-139).

A Python script that imports a platform module crashes mid-run when its shebang
resolves to an interpreter without the platform installed. The check reads the
script and probes the import through the same boundary the node runs behind, so the
interpreter is resolved on the ``PATH`` the node receives and the mismatch is
reported before a run starts.
"""

from __future__ import annotations

import ast
import re
import tempfile
from dataclasses import replace
from pathlib import Path

from .engine_config import load_sandbox_settings
from .models import PipelineNode
from .pack_resolution import resolve_pack_address
from .repository_types import RepositoryAccess
from .runner import NodeExecutionError, convey_script_capabilities
from .sandbox import SandboxError, SandboxPolicy, _shebang_program, run_extension
from .tool_folders import with_approved_tool_folders

_PLATFORM_MODULE_PREFIX = "artalized_"
_PYTHON_PROGRAM = re.compile(r"^(python|pypy)(\d+(\.\d+)*)?$")
# What `/bin/sh -c` runs a script file without a shebang under.
_DEFAULT_PROGRAM = "/bin/sh"
# Prints where the node's PATH finds the program, then runs the import with it.
_PROBE_SHELL = 'command -v "$0" || exit 127; exec "$0" -I -c "$1" "$2"'
# The empty entry is the working directory, which a script's imports never search.
_PROBE_CODE = (
    "import sys; sys.path = [entry for entry in sys.path if entry]; "
    "import importlib; importlib.import_module(sys.argv[1])"
)
_PROBE_TIMEOUT_SECONDS = 30

# (program, module, granted executables) -> (resolved interpreter, importable).
ProbeCache = dict[tuple[str, str, tuple[tuple[str, Path], ...]], tuple[str, bool]]


def script_file(workspace_root: Path, script: str) -> Path | None:
    """Return the file a ``script:`` value names, or ``None`` for an inline body."""
    try:
        resolved = resolve_pack_address(workspace_root, script)
    except OSError:
        return None
    if resolved is None or not resolved.is_file():
        return None
    return resolved.resolve()


def _is_python(program: str | None) -> bool:
    return program is not None and _PYTHON_PROGRAM.match(Path(program).name) is not None


def _read_script(script_path: Path) -> str | None:
    try:
        return script_path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return None


def imported_platform_modules(script_path: Path) -> tuple[str, ...]:
    """Return the platform modules a Python script imports, in source order.

    A script is Python by its shebang or a ``.py`` suffix. Top-level and nested
    imports of this file are read; sibling modules are not followed, and a module
    that sits beside the script is the script's own rather than the platform's.
    """
    source = _read_script(script_path)
    if source is None or not (script_path.suffix == ".py" or _is_python(_shebang_program(source))):
        return ()
    try:
        tree = ast.parse(source)
    except (SyntaxError, ValueError):
        return ()
    imports = []
    for statement in ast.walk(tree):
        if isinstance(statement, ast.Import):
            imports += [(statement.lineno, alias.name) for alias in statement.names]
        elif isinstance(statement, ast.ImportFrom) and statement.level == 0:
            imports.append((statement.lineno, statement.module or ""))
    modules = []
    for _, name in sorted(imports):
        top_level = name.split(".")[0]
        sibling = script_path.parent / top_level
        if (
            top_level.startswith(_PLATFORM_MODULE_PREFIX)
            and not sibling.is_dir()
            and not sibling.with_suffix(".py").is_file()
        ):
            modules.append(name)
    return tuple(dict.fromkeys(modules))


def _probe_import(
    program: str,
    module: str,
    executables: dict[str, Path],
    workspace_root: Path,
    enforced: bool,
) -> tuple[str, bool]:
    """Return the interpreter ``program`` resolves to and whether it imports ``module``.

    The interpreter is named by the extension, so it runs behind the node's own
    boundary: confined with the node's granted executables and the project's approved
    tool folders, or, with the sandbox disabled, on the allowlisted environment the node
    itself would get.
    """
    limits = load_sandbox_settings(workspace_root).limits
    with tempfile.TemporaryDirectory(prefix="artalized_probe_") as home_dir:
        policy = SandboxPolicy.for_execution(
            workspace_root,
            home_dir=Path(home_dir),
            executables=executables,
            limits=replace(limits, wall_clock_seconds=_PROBE_TIMEOUT_SECONDS),
        )
        if enforced:
            policy = with_approved_tool_folders(policy)
        try:
            completed = run_extension(
                ["/bin/sh", "-c", _PROBE_SHELL, program, _PROBE_CODE, module],
                policy,
                enforced=enforced,
            )
        except SandboxError:
            return program, False
    found = completed.stdout.split("\n", 1)[0]
    return found or program, completed.returncode == 0


def platform_import_refusal(
    node: PipelineNode,
    workspace_root: Path,
    sandbox_enforced: bool,
    probes: ProbeCache,
    *,
    db_path: Path | None = None,
    pipeline_pack: str | None = None,
    repository_access: RepositoryAccess | None = None,
) -> str | None:
    """Return why a ``script:`` node cannot import the platform it imports, or ``None``.

    Args:
        node: A ``script`` node with a ``script:`` value and no ``interpreter:``.
        workspace_root: Root the script reference resolves against.
        sandbox_enforced: Whether the node runs confined.
        probes: Outcomes already probed, shared so each distinct probe runs once.
        db_path: State database holding the pack capability grants.
        pipeline_pack: Pack of the pipeline that declares the node.

    A node whose grants cannot be derived is not probed: it is refused before its script
    runs, for the missing pack grant at dispatch or the invalid operator policy at startup.
    """
    script_path = script_file(workspace_root, node.script or "")
    if script_path is None:
        return None
    modules = imported_platform_modules(script_path)
    if not modules:
        return None
    program = _shebang_program(_read_script(script_path) or "") or _DEFAULT_PROGRAM
    executables: dict[str, Path] = {}
    if _is_python(program):
        try:
            executables = dict(
                convey_script_capabilities(
                    node,
                    db_path=db_path,
                    pipeline_pack=pipeline_pack,
                    repository_access=repository_access,
                ).executables
            )
        except (NodeExecutionError, ValueError):
            return None
    for module in modules:
        interpreter, importable = program, False
        if _is_python(program):
            key = (program, module, tuple(sorted(executables.items())))
            if key not in probes:
                probes[key] = _probe_import(
                    program, module, executables, workspace_root, sandbox_enforced
                )
            interpreter, importable = probes[key]
        if not importable:
            return (
                f"node '{node.id}': script '{node.script}' imports '{module}', which its "
                f"interpreter '{interpreter}' cannot import; declare "
                f"'interpreter: platform' on the node to run it under the platform's interpreter"
            )
    return None
