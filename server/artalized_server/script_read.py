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
"""Resolve a node's file reference for the read-only ``script.read`` verb.

The engine resolves a ``script`` node's ``script:`` and an ``agent`` node's
``prompt_file:`` through ``resolve_pack_address`` (``runner.py``,
``_resolve_script_command``; ``pack_resolution.py``, ``resolve_prompt_file``).
This module makes the same call, so a client opens exactly the file the node will
use, and then refuses any result that lies outside both the workspace and the layers of the pack
the address names. A legitimate pack script can live outside the workspace (a
referenced checkout, the generated or the platform layer), which is why the
workspace alone is not the boundary.
"""

from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.generated_packs import GenerationError

from .pack_resolution import (
    PackResolutionError,
    pack_roots,
    resolve_pack_address,
    split_pack_address,
)


class ScriptRefusal(Exception):
    """A ``script.read`` refusal carrying the wire error code and message."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


@dataclass(frozen=True)
class ResolvedScript:
    """A script file as the engine resolves it, with what the client may be told about it."""

    path: Path
    display_path: str
    pack: str | None


def _reference_is_well_formed(script_ref: str, relative_parts: tuple[str, ...] | None) -> bool:
    """Whether *script_ref* carries no traversal, backslash or control character.

    A pack address is checked segment by segment on its relative part, a
    workspace-relative path (or an absolute one, whose location the boundary check judges) on every segment: an empty, ``.`` or ``..`` segment would
    let the reference climb out of the directory it resolves under.
    """
    if not script_ref.strip() or "\\" in script_ref or any(ord(char) < 32 for char in script_ref):
        return False
    parts = (
        relative_parts if relative_parts is not None else tuple(script_ref.lstrip("/").split("/"))
    )
    return all(part not in {"", ".", ".."} for part in parts)


def _allowed_roots(workspace_root: Path, pack: str | None) -> list[Path]:
    """The resolved directories a resolved script may live under."""
    roots = [workspace_root]
    if pack is not None:
        roots.extend(pack_roots(workspace_root, pack))
    return [root.resolve() for root in roots]


def _display_path(workspace_root: Path, resolved: Path, pack: str | None, roots: list[Path]) -> str:
    """The path shown to the client: workspace-relative, else pack-relative, never a host path."""
    try:
        return resolved.relative_to(workspace_root.resolve()).as_posix()
    except ValueError:
        pass
    for root in roots:
        try:
            return f"{pack}:{resolved.relative_to(root).as_posix()}"
        except ValueError:
            continue
    return resolved.name


def resolve_script_file(workspace_root: Path, script_ref: str) -> ResolvedScript:
    """Resolve *script_ref* to the script file the engine would run.

    Raises ``ScriptRefusal`` with code ``invalid_reference`` (a malformed reference),
    ``not_found`` (nothing resolves, or the result is not a file) or
    ``outside_workspace`` (the resolved file, after following symlinks, lies outside
    both the workspace and the resolving pack's layers).
    """
    split = split_pack_address(script_ref)
    pack = split[0] if split is not None else None
    relative_parts = split[1] if split is not None else None
    if not _reference_is_well_formed(script_ref, relative_parts):
        raise ScriptRefusal("invalid_reference", f"Script reference '{script_ref}' is malformed")
    try:
        found = resolve_pack_address(workspace_root, script_ref)
        roots = _allowed_roots(workspace_root, pack)
    except (PackResolutionError, GenerationError) as error:
        raise ScriptRefusal("not_found", f"Script not found: {script_ref}: {error}") from None
    except OSError:
        found = None
    if found is None or not found.is_file():
        raise ScriptRefusal("not_found", f"Script not found: {script_ref}")
    resolved = found.resolve()
    if not any(resolved.is_relative_to(root) for root in roots):
        raise ScriptRefusal(
            "outside_workspace",
            f"Script '{script_ref}' resolves outside the workspace and its pack",
        )
    return ResolvedScript(resolved, _display_path(workspace_root, resolved, pack, roots), pack)
