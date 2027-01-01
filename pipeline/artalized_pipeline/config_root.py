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

"""Single resolver for a workspace's project-configuration root.

By default the root is `<workspace>/.artalized`; a registration may bind an
explicit root elsewhere. Callers keep passing `workspace_root` and ask
`config_root()` where the configuration lives. A linked worktree of a known
workspace resolves to that workspace's root, never to its own `.artalized`.
"""

import os
import threading
from pathlib import Path
from typing import NamedTuple

from .git_worktree import linked_worktree_owner

DEFAULT_CONFIG_DIRNAME = ".artalized"
CONFIG_ROOT_ENV_VAR = "ARTALIZED_CONFIG_ROOT"

_bindings: dict[Path, Path] = {}
_known_workspaces: set[Path] = set()
_owner_cache: dict[Path, Path | None] = {}
_bindings_lock = threading.Lock()


class ConfigRootError(NamedTuple):
    code: str
    message: str


def _normalize(path: str | Path) -> Path:
    return Path(path).expanduser().resolve()


def default_config_root(workspace_root: str | Path) -> Path:
    return Path(workspace_root) / DEFAULT_CONFIG_DIRNAME


def bind_config_root(workspace_root: str | Path, config_root_path: str | Path) -> None:
    with _bindings_lock:
        _bindings[_normalize(workspace_root)] = _normalize(config_root_path)
        _owner_cache.clear()


def unbind_config_root(workspace_root: str | Path) -> None:
    """Drop the workspace's binding and its registration: both end together."""
    normalized = _normalize(workspace_root)
    with _bindings_lock:
        _bindings.pop(normalized, None)
        _known_workspaces.discard(normalized)
        _owner_cache.clear()


def register_workspace(workspace_root: str | Path) -> None:
    """Record a workspace the process serves, so its linked worktrees resolve to its root.

    A workspace with an explicit binding is already known; this covers one whose root is
    the default `<workspace>/.artalized`, which has no binding to find. The registration
    lasts until `unbind_config_root` is called for the same workspace.
    """
    with _bindings_lock:
        _known_workspaces.add(_normalize(workspace_root))
        _owner_cache.clear()


def _cached_owner(normalized: Path) -> Path | None:
    """The main checkout a linked worktree belongs to, read from disk once per path."""
    with _bindings_lock:
        if normalized in _owner_cache:
            return _owner_cache[normalized]
    owner = linked_worktree_owner(normalized)
    with _bindings_lock:
        _owner_cache[normalized] = owner
    return owner


def config_root(workspace_root: str | Path) -> Path:
    """Return the bound root for the workspace, else its default.

    A linked worktree is never a second place to look: with no binding of its own it
    resolves to the root of the workspace it belongs to, provided that workspace is bound
    or registered. A worktree of a repository the process does not know keeps its default.
    """
    normalized = _normalize(workspace_root)
    with _bindings_lock:
        bound = _bindings.get(normalized)
    if bound is not None:
        return bound
    owner = _cached_owner(normalized)
    if owner is not None:
        with _bindings_lock:
            owner_bound = _bindings.get(owner)
            owner_known = owner in _known_workspaces
        if owner_bound is not None:
            return owner_bound
        if owner_known:
            return default_config_root(owner)
    return default_config_root(workspace_root)


def bind_from_environment(workspace_root: str | Path) -> bool:
    """Bind the root named by ARTALIZED_CONFIG_ROOT; True when one was bound."""
    value = os.environ.get(CONFIG_ROOT_ENV_VAR)
    if not value:
        return False
    bind_config_root(workspace_root, value)
    return True


def is_external(workspace_root: str | Path, config_root_path: str | Path) -> bool:
    return _normalize(config_root_path) != _normalize(default_config_root(workspace_root))


def _overlaps(candidate: Path, other: Path) -> bool:
    return candidate == other or candidate in other.parents or other in candidate.parents


def validate_config_root(
    workspace_root: str | Path,
    candidate: str | Path | None,
    taken_roots: list[str | Path],
) -> ConfigRootError | None:
    """Validate a requested root; None means valid (an absent candidate is the default)."""
    if candidate is None or str(candidate) == "":
        return None
    expanded = Path(candidate).expanduser()
    if not expanded.is_absolute():
        return ConfigRootError("config_root_not_absolute", "config_root must be an absolute path")
    resolved = expanded.resolve()
    workspace = _normalize(workspace_root)
    if resolved != _normalize(default_config_root(workspace_root)) and (
        resolved == workspace or workspace in resolved.parents
    ):
        return ConfigRootError(
            "config_root_inside_workspace",
            "config_root must not be inside the workspace unless it is the default",
        )
    if resolved.is_file():
        return ConfigRootError("config_root_is_file", "config_root is an existing file")
    if any(_overlaps(resolved, _normalize(taken)) for taken in taken_roots):
        return ConfigRootError(
            "config_root_in_use", "config_root overlaps another registration's root"
        )
    return None
