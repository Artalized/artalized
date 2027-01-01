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

"""The project's declared repositories (REQ-PIPELINE-153).

A project names, once, the other repositories it works in: a repository a node
writes into, or an external planning store a node reads. The declaration lives
in ``repositories.json`` under the configuration root (in-tree ``.artalized/``,
or the external root when the configuration lives outside the repository)::

    {"repositories": [{"name": "client-planning", "path": "~/projects/client-planning"}]}

A node reaches a declared repository only by naming it in its ``repositories``
capability (see :mod:`node_capabilities`). This module reads the declaration, checks
that each entry is a git checkout that does not overlap the workspace, and resolves
each entry into the :class:`~repository_types.RepositoryGrant` it would convey. The
git metadata is read by :mod:`git_worktree`, and the grant and reach types live in
:mod:`repository_types`.
"""

import json
import re
from dataclasses import dataclass
from pathlib import Path

from .config_root import config_root
from .git_worktree import GitLayout, read_untrusted_layout
from .repository_types import RepositoryGrant, grant_record

REPOSITORIES_FILENAME = "repositories.json"
_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


class RepositoryDeclarationError(ValueError):
    """The project's ``repositories.json`` is malformed, or names a path that cannot be granted."""


@dataclass(frozen=True)
class DeclaredRepository:
    """One declared repository.

    Attributes:
        name: The label a node names in its ``repositories`` capability.
        declared_path: The path as written, after ``~`` expansion.
        path: The resolved checkout directory a grant binds.
    """

    name: str
    declared_path: str
    path: Path


def declaration_path(workspace_root: Path) -> Path:
    """Return where the project's repository declaration is read from."""
    return config_root(workspace_root) / REPOSITORIES_FILENAME


def load_repository_declaration(workspace_root: Path) -> dict[str, DeclaredRepository]:
    """Read and validate the project's declared repositories, keyed by name.

    A workspace with no declaration file declares nothing.

    Raises:
        RepositoryDeclarationError: On malformed JSON or structure, a repeated or
            malformed name, a path that is not absolute or ``~``-prefixed, a path
            that is not a git checkout, or a checkout that overlaps the workspace.
    """
    source = declaration_path(workspace_root)
    if not source.is_file():
        return {}
    try:
        document = json.loads(source.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RepositoryDeclarationError(f"{source} is not valid JSON: {exc}") from exc
    entries = document.get("repositories") if isinstance(document, dict) else None
    if not isinstance(entries, list):
        raise RepositoryDeclarationError(f"{source} must be an object with a 'repositories' list")

    workspace = Path(workspace_root).resolve()
    declared: dict[str, DeclaredRepository] = {}
    for entry in entries:
        repository = _parse_entry(source, entry)
        if repository.name in declared:
            raise RepositoryDeclarationError(
                f"repository '{repository.name}' is declared more than once in {source}"
            )
        _checkout_layout(repository)
        if _overlaps(repository.path, workspace):
            raise RepositoryDeclarationError(
                f"repository '{repository.name}' at {repository.path} overlaps the workspace "
                f"{workspace}; a repository the workspace contains or lies inside cannot be granted"
            )
        declared[repository.name] = repository
    return declared


def grants_for_declaration(workspace_root: Path) -> dict[str, RepositoryGrant]:
    """Resolve every declared repository into the grant it would convey now, keyed by name."""
    return {
        name: _grant_for(repository)
        for name, repository in load_repository_declaration(workspace_root).items()
    }


def declaration_snapshot(workspace_root: Path) -> dict[str, dict[str, object]]:
    """The repository declaration as resolved now, in the form a run row records it (REQ-PIPELINE-153)."""
    return {
        name: grant_record(grant) for name, grant in grants_for_declaration(workspace_root).items()
    }


def _parse_entry(source: Path, entry: object) -> DeclaredRepository:
    if not isinstance(entry, dict):
        raise RepositoryDeclarationError(f"{source}: each repository must be an object")
    name = entry.get("name")
    raw_path = entry.get("path")
    if not isinstance(name, str) or not _NAME_PATTERN.match(name):
        raise RepositoryDeclarationError(
            f"{source}: repository name {name!r} must start with a letter or digit and hold "
            f"only letters, digits, '.', '_' and '-'"
        )
    if not isinstance(raw_path, str) or not raw_path:
        raise RepositoryDeclarationError(f"repository '{name}' in {source} needs a 'path'")
    expanded = Path(raw_path).expanduser()
    if not raw_path.startswith(("/", "~")) or not expanded.is_absolute():
        raise RepositoryDeclarationError(
            f"repository '{name}': path {raw_path!r} must be absolute or '~'-prefixed"
        )
    return DeclaredRepository(name=name, declared_path=str(expanded), path=expanded.resolve())


def _checkout_layout(repository: DeclaredRepository) -> GitLayout:
    """The git layout of a declared checkout, read from metadata alone; refuses a path that is not one."""
    layout = read_untrusted_layout(repository.path)
    if layout is None:
        raise RepositoryDeclarationError(
            f"repository '{repository.name}' at {repository.path} is not a git checkout"
        )
    return layout


def _grant_for(repository: DeclaredRepository) -> RepositoryGrant:
    layout = _checkout_layout(repository)
    return RepositoryGrant(
        name=repository.name,
        declared_path=repository.declared_path,
        checkout=repository.path,
        git_dir=layout.common_directory,
        worktrees=layout.worktrees,
    )


def _overlaps(repository: Path, workspace: Path) -> bool:
    return (
        repository == workspace
        or repository in workspace.parents
        or workspace in repository.parents
    )
