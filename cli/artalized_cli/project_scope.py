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

"""Mapping the caller's location onto the server's registered workspace.

Every run-scoped CLI operation — triggering a pipeline by name, attaching to a
run, reading a run's status — first has to answer the same question: which
registered workspace, and therefore which project, does the directory I was
invoked from belong to? The answer is a longest-prefix match against the paths
the server has registered, not a read of whatever ``.artalized/`` happens to sit
nearest the cwd: a ``git worktree`` checkout carries its own tracked copy of
that directory, and trusting it would scope the lookup to a workspace the
server never registered.

Registrations are learned from the connected server's project list only. The CLI
never picks a state database file of its own, since it cannot know which one the
server it talks to was started with.
"""

import os
from pathlib import Path
from typing import NamedTuple, Protocol

from artalized_cli.invocation_context import main_checkout_root
from artalized_pipeline.config_root import bind_config_root, default_config_root, is_external

_PROJECTS_RESPONSE_TYPES: tuple[str, ...] = ("projects_list", "error")
_REQUEST_TIMEOUT_SECONDS: float = 5.0


class ProjectListingClient(Protocol):
    """The one round-trip a project lookup needs from a connected client."""

    async def request(
        self,
        message: dict,
        expected_types: list[str] | tuple[str, ...],
        timeout: float | None = ...,
    ) -> dict: ...


def longest_prefix_workspace(location: str, workspace_paths: list[str]) -> str | None:
    """Return the registered ``workspace_path`` that owns ``location``.

    Mirrors the server's ``longest_prefix_workspace`` resolution: the registered
    workspace that is the longest path-ancestor of ``location`` owns it. Both
    sides are symlink-resolved and a match requires true path-boundary
    containment (``location`` equals the root or sits under it), so ``/w/app``
    never matches a registered ``/w/app-two``. The *raw* winning path is
    returned (not its resolved form) so callers can filter the server's records
    by exact ``workspace_path`` string equality. Returns ``None`` when
    ``location`` is under no registered root.
    """
    resolved_location = os.path.realpath(location)
    best_raw: str | None = None
    best_len = -1
    for raw in workspace_paths:
        if not raw:
            continue
        resolved_root = os.path.realpath(raw)
        is_ancestor = resolved_location == resolved_root or resolved_location.startswith(
            resolved_root + os.sep
        )
        if is_ancestor and len(resolved_root) > best_len:
            best_raw = raw
            best_len = len(resolved_root)
    return best_raw


def owning_workspace(
    workspace_paths: list[str],
    local_root: Path,
    repo_root: str | None = None,
) -> str | None:
    """Resolve the registered workspace that owns the caller's invocation.

    A ``git worktree`` checkout carries its own tracked ``.artalized/`` copy, so
    the caller's *local* root (nearest ``.artalized/`` ancestor) can be a child
    worktree — e.g. ``/w/app/.worktrees/x`` — rather than the owning registered
    root ``/w/app``. Trusting that stale copy is exactly what REQ-CLI-018 AC-004
    forbids; instead the owning workspace is resolved by longest-prefix match,
    mapping a child worktree back to its registered owner. ``repo_root`` (the
    main checkout, from ``git --git-common-dir``) is tried as a fallback so a
    worktree that lives *outside* its owner's directory tree still resolves,
    where a prefix match on the local root cannot succeed. Returns ``None`` when
    neither probe is under any registered root.
    """
    probes = [str(local_root.resolve())]
    if repo_root:
        probes.append(os.path.realpath(repo_root))
    for probe in probes:
        match = longest_prefix_workspace(probe, workspace_paths)
        if match is not None:
            return match
    return None


def project_pipelines(pipelines: list[dict], owner: str | None) -> list[dict]:
    """Filter the global pipeline list to the caller's owning workspace.

    Per REQ-CLI-012 AC-006, ``list_pipelines`` returns every pipeline globally
    and the CLI filters client-side by ``workspace_path``. ``owner`` is the
    registered path resolved by :func:`owning_workspace` (longest-prefix over
    the caller's location), so a run launched from a child worktree still finds
    the pipeline registered under its owning workspace. A ``None`` owner (caller
    under no registered workspace) yields an empty list.
    """
    if owner is None:
        return []
    return [p for p in pipelines if p.get("workspace_path") == owner]


async def list_server_projects(client: ProjectListingClient) -> list[dict] | None:
    """Return the connected server's project registrations, ``None`` when it refuses."""
    response = await client.request(
        {"type": "list_projects"},
        expected_types=_PROJECTS_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        return None
    return response.get("projects", [])


async def resolve_project_id(
    client: ProjectListingClient,
    workspace_root: Path,
    repo_root: str | None = None,
) -> str | None:
    """Resolve the project id of the caller's owning registered workspace.

    Run-scoped messages (``runs.cancel``, ``runs.get``) are project-scoped, so
    the project id is resolved from the server's project registry. The owning
    workspace is resolved by longest-prefix (:func:`owning_workspace`) so an
    invocation from a child worktree still addresses the project registered
    under its owning workspace, rather than matching the worktree's stale local
    ``.artalized/``. Returns ``None`` when the request fails or no project owns
    this workspace; the caller decides how to degrade.
    """
    projects = await list_server_projects(client)
    if projects is None:
        return None
    owner = owning_workspace(
        [p.get("workspace_path", "") for p in projects],
        workspace_root,
        repo_root,
    )
    if owner is None:
        return None
    for project in projects:
        if project.get("workspace_path") == owner:
            return project.get("id")
    return None


# What a repository may hold under `.artalized/` while its config root lies elsewhere: its own
# pipelines, what they bring along, and what runs leave behind.
REPOSITORY_OWNED_DIRECTORIES = frozenset(
    {"pipelines", "bindings", "contracts", "scripts", "skill-baselines", "runs"}
)


class ResolvedProject(NamedTuple):
    """Where a project's workspace and configuration live for the caller's location.

    ``source`` is ``"registration"`` when the server's registration decided (an
    external config root, or no in-repo ``.artalized/``), ``"walk-up"`` when the
    nearest ``.artalized/`` did. ``stray_in_repo`` is True when an in-repo
    ``.artalized/`` exists although the registration points the configuration
    elsewhere and it holds more than the repository's own pipelines.
    """

    workspace_root: Path
    config_root: Path
    source: str
    stray_in_repo: bool


def resolve_registration(
    workspace_path: str | None,
    config_root: str | None,
    local_root: Path | None,
) -> ResolvedProject | None:
    """Combine a registration with the in-repo ``.artalized/`` found by walking up.

    An external registered root wins over any in-repo ``.artalized/``
    (REQ-CLI-025 AC-003); otherwise ``local_root`` decides, which agrees with a
    default-root registration. The resolved root is bound for the process.
    Returns ``None`` when there is neither a registration nor a local root.
    """
    resolved: ResolvedProject | None = None
    registered = Path(workspace_path) if workspace_path else None
    root = config_root or (str(default_config_root(registered)) if registered else None)
    if registered is not None and root is not None and is_external(str(registered), root):
        stray = _holds_ignored_configuration(default_config_root(registered))
        resolved = ResolvedProject(registered, Path(root), "registration", stray)
    elif local_root is not None:
        resolved = ResolvedProject(local_root, default_config_root(local_root), "walk-up", False)
    elif registered is not None:
        resolved = ResolvedProject(
            registered, default_config_root(registered), "registration", False
        )
    if resolved is not None:
        bind_config_root(resolved.workspace_root, resolved.config_root)
    return resolved


def _holds_ignored_configuration(in_repository: Path) -> bool:
    """Whether an in-repo ``.artalized/`` beside an external root holds anything it hides.

    The repository's own pipelines and the files they bring stay usable there.
    """
    return in_repository.is_dir() and any(
        entry.name not in REPOSITORY_OWNED_DIRECTORIES for entry in in_repository.iterdir()
    )


def locate_project(
    projects: list[dict],
    local_root: Path | None,
    cwd: Path,
    repo_root: str | None = None,
) -> ResolvedProject | None:
    """Resolve the caller's project against the server's registrations."""
    owner = owning_workspace(
        [p.get("workspace_path", "") for p in projects], local_root or cwd, repo_root
    )
    record = next((p for p in projects if owner and p.get("workspace_path") == owner), {})
    return resolve_registration(owner, record.get("config_root"), local_root)


async def resolve_server_project(
    client: ProjectListingClient,
    local_root: Path | None,
    cwd: Path,
    repo_root: str | None = None,
) -> ResolvedProject | None:
    """Ask the connected server which project the caller is in (:func:`locate_project`)."""
    projects = await list_server_projects(client)
    return locate_project(projects or [], local_root, cwd, repo_root)


def walk_up_workspace(start: Path) -> Path | None:
    """Return the nearest ancestor of ``start`` holding an in-repo ``.artalized/``.

    The home directory's ``.artalized/`` holds per-user state, not a project, so
    it never counts.
    """
    current = start.resolve()
    home = Path.home().resolve()
    while True:
        if current != home and (current / ".artalized").is_dir():
            return current
        parent = current.parent
        if parent == current:
            return None
        current = parent


def default_workspace_root() -> Path | None:
    """Return the in-repo project root of the current working directory, if any.

    This is only the local half of the resolution: a project registered without
    an in-repo ``.artalized/`` is known to the connected server alone.
    """
    return walk_up_workspace(Path.cwd())


def probe_workspace_root() -> Path:
    """Return the location to match against the server's registrations."""
    return default_workspace_root() or Path.cwd()


def locate_registered_project(
    projects: list[dict], toplevel: Path
) -> tuple[str, ResolvedProject] | None:
    """Resolve the registered project that owns the git checkout at ``toplevel``.

    Unlike :func:`locate_project`, an unregistered repository resolves to nothing,
    even with an in-repo ``.artalized/``. The main checkout is matched first and the
    walk-up starts there, so a worktree's own ``.artalized/`` copy is never used.
    Returns the registered ``workspace_path`` with the resolved project.
    """
    main_checkout = Path(main_checkout_root(toplevel) or toplevel)
    workspace_paths = [p.get("workspace_path", "") for p in projects]
    owner = owning_workspace(workspace_paths, main_checkout, str(toplevel))
    if owner is None:
        return None
    record = next(p for p in projects if p.get("workspace_path") == owner)
    local_root = walk_up_workspace(main_checkout)
    if local_root is not None and longest_prefix_workspace(str(local_root), [owner]) is None:
        local_root = None
    resolved = resolve_registration(owner, record.get("config_root"), local_root)
    return None if resolved is None else (owner, resolved)
