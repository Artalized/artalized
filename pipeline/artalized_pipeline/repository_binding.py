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

"""The grant policy of the declared repositories (REQ-PIPELINE-153).

This module holds every decision that turns a grant into something a run uses: which
grants a node receives at startup, which paths a sandbox binds for them, which directories
a Claude session is handed, and where a declared file may resolve. The declaration itself
is read by :mod:`repositories`, and the grant and reach types are :mod:`repository_types`.

A node that names repositories in its ``repositories`` capability is granted the declared
ones it names. A pack's pipeline also needs the pack's ``repositories`` grant, and a node
that names an undeclared repository is refused.
"""

import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path

from .models import PipelineConfig, PipelineNode
from .pack_capability_grants import REPOSITORIES_CAPABILITY, pack_holds_capability
from .pack_resolution import pack_of_pipeline_path
from .repositories import (
    RepositoryDeclarationError,
    declaration_path,
    declaration_snapshot,
    grants_for_declaration,
)
from .repository_types import (
    OwnerLink,
    ReachScope,
    RepositoryAccess,
    RepositoryGrant,
    grants_from_snapshot,
)


@dataclass
class RunRepositories:
    """The declared-repository snapshot of one run (REQ-PIPELINE-153).

    ``recorded`` is the snapshot the run row kept when the run first started, ``None`` when it kept
    none. ``new`` is the declaration this process read at run start, ``None`` when it read none, for
    the caller to record. A resume, a continuation or a nested pipeline grants from ``recorded`` and
    never reads the declaration again.

    ``refused`` is the reason the declaration was refused at run start, or the one the run row
    recorded, ``None`` when it was not (REQ-PIPELINE-156). A run that holds a refusal reads the
    declaration no more, and refuses every later pipeline of the run that names a repository with
    that reason, so a node that rewrites the declaration mid-run cannot turn it into a grant.
    """

    recorded: Mapping[str, Mapping[str, object]] | None = None
    new: dict[str, dict[str, object]] | None = None
    refused: str | None = None

    @property
    def settled(self) -> bool:
        """Whether the run already holds its declaration outcome: a recorded or read snapshot, or a refusal.

        A settled run reads the declaration no more, and its startup walks load nothing to decide it.
        """
        return self.recorded is not None or self.new is not None or self.refused is not None


def names_repositories(config: PipelineConfig) -> bool:
    """Whether any node of *config* names a repository in its ``repositories`` capability."""
    return any(
        node.capabilities is not None and bool(node.capabilities.repositories)
        for node in config.nodes
    )


def snapshot_declaration_at_run_start(workspace_root: Path, repositories: RunRepositories) -> None:
    """Read the declaration once, at run start, into the run's record, unless the run already recorded or read it.

    The snapshot is what the run row keeps, so a resume, a continuation or a nested pipeline
    reuses it, and a node that edits the declaration cannot widen the access of a later node of
    the same run. A run with a recorded snapshot, or one this startup walk already read, reads
    nothing more, so a declaration edited between two reads of one startup cannot split the run.

    Raises:
        RepositoryDeclarationError: When the declaration is malformed or names a path that cannot be granted.
    """
    if repositories.settled:
        return
    repositories.new = declaration_snapshot(workspace_root)


def grants_for_pipeline(
    config: PipelineConfig, workspace_root: Path, repositories: RunRepositories | None
) -> dict[str, RepositoryGrant]:
    """The grants a pipeline's nodes may name, read only when one of its nodes names a repository.

    A pipeline that names no repository neither reads the declaration nor is refused by it, so
    a stale declaration never stops an unrelated pipeline. A run that does name one takes its
    snapshot here, during its startup walk and before any node runs, so the run keeps one
    declaration from its start on. A run whose declaration was refused at its start refuses the
    pipeline with that reason and does not read the declaration again.

    Raises:
        RepositoryDeclarationError: When the declaration is malformed or names a path that cannot be
            granted, the run recorded a refusal of it, or a recorded grant is malformed.
    """
    if not names_repositories(config):
        return {}
    if repositories is not None and repositories.refused is not None:
        raise RepositoryDeclarationError(repositories.refused)
    if repositories is not None:
        snapshot_declaration_at_run_start(workspace_root, repositories)
    return resolve_repository_grants(workspace_root, repositories)


def snapshot_repair_tree_declaration(
    configs: Sequence[PipelineConfig],
    undetermined: bool,
    workspace_root: Path,
    repositories: RunRepositories,
) -> None:
    """Take the run's declaration snapshot when the run's repair trees may need it (REQ-PIPELINE-156).

    *configs* are the watchdog repair pipelines a run can reach and every pipeline nested inside
    them; *undetermined* is set when one of their references could not be inspected at run start.
    A repair run shares its parent's run id but starts mid-run, after earlier nodes may have written
    to the workspace, so the declaration is read now, at most once, when some config names a
    repository or one could not be inspected. When none does, the declaration is not read.

    A stale or malformed declaration does not refuse the run (REQ-PIPELINE-153 AMD-001): its reason
    is recorded as the run's refusal, which refuses each later pipeline of the run that names a
    repository, whatever the declaration holds by then.
    """
    if not undetermined and not any(names_repositories(config) for config in configs):
        return
    try:
        snapshot_declaration_at_run_start(workspace_root, repositories)
    except RepositoryDeclarationError as exc:
        repositories.refused = str(exc)


def resolve_repository_grants(
    workspace_root: Path, repositories: RunRepositories | None
) -> dict[str, RepositoryGrant]:
    """The declared repositories a run may grant, keyed by name, as a pure function of its inputs.

    A run grants what its snapshot holds: the record the run row kept, else the one taken at
    run start. Without a run record, or with one that holds no snapshot, the declaration is
    read as it stands and nothing is recorded (static validation).

    Raises:
        RepositoryDeclarationError: When the declaration read this way is malformed or names a path that cannot
            be granted, or a grant the snapshot holds lacks a field or has a ``worktrees`` value that is not a list.
    """
    snapshot = _snapshot_of(repositories)
    if snapshot is None:
        return grants_for_declaration(workspace_root)
    try:
        return grants_from_snapshot(snapshot)
    except ValueError as exc:
        raise RepositoryDeclarationError(str(exc)) from exc


def _snapshot_of(
    repositories: RunRepositories | None,
) -> Mapping[str, Mapping[str, object]] | None:
    if repositories is None:
        return None
    if repositories.recorded is not None:
        return repositories.recorded
    return repositories.new


def bind_repository_access(
    config: PipelineConfig,
    pipeline_path: Path,
    workspace_root: Path,
    db_path: Path | None,
    grants: dict[str, RepositoryGrant],
    errors: list[str],
) -> dict[str, RepositoryAccess]:
    """Resolve each node's repository access: its granted repositories, or what the pack withheld.

    The result is keyed by node id and holds only the nodes that request a repository. A project's
    own pipeline needs only the node's declaration; a pack's pipeline also needs the pack's
    ``repositories`` grant, and a withheld grant is reported, not refused. A node naming an
    undeclared repository is refused at startup.
    """
    pack = pack_of_pipeline_path(workspace_root, pipeline_path)
    return {
        node.id: _node_repository_access(node, workspace_root, pack, db_path, grants, errors)
        for node in config.nodes
        if node.capabilities is not None and node.capabilities.repositories
    }


def node_repository_access(
    config: PipelineConfig, node: PipelineNode | None
) -> RepositoryAccess | None:
    """The access a node of *config* was resolved to at startup (REQ-PIPELINE-153), with the run's owner links (REQ-PIPELINE-154).

    ``None`` when the node requests no repository and the run holds no owner link.
    """
    if node is None:
        return None
    access = config.repository_access.get(node.id)
    if not config.owner_links:
        return access
    return replace(access or RepositoryAccess(), owner_links=config.owner_links)


def _node_repository_access(
    node: PipelineNode,
    workspace_root: Path,
    pack: str | None,
    db_path: Path | None,
    grants: dict[str, RepositoryGrant],
    errors: list[str],
) -> RepositoryAccess:
    requested = node.capabilities.repositories if node.capabilities is not None else ()
    undeclared = [name for name in requested if name not in grants]
    for name in undeclared:
        errors.append(
            f"node '{node.id}': repository '{name}' is not declared in "
            f"{declaration_path(workspace_root)}"
        )
    if undeclared:
        return RepositoryAccess()
    if pack and not pack_holds_capability(db_path, pack, REPOSITORIES_CAPABILITY):
        return RepositoryAccess(
            withheld=tuple(
                f"repository {name} (pack {pack} holds no 'repositories' grant)"
                for name in requested
            )
        )
    return RepositoryAccess(granted=tuple(grants[name] for name in requested))


def granted_readable_roots(access: RepositoryAccess | None) -> tuple[Path, ...]:
    """The checkouts and linked worktrees a node's grants occupy: where a declared file may resolve (REQ-PIPELINE-153)."""
    if access is None:
        return ()
    return tuple(
        dict.fromkeys(
            path for grant in access.granted for path in (grant.checkout, *grant.worktrees)
        )
    )


def node_reach_scope(workspace_root: Path, access: RepositoryAccess | None) -> ReachScope:
    """The reach of one node: the workspace, the checkouts and worktrees its grants occupy (REQ-PIPELINE-153) and its owner links (REQ-PIPELINE-154)."""
    owner_links = access.owner_links if access is not None else ()
    return ReachScope.for_workspace(workspace_root, granted_readable_roots(access), owner_links)


def pipeline_reach_scope(workspace_root: Path, config: PipelineConfig) -> ReachScope:
    """The reach of a pipeline's declared configuration files: the workspace and every checkout or worktree its nodes are granted (REQ-PIPELINE-153)."""
    granted_roots = tuple(
        root
        for access in config.repository_access.values()
        for root in granted_readable_roots(access)
    )
    return ReachScope.for_workspace(workspace_root, granted_roots, config.owner_links)


def grant_bound_paths(grant: RepositoryGrant) -> tuple[Path, ...]:
    """The host paths a grant makes writable: the checkout, plus each git directory and worktree outside it.

    A linked worktree a node removed after run start is no longer there to bind, so it is
    left out; the checkout and git directory are bound strictly, so a missing one fails the node.
    A path under the checkout is already writable through the checkout bind. Binding it
    again would mount it as its own mount point, and a node could then not remove that
    worktree (``git worktree remove`` cannot rmdir a mount point).
    """
    present = tuple(worktree for worktree in grant.worktrees if worktree.is_dir())
    outside = tuple(
        path for path in (grant.git_dir, *present) if not path.is_relative_to(grant.checkout)
    )
    return tuple(dict.fromkeys((grant.checkout, *outside)))


def spelled_alias_binds(grants: Sequence[RepositoryGrant]) -> dict[Path, Path]:
    """The checkouts a declaration spells through a symlink, keyed by that spelling.

    A grant binds the checkout at its resolved path; a node that addresses the repository by
    the path the declaration wrote needs that spelling bound too (REQ-PIPELINE-153).
    """
    binds: dict[Path, Path] = {}
    for grant in grants:
        spelled = Path(os.path.normpath(grant.declared_path))
        if spelled != grant.checkout and spelled.resolve() == grant.checkout:
            binds[spelled] = grant.checkout
    return binds


def repository_binds(grants: Sequence[RepositoryGrant]) -> dict[Path, Path]:
    """Every host path a grant reaches, keyed by where a sandbox or session addresses it (REQ-PIPELINE-153).

    The one mapping both channels derive from: each granted path is bound at its own path, and
    each spelled alias at its spelling. The sandbox's writable binds are this mapping, and the
    Claude session's directory grants are its keys, so the two can never disagree about a path.
    """
    identity_binds = {path: path for grant in grants for path in grant_bound_paths(grant)}
    return {**identity_binds, **spelled_alias_binds(grants)}


def granted_directories(access: RepositoryAccess | None) -> tuple[Path, ...]:
    """Every directory a node's grants reach, as the Claude session is handed it (REQ-PIPELINE-153)."""
    if access is None:
        return ()
    return tuple(repository_binds(access.granted))


def _home_mirror(path: Path, real_home: Path | None, step_home: Path | None) -> Path | None:
    """Where *path* sits under the step home when it sits under the owner's real home, else ``None``."""
    if real_home is None or step_home is None or not path.is_relative_to(real_home):
        return None
    return step_home / path.relative_to(real_home)


def owner_link_binds(
    owner_links: Sequence[OwnerLink], real_home: Path | None = None, step_home: Path | None = None
) -> dict[Path, Path]:
    """Every host path the owner links reach, keyed by where a step addresses it (REQ-PIPELINE-154).

    A link's target, repository checkout and git directory are each bound at their own path.
    One under the owner's real home is also bound at the same relative location under the step
    home, because a step runs with its own ``HOME`` and a home-relative link would otherwise
    resolve to nothing there. The reach is the link's own and nothing else of the host.
    """
    binds: dict[Path, Path] = {}
    for link in owner_links:
        for path in link.reach_roots:
            binds[path] = path
            mirror = _home_mirror(path, real_home, step_home)
            if mirror is not None:
                binds[mirror] = path
    return binds


def mirror_owner_links_into_home(
    owner_links: Sequence[OwnerLink], real_home: Path, step_home: Path
) -> None:
    """With no sandbox to bind them, link each home-relative owner-link path into the step home (REQ-PIPELINE-154).

    The engine makes these links itself and never records them as node-made.
    """
    for source, mirror in (
        (path, _home_mirror(path, real_home, step_home))
        for link in owner_links
        for path in link.reach_roots
    ):
        if mirror is None or mirror.is_symlink() or mirror.exists():
            continue
        mirror.parent.mkdir(parents=True, exist_ok=True)
        mirror.symlink_to(source)


def owner_link_directories(access: RepositoryAccess | None) -> tuple[Path, ...]:
    """The directories a Claude session is handed for a node's owner links (REQ-PIPELINE-154)."""
    if access is None:
        return ()
    return tuple(owner_link_binds(access.owner_links))


def link_owner_links_into_worktree(
    owner_links: Sequence[OwnerLink], workspace_root: Path, worktree: Path
) -> None:
    """Make each owner link resolve in a worktree run, at the link's own relative path (REQ-PIPELINE-154).

    A worktree is a separate checkout: a link made in the main checkout is not in it, and a
    relative link would resolve elsewhere. The engine makes the link itself, pointing at the
    same target, so the owner never relinks per worktree. Workspace discovery never descends
    into a linked worktree, so such a link is never read as one a node made.
    """
    root = Path(workspace_root).resolve()
    if Path(worktree).resolve() == root:
        return
    for owner_link in owner_links:
        if not owner_link.link.is_relative_to(root):
            continue
        destination = Path(worktree) / owner_link.link.relative_to(root)
        if destination.is_symlink() or destination.exists():
            continue
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.symlink_to(owner_link.target)
