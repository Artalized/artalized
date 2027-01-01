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

"""The repository grant and reach types (REQ-PIPELINE-153).

These are plain values: a grant says what a node may reach of one declared repository,
and a reach scope says where a declared file may resolve. The module imports only the
standard library, so a data module that carries a grant (a node's capabilities, a model)
does not load the declaration reader, the git metadata readers or the configuration root.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class RepositoryGrant:
    """What a granted node may reach of one declared repository, resolved at run start.

    Attributes:
        name: The declared label.
        declared_path: The path as the declaration writes it, after ``~`` expansion.
        checkout: The checkout directory, resolved.
        git_dir: The git directory the checkout and its worktrees share, resolved.
        worktrees: The linked worktrees present at run start.
    """

    name: str
    declared_path: str
    checkout: Path
    git_dir: Path
    worktrees: tuple[Path, ...] = ()


@dataclass(frozen=True)
class OwnerLink:
    """A symlink the owner made in the workspace, and what it reaches (REQ-PIPELINE-154).

    Attributes:
        link: The symlink's own path in the workspace.
        target: Where the link resolves.
        root: The git checkout that contains the target, or the target directory when it is in no repository.
        git_dir: The git directory of that checkout, ``None`` when the target is in no repository.
    """

    link: Path
    target: Path
    root: Path
    git_dir: Path | None = None

    @property
    def reach_roots(self) -> tuple[Path, ...]:
        """The paths the link reaches: its target, its repository checkout and that repository's git directory."""
        return tuple(
            dict.fromkeys(
                path for path in (self.target, self.root, self.git_dir) if path is not None
            )
        )


@dataclass(frozen=True)
class RepositoryAccess:
    """A node's resolved repository access: what it is granted and what it asked for and did not get.

    Attributes:
        granted: The grants conveyed to the node.
        withheld: Declared repositories the node did not receive, for the withheld notice.
        owner_links: The owner links of the run (REQ-PIPELINE-154), every node's alongside its grants.
    """

    granted: tuple[RepositoryGrant, ...] = ()
    withheld: tuple[str, ...] = ()
    owner_links: tuple[OwnerLink, ...] = ()


@dataclass(frozen=True)
class ReachScope:
    """Where one node's declared files may resolve: its workspace, plus the repository roots its grants occupy.

    Every confinement decision a declared file meets is made by :meth:`contains`, so the
    predicate lives in one place and the scope travels down the resolution chain as one
    value, instead of a workspace and a loose tuple of roots threaded separately.

    Attributes:
        workspace_root: The workspace, resolved.
        granted_roots: The granted checkouts and linked worktrees, resolved, outside the workspace.
        owner_links: The links the owner made into a project (REQ-PIPELINE-154); each link's target
            and repository checkout is a root too.
    """

    workspace_root: Path
    granted_roots: tuple[Path, ...] = ()
    owner_links: tuple[OwnerLink, ...] = ()

    @classmethod
    def for_workspace(
        cls,
        workspace_root: Path,
        granted_roots: tuple[Path, ...] = (),
        owner_links: tuple[OwnerLink, ...] = (),
    ) -> "ReachScope":
        """A scope rooted at *workspace_root*, with its roots resolved so a resolved path compares to them."""
        return cls(
            workspace_root=Path(workspace_root).resolve(),
            granted_roots=tuple(dict.fromkeys(Path(root).resolve() for root in granted_roots)),
            owner_links=tuple(owner_links),
        )

    def contains(self, path: Path) -> bool:
        """Whether the resolved *path* is the workspace, a granted root, an owner link's reach, or lies beneath one."""
        owner_roots = (root for link in self.owner_links for root in link.reach_roots)
        return any(
            path.is_relative_to(root)
            for root in (self.workspace_root, *self.granted_roots, *owner_roots)
        )

    def refusal_detail(self, declared: Path) -> str:
        """The part of a refusal that names the symlink *declared* passes through, empty when it passes through none.

        A link that is committed to git or that a node created grants no reach; naming it and
        where it resolves tells the owner why a path through it is refused.
        """
        absolute = declared if declared.is_absolute() else self.workspace_root / declared
        for ancestor in (absolute, *absolute.parents):
            if ancestor.is_symlink():
                return (
                    f"; '{ancestor}' is a symlink resolving to '{ancestor.resolve()}', and only "
                    "a symlink you made yourself, untracked by git and not created by a node, "
                    "grants reach"
                )
        return ""


def grant_record(grant: RepositoryGrant) -> dict[str, object]:
    """One grant as a run row keeps it; :func:`grants_from_snapshot` is its inverse (REQ-PIPELINE-153)."""
    return {
        "declared_path": grant.declared_path,
        "checkout": str(grant.checkout),
        "git_dir": str(grant.git_dir),
        "worktrees": [str(worktree) for worktree in grant.worktrees],
    }


def _recorded_worktrees(record: Mapping[str, object]) -> tuple[Path, ...]:
    """The worktree paths a grant snapshot recorded; none when the record has no such field.

    Raises:
        ValueError: When the recorded value is not a list, so a corrupt grant is not read as a narrower one.
    """
    worktrees = record.get("worktrees", [])
    if not isinstance(worktrees, (list, tuple)):
        raise ValueError(
            "the recorded repository grant field 'worktrees' must be a list, "
            f"not {type(worktrees).__name__}"
        )
    return tuple(Path(str(worktree)) for worktree in worktrees)


def _recorded_text(name: str, record: Mapping[str, object], field: str) -> str:
    """The value of a field every grant record has.

    Raises:
        ValueError: When the record lacks it, naming the grant and the field.
    """
    if field not in record:
        raise ValueError(f"the recorded repository grant {name!r} has no field {field!r}")
    return str(record[field])


def grants_from_snapshot(
    snapshot: Mapping[str, Mapping[str, object]],
) -> dict[str, RepositoryGrant]:
    """Rebuild the repository grants a run recorded at its start, keyed by name (REQ-PIPELINE-153).

    Raises:
        ValueError: When a record lacks a required field or its ``worktrees`` value is not a list.
    """
    return {
        name: RepositoryGrant(
            name=name,
            declared_path=_recorded_text(name, record, "declared_path"),
            checkout=Path(_recorded_text(name, record, "checkout")),
            git_dir=Path(_recorded_text(name, record, "git_dir")),
            worktrees=_recorded_worktrees(record),
        )
        for name, record in snapshot.items()
    }
