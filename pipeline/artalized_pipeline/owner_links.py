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

"""The links an owner made into a project (REQ-PIPELINE-154).

An owner link is a symlink in the workspace (the main checkout) that git neither tracks nor
ignores and that no node of any run left behind. It is found without descending into a linked
directory, an ignored tree, ``.git`` or a linked worktree. A link a node creates is recorded in the state database after
the node ends, and discovery never honors a recorded link, so a cloned repository or a
sandboxed node cannot grant itself access by linking to a directory.

The owner-link set is fixed at run start and kept on the run row, like the repository
snapshot of REQ-PIPELINE-153, so a resume reuses it and a link made mid-run never joins.
"""

import os
import subprocess
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from .host_git import host_git_environment
from .identity import IdentityStore
from .repository_types import OwnerLink
from .tool_folders import private_data_reason, warn_on_stderr


@dataclass
class RunOwnerLinks:
    """The owner-link snapshot of one run (REQ-PIPELINE-154).

    ``recorded`` is the snapshot the run row kept when the run first started, ``None`` when it
    kept none. ``new`` is the set this process discovered at run start, ``None`` when it
    discovered none, for the caller to record.
    """

    recorded: tuple[OwnerLink, ...] | None = None
    new: tuple[OwnerLink, ...] | None = None

    @property
    def links(self) -> tuple[OwnerLink, ...]:
        """The links the run holds: the recorded set, else the one taken at run start, else none."""
        if self.recorded is not None:
            return self.recorded
        return self.new or ()


def _git_output(directory: Path, *arguments: str) -> str | None:
    """The stdout of ``git <arguments>`` in *directory*, ``None`` when git fails or is absent."""
    try:
        completed = subprocess.run(
            ["git", *arguments],
            cwd=directory,
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
            env=host_git_environment(directory),
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return completed.stdout if completed.returncode == 0 else None


def _untracked_unignored_paths(workspace_root: Path) -> frozenset[Path] | None:
    """The absolute paths git neither tracks nor ignores in the workspace; ``None`` when it is no git checkout.

    Git lists a symlink as one path and never descends into it, so a linked directory, a nested
    repository (a linked worktree among them) and every ignored tree (``.venv``, ``node_modules``,
    build output) stay out of the listing and out of any walk.
    """
    listing = _git_output(workspace_root, "ls-files", "--others", "--exclude-standard", "-z")
    if listing is None:
        return None
    return frozenset(workspace_root / name for name in listing.split("\0") if name)


def _walked_symlinks(workspace_root: Path) -> frozenset[Path]:
    """Every symlink of a workspace that is no git checkout, without descending into a linked directory."""
    found: set[Path] = set()
    for directory, subdirectories, filenames in os.walk(workspace_root, followlinks=False):
        directory_path = Path(directory)
        found.update(
            directory_path / name
            for name in (*subdirectories, *filenames)
            if (directory_path / name).is_symlink()
        )
        subdirectories[:] = [
            name for name in subdirectories if not (directory_path / name).is_symlink()
        ]
    return frozenset(found)


def _resolve_link(link: Path) -> OwnerLink | None:
    """The reach of *link*: its target, the git checkout around the target and that checkout's git directory.

    ``None`` when the link is broken, so a dangling link grants nothing, and when it leads to
    data that no step may reach (:func:`~.tool_folders.private_data_reason`).
    """
    try:
        target = link.resolve(strict=True)
    except (OSError, RuntimeError):
        return None
    refusal = private_data_reason(target)
    if refusal is not None:
        warn_on_stderr(f"warning: the link {link} to {target} is not used by any step: {refusal}")
        return None
    directory = target if target.is_dir() else target.parent
    # A file in no repository grants that file alone, never the directory around it.
    unrepositoried_root = target if target.is_file() else directory
    toplevel = _git_output(directory, "rev-parse", "--show-toplevel")
    git_dir = _git_output(directory, "rev-parse", "--path-format=absolute", "--git-common-dir")
    if (
        toplevel is None
        or git_dir is None
        # A home folder kept in git is the checkout around everything in it.
        or private_data_reason(Path(toplevel.strip()).resolve()) is not None
    ):
        return OwnerLink(link=link, target=target, root=unrepositoried_root)
    return OwnerLink(
        link=link,
        target=target,
        root=Path(toplevel.strip()).resolve(),
        git_dir=Path(git_dir.strip()).resolve(),
    )


def untracked_symlinks(workspace_root: Path) -> frozenset[Path]:
    """The workspace symlinks git neither tracks nor ignores.

    A checkout that is no git repository has no tracking or ignore rule, so every symlink in it counts.
    """
    candidates = _untracked_unignored_paths(workspace_root)
    if candidates is None:
        return _walked_symlinks(workspace_root)
    return frozenset(path for path in candidates if path.is_symlink())


def discover_owner_links(
    workspace_root: Path, node_created: frozenset[Path] = frozenset()
) -> tuple[OwnerLink, ...]:
    """The links the owner made: untracked workspace symlinks no node left behind, sorted by path."""
    root = Path(workspace_root).resolve()
    candidates = sorted(untracked_symlinks(root) - node_created)
    resolved = (_resolve_link(link) for link in candidates)
    return tuple(link for link in resolved if link is not None)


def recorded_node_links(
    identity_store: IdentityStore | None, workspace_root: Path
) -> frozenset[Path]:
    """The links nodes left behind in the workspace, from the state database; empty without a store."""
    if identity_store is None:
        return frozenset()
    return frozenset(
        Path(entry)
        for entry in identity_store.node_created_links(str(Path(workspace_root).resolve()))
    )


def snapshot_owner_links_at_run_start(
    workspace_root: Path, identity_store: IdentityStore | None, owner_links: RunOwnerLinks
) -> None:
    """Discover the owner links once, at run start, unless the run already recorded or discovered them."""
    if owner_links.recorded is not None or owner_links.new is not None:
        return
    owner_links.new = discover_owner_links(
        workspace_root, recorded_node_links(identity_store, workspace_root)
    )


def owner_link_record(link: OwnerLink) -> dict[str, str | None]:
    """One link as a run row keeps it; :func:`owner_links_from_snapshot` is its inverse."""
    return {
        "link": str(link.link),
        "target": str(link.target),
        "root": str(link.root),
        "git_dir": str(link.git_dir) if link.git_dir is not None else None,
    }


def owner_links_from_snapshot(
    snapshot: list[Mapping[str, str | None]] | None,
) -> tuple[OwnerLink, ...] | None:
    """Rebuild the owner links a run recorded at its start; ``None`` when it recorded none."""
    if snapshot is None:
        return None
    return tuple(
        OwnerLink(
            link=Path(str(entry["link"])),
            target=Path(str(entry["target"])),
            root=Path(str(entry["root"])),
            git_dir=Path(str(entry["git_dir"])) if entry.get("git_dir") else None,
        )
        for entry in snapshot
    )


def _link_destinations(workspace_root: Path) -> dict[Path, str]:
    """Where each untracked symlink of the workspace leads, every link on its way followed."""
    return {link: os.path.realpath(link) for link in untracked_symlinks(workspace_root)}


@contextmanager
def record_links_left_by_node(
    workspace_root: Path, identity_store: IdentityStore | None, run_id: str | None, node_id: str
) -> Iterator[None]:
    """Record the symlinks the node creates or redirects in the workspace while the block runs.

    The node's links are the symlinks that lead somewhere else after it ends than before it
    started, whether the link itself changed or a link on its way, and those that are new. They are
    recorded even when the node fails, so a failed node cannot leave a link the next run honors.
    """
    if identity_store is None:
        yield
        return
    root = Path(workspace_root).resolve()
    before = _link_destinations(root)
    try:
        yield
    finally:
        created = {
            link
            for link, destination in _link_destinations(root).items()
            if before.get(link) != destination
        }
        if created:
            identity_store.record_node_created_links(
                str(root), sorted(str(link) for link in created), run_id, node_id
            )
