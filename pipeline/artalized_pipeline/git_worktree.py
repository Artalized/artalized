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

"""Read a checkout's git directories straight from `.git`, never spawning git.

A linked worktree's `.git` is a file naming its own git directory. Every reader of those
pointer files lives here, and each takes a ``trusted`` flag that decides how far the
metadata is believed:

- ``trusted=True`` (the default) reads the host's own checkouts. A linked worktree's
  ``commondir`` file names the shared git directory.
- ``trusted=False`` reads a repository a granted node may have written. Its metadata can be
  rewritten by that node, so a ``.git`` symlink is refused, a pointer counts only when its
  git directory holds ``HEAD`` and points back at the ``.git`` file, and the shared directory
  is taken from the ``worktrees/<name>`` layout git writes, never from ``commondir``.
"""

from dataclasses import dataclass
from pathlib import Path

GITDIR_PREFIX = "gitdir:"
COMMONDIR_FILENAME = "commondir"
GITDIR_BACKLINK_FILENAME = "gitdir"
HEAD_FILENAME = "HEAD"
WORKTREES_DIRNAME = "worktrees"


@dataclass(frozen=True)
class GitLayout:
    """The git directories of one checkout, as an untrusted reading resolves them.

    Attributes:
        git_directory: The checkout's own git directory (its ``.git``, or the one a linked ``.git`` file names).
        common_directory: The git directory the checkout shares with its linked worktrees.
        worktrees: The linked worktrees of the common directory whose metadata points back at them.
    """

    git_directory: Path
    common_directory: Path
    worktrees: tuple[Path, ...]


def git_directory_of(checkout: Path, *, trusted: bool = True) -> Path | None:
    """Return the git directory of *checkout*: its `.git` directory, or the one a `.git` file names.

    Returns None when the checkout has no usable git directory. With ``trusted=False`` the
    pointer is accepted only under the rules in the module docstring.
    """
    dot_git = checkout / ".git"
    if not trusted:
        return _untrusted_git_directory(dot_git)
    if dot_git.is_dir():
        return dot_git
    target = _read_gitdir_pointer(dot_git)
    if target is None:
        return None
    named = Path(target)
    return named if named.is_absolute() else (checkout / named).resolve()


def common_directory_of(git_directory: Path, *, trusted: bool = True) -> Path | None:
    """Return the shared git directory a git directory belongs to.

    Trusted, this is the path a linked worktree's ``commondir`` file names, or None when the
    file is missing. Untrusted, it is read from the ``worktrees/<name>`` layout instead.
    """
    if not trusted:
        return _common_directory_from_layout(git_directory)
    try:
        pointer = Path((git_directory / COMMONDIR_FILENAME).read_text(encoding="utf-8").strip())
    except OSError:
        return None
    return (pointer if pointer.is_absolute() else git_directory / pointer).resolve()


def linked_worktree_owner(checkout: Path) -> Path | None:
    """Return the main checkout a linked worktree at *checkout* belongs to, else None."""
    if not (checkout / ".git").is_file():
        return None
    git_directory = git_directory_of(checkout)
    common_directory = common_directory_of(git_directory) if git_directory is not None else None
    if common_directory is None or common_directory.name != ".git":
        return None
    return common_directory.parent


def read_untrusted_layout(checkout: Path) -> GitLayout | None:
    """Read the git layout of a checkout a granted node may have written; None unless it validates."""
    git_directory = git_directory_of(checkout, trusted=False)
    if git_directory is None:
        return None
    common_directory = common_directory_of(git_directory, trusted=False)
    if common_directory is None:
        return None
    return GitLayout(
        git_directory=git_directory,
        common_directory=common_directory,
        worktrees=linked_worktrees_of(common_directory),
    )


def linked_worktrees_of(common_directory: Path) -> tuple[Path, ...]:
    """The linked worktrees of *common_directory* whose ``.git`` file and metadata point at each other (untrusted)."""
    registry = common_directory / WORKTREES_DIRNAME
    if registry.is_symlink() or not registry.is_dir():
        return ()
    worktrees: list[Path] = []
    for entry in sorted(registry.iterdir()):
        if entry.is_symlink() or not entry.is_dir():
            continue
        back_link = _read_stripped(entry / GITDIR_BACKLINK_FILENAME)
        if back_link is None or not Path(back_link).is_absolute():
            continue
        dot_git = Path(back_link)
        if _validated_linked_gitdir(dot_git) == entry.resolve():
            worktrees.append(dot_git.parent)
    return tuple(worktrees)


def _untrusted_git_directory(dot_git: Path) -> Path | None:
    if dot_git.is_symlink():
        return None
    if dot_git.is_dir():
        return dot_git if (dot_git / HEAD_FILENAME).is_file() else None
    return _validated_linked_gitdir(dot_git)


def _validated_linked_gitdir(dot_git: Path) -> Path | None:
    """The git directory a linked worktree's ``.git`` file names, when its back-link holds."""
    if dot_git.is_symlink() or not dot_git.is_file():
        return None
    target = _read_gitdir_pointer(dot_git)
    if target is None:
        return None
    gitdir = (dot_git.parent / target).resolve()
    if not (gitdir / HEAD_FILENAME).is_file():
        return None
    back_link = _read_stripped(gitdir / GITDIR_BACKLINK_FILENAME)
    if back_link is None or not Path(back_link).is_absolute():
        return None
    if Path(back_link).resolve() != dot_git.resolve():
        return None
    return gitdir


def _common_directory_from_layout(git_directory: Path) -> Path:
    """The shared directory git's own layout implies.

    A linked worktree keeps its metadata at ``<common>/worktrees/<name>``, so the common
    directory sits two levels above it. A ``.git`` directory is its own common directory.
    """
    if git_directory.name != ".git" and git_directory.parent.name == WORKTREES_DIRNAME:
        return git_directory.parent.parent.resolve()
    return git_directory.resolve()


def _read_gitdir_pointer(dot_git: Path) -> str | None:
    """The path a ``.git`` file's ``gitdir:`` line names, or None when the file is not one."""
    if not dot_git.is_file():
        return None
    text = _read_stripped(dot_git)
    if text is None or not text.startswith(GITDIR_PREFIX):
        return None
    return text.removeprefix(GITDIR_PREFIX).strip()


def _read_stripped(path: Path) -> str | None:
    try:
        return path.read_text(encoding="utf-8").strip()
    except (OSError, UnicodeDecodeError):
        return None
