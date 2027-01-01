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

"""The directory a run executes in, once the run may have removed its own worktree.

A run launched from inside a linked worktree executes there, and a pipeline that delivers that
worktree removes it before its last nodes run. Those nodes continue in the workspace root, the
directory the same pipeline executes in when it is launched from the main checkout.
"""

import sys
from pathlib import Path

from .git_worktree import git_directory_of

# Execution roots that were linked worktrees when a run of this process started in them, with the
# `.git/worktrees/<name>` directory of each: `git worktree remove` deletes both, a plain delete
# of the checkout leaves it behind.
_worktrees_at_start: dict[Path, Path] = {}


def note_execution_root(execution_root: Path) -> None:
    """Remember the git directory of an execution root that is a linked worktree."""
    if not (execution_root / ".git").is_file():
        return
    git_directory = git_directory_of(execution_root)
    if git_directory is not None:
        _worktrees_at_start[execution_root] = git_directory


def surviving_execution_root(execution_root: Path, workspace_root: Path) -> Path:
    """Return *execution_root*, or *workspace_root* once git removed the worktree a run started in.

    Only a worktree that existed when the run started and that git no longer registers is
    replaced. A directory that never existed, or that was deleted without `git worktree remove`,
    is returned unchanged, so a node still fails on it instead of working in the main checkout.
    """
    git_directory = _worktrees_at_start.get(execution_root)
    if git_directory is None or execution_root.exists() or git_directory.exists():
        return execution_root
    print(
        f"note: the run's worktree {execution_root} was removed; "
        f"its remaining nodes execute in {workspace_root}",
        file=sys.stderr,
    )
    return workspace_root
