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

"""Client-side gathering of the caller's ambient invocation facts.

The terminal entrypoint attaches where the developer launched it from to every
run. Per the resolved open question, the client sends only *normalized facts* —
it does not resolve them against registered workspaces (that is a server
concern). The facts are:

- ``cwd``: the absolute, symlink-resolved current working directory.
- ``branch``: the current git branch (``None`` outside a repo).
- ``worktree``: the git worktree root (``git rev-parse --show-toplevel``).
- ``repo_root``: the owning main checkout, derived from ``git rev-parse
  --git-common-dir`` (its parent), so a linked worktree maps back to its main
  checkout (``None`` when the common git directory is not named ``.git``).

All git lookups are best-effort: outside a repository (or with git absent) the
git-derived fields are simply ``None`` and only ``cwd`` is reported, so the
entrypoint stays usable in any directory.
"""

import os
import subprocess
from pathlib import Path

_GIT_TIMEOUT_SECONDS: float = 5.0


def _git(args: list[str]) -> str | None:
    """Run a read-only git command, returning trimmed stdout or ``None``.

    Any failure — git missing, not a repository, a timeout, or a non-zero exit
    — yields ``None`` so gathering never raises and never blocks the terminal.
    """
    trimmed_stdout = None
    try:
        completed = subprocess.run(
            ["git", *args],
            timeout=_GIT_TIMEOUT_SECONDS,
            text=True,
            capture_output=True,
        )
    except (subprocess.SubprocessError, OSError):
        completed = None
    if completed is not None and completed.returncode == 0:
        trimmed_stdout = completed.stdout.strip() or None
    return trimmed_stdout


def main_checkout_root(path: Path) -> str | None:
    """Return the main checkout of the repository containing ``path``.

    ``git rev-parse --git-common-dir`` points at the shared ``.git`` directory of
    the main checkout, so a linked worktree maps back to the checkout that owns it.
    Returns ``None`` outside a repository, and when the common git directory is not
    a ``.git`` directory (a submodule, a separate git dir), since its parent is then
    not a checkout.
    """
    output = _git(["-C", str(path), "rev-parse", "--git-common-dir"])
    if output is None:
        return None
    common_dir = path / output
    return os.path.realpath(common_dir.parent) if common_dir.name == ".git" else None


def gather_invocation_context() -> dict[str, str | None]:
    """Collect the caller's normalized invocation facts for the trigger message.

    Returns a plain dict (the wire shape the server's resolver consumes). Only
    ``cwd`` is guaranteed present; the git-derived fields are ``None`` when the
    caller is not inside a git repository.
    """
    cwd = os.path.realpath(os.getcwd())
    worktree = _git(["rev-parse", "--show-toplevel"])
    branch = _git(["rev-parse", "--abbrev-ref", "HEAD"])
    return {
        "cwd": cwd,
        "branch": branch,
        "worktree": os.path.realpath(worktree) if worktree else None,
        "repo_root": main_checkout_root(Path(cwd)),
    }
