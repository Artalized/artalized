#!/usr/bin/env python3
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

"""Report the caller's ambient invocation context from its execution directory.

This is the reusable, standalone counterpart to the inline script in
demo/pipelines/terminal-context.yaml. It documents how a workflow reads the
ambient invocation context that the `ai` terminal entrypoint attaches to every
terminal-triggered run: the fields are derived from the *current working
directory*, so a node executing in the caller's worktree reports that worktree.

The reported fields mirror the shared invocation-context contract:

- ``cwd``: the absolute current working directory.
- ``branch``: the current git branch (``None`` outside a repository).
- ``worktree``: the git worktree root (``git rev-parse --show-toplevel``).
- ``repo_root``: the owning main checkout, derived from the parent of
  ``git rev-parse --git-common-dir`` so a linked worktree maps back to its main
  checkout.

All git lookups are best-effort: outside a repository (or with git absent) the
git-derived fields are ``None`` and only ``cwd`` is meaningful, so the reporter
stays usable in any directory. Run it standalone with:

    python3 demo/scripts/report_invocation_context.py
"""

import subprocess
from pathlib import Path

_GIT_TIMEOUT_SECONDS: float = 5.0


def _git(args: list[str]) -> str | None:
    """Run a read-only git command, returning trimmed stdout or ``None``.

    Any failure — git missing, not a repository, a timeout, or a non-zero exit
    — yields ``None`` so reporting never raises.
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


def _repo_root() -> str | None:
    """Resolve the owning main checkout root from ``git --git-common-dir``.

    ``git rev-parse --git-common-dir`` points at the shared ``.git`` directory;
    a linked worktree resolves it back to the main checkout, so its parent is
    the owning repository root.
    """
    common_dir = _git(["rev-parse", "--git-common-dir"])
    if common_dir is None:
        return None
    return str(Path(common_dir).resolve().parent)


def gather_invocation_context() -> dict[str, str | None]:
    """Gather the caller's invocation context from the current directory."""
    return {
        "cwd": str(Path.cwd()),
        "branch": _git(["rev-parse", "--abbrev-ref", "HEAD"]),
        "worktree": _git(["rev-parse", "--show-toplevel"]),
        "repo_root": _repo_root(),
    }


def main() -> None:
    context = gather_invocation_context()
    for field in ("cwd", "branch", "worktree", "repo_root"):
        value = context[field] if context[field] is not None else "<not a git repository>"
        print(f"{field}={value}")


if __name__ == "__main__":
    main()
