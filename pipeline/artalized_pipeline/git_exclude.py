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

"""Git helpers run outside the sandbox: `.artalized/` exclusion and the execution-root HEAD commit."""

import subprocess
from enum import Enum
from pathlib import Path

from artalized_pipeline.host_git import host_git_environment

ARTALIZED_EXCLUDE_ENTRY = ".artalized/"
_EXCLUDE_ENTRY_SPELLINGS = {".artalized/", ".artalized"}


class GitExcludeError(RuntimeError):
    """A git invocation needed for exclusion handling failed."""


class IgnoreMode(str, Enum):
    TRACKED = "tracked"
    LOCAL_EXCLUDE = "local-exclude"
    EXTERNAL = "external"


def parse_ignore_mode(value: object) -> IgnoreMode | None:
    """Map a wire value to an IgnoreMode; absent gives TRACKED, unknown gives None."""
    if value is None:
        return IgnoreMode.TRACKED
    if not isinstance(value, str):
        return None
    try:
        return IgnoreMode(value)
    except ValueError:
        return None


def validate_ignore_mode_for_root(mode: IgnoreMode, external: bool) -> str | None:
    """Return an error code when the mode and root disagree (external pairs only with external)."""
    error = None
    if external and mode is not IgnoreMode.EXTERNAL:
        error = "ignore_mode_external_required"
    elif not external and mode is IgnoreMode.EXTERNAL:
        error = "ignore_mode_external_requires_external_root"
    return error


def _git(root: Path, *args: str) -> subprocess.CompletedProcess:
    """Run git in *root* without the programs its config names; an unreadable config is a failed run."""
    command = ["git", "-C", str(root), *args]
    try:
        environment = host_git_environment(root)
    except (OSError, subprocess.SubprocessError) as error:
        return subprocess.CompletedProcess(command, 128, "", str(error))
    return subprocess.run(command, check=False, capture_output=True, text=True, env=environment)


def head_commit(root: Path) -> str | None:
    """Return `git rev-parse HEAD` of *root*, or `None` outside a repo or without git."""
    commit: str | None = None
    try:
        completed = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        if completed.returncode == 0:
            commit = completed.stdout.strip() or None
    except (OSError, subprocess.SubprocessError):
        commit = None
    return commit


def exclude_file_path(root: Path) -> Path:
    """Resolve the exclude file git itself reads (correct for worktrees)."""
    result = _git(root, "rev-parse", "--git-path", "info/exclude")
    if result.returncode != 0:
        raise GitExcludeError(result.stderr.strip() or "git rev-parse failed")
    resolved = Path(result.stdout.strip())
    return resolved if resolved.is_absolute() else Path(root) / resolved


def _append_exclude_entry(root: Path, entry: str, spellings: set[str]) -> bool:
    exclude_file = exclude_file_path(root)
    exclude_file.parent.mkdir(parents=True, exist_ok=True)
    existing = exclude_file.read_text() if exclude_file.exists() else ""
    if any(line.strip() in spellings for line in existing.splitlines()):
        return False
    separator = "" if not existing or existing.endswith("\n") else "\n"
    with exclude_file.open("a") as handle:
        handle.write(f"{separator}{entry}\n")
    return True


def ensure_artalized_excluded(root: Path) -> bool:
    """Append `.artalized/` to the exclude file once; True when it wrote."""
    return _append_exclude_entry(root, ARTALIZED_EXCLUDE_ENTRY, _EXCLUDE_ENTRY_SPELLINGS)


def ensure_path_excluded(root: Path, entry: str) -> bool:
    """Append one repository-relative path to the exclude file once; True when it wrote."""
    return _append_exclude_entry(root, entry, {entry, f"/{entry}"})


def is_artalized_ignored(root: Path) -> bool:
    result = _git(root, "check-ignore", "-q", ARTALIZED_EXCLUDE_ENTRY)
    if result.returncode not in (0, 1):
        raise GitExcludeError(result.stderr.strip() or "git check-ignore failed")
    return result.returncode == 0


def tracked_artalized_files(root: Path) -> list[str]:
    result = _git(root, "ls-files", "--", ".artalized")
    if result.returncode != 0:
        raise GitExcludeError(result.stderr.strip() or "git ls-files failed")
    return [line for line in result.stdout.splitlines() if line]
