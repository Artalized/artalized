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

"""The session store of a failed or cancelled run, kept for its continuation (REQ-PIPELINE-134 AC-005).

An agent node that resumes a session (`context: shared`, `context: fork`,
`base_session`) needs the store the session was recorded in. The run-scoped
scratch directories are removed when the engine exits, so a run that ends
`failed` or `cancelled` first moves its session stores to
`<config_root>/runs/<run_id>/`, without the copy of the operator's
credentials, and a continuation restores them into its own scratch directory.
The kept store is removed when the chain ends `completed` or the source run's
history is pruned.
"""

import contextlib
import shutil
from pathlib import Path

from artalized_pipeline.config_root import config_root
from artalized_pipeline.host_claude_session import CLAUDE_OAUTH_CREDENTIALS_FILENAME

KEPT_RUNS_DIRNAME = "runs"

# Scratch subdirectories of a run that hold agent session stores (the plain run
# home holds no session and is never kept).
SESSION_STORE_SUBDIRS: tuple[str, ...] = ("claude-home", "claude-oauth-session")

# What the stores hold besides sessions and is never kept: the operator's credential copy, and the
# caches of the tools an agent ran (a package cache alone is tens of thousands of files, which took
# longer to copy than the grace period the server gives a cancelled engine).
_NOT_KEPT = (CLAUDE_OAUTH_CREDENTIALS_FILENAME, ".cache")


def kept_session_store_root(workspace_root: Path | str, run_id: str) -> Path:
    """Return `<config_root>/runs/<run_id>`, where the session stores of a run are kept.

    The directory is shared with the run's other artifacts (patched copies, repair evidence and
    findings), so the store is only the :data:`SESSION_STORE_SUBDIRS` inside it.
    """
    return config_root(workspace_root) / KEPT_RUNS_DIRNAME / run_id


def kept_session_store_exists(workspace_root: Path | str, run_id: str) -> bool:
    """Return whether a kept session store of *run_id* is present."""
    root = kept_session_store_root(workspace_root, run_id)
    return any((root / subdir).is_dir() for subdir in SESSION_STORE_SUBDIRS)


def keep_session_store(workspace_root: Path | str, run_id: str, scratch_root: Path) -> bool:
    """Copy the session stores under *scratch_root*/*run_id* into the kept location.

    The credential copy the OAuth-session grant writes and tool caches are left out. Returns
    whether anything was kept; best effort, so a copy failure never masks the
    run's own outcome.
    """
    kept_root = kept_session_store_root(workspace_root, run_id)
    kept_any = False
    for subdir in SESSION_STORE_SUBDIRS:
        source = scratch_root / run_id / subdir
        if not source.is_dir():
            continue
        try:
            shutil.copytree(
                source,
                kept_root / subdir,
                dirs_exist_ok=True,
                ignore=shutil.ignore_patterns(*_NOT_KEPT),
            )
            kept_any = True
        except OSError:
            continue
    return kept_any


def restore_session_store(
    workspace_root: Path | str, source_run_id: str, target_run_id: str, scratch_root: Path
) -> bool:
    """Copy the kept session stores of *source_run_id* into the scratch of *target_run_id*."""
    kept_root = kept_session_store_root(workspace_root, source_run_id)
    restored_any = False
    for subdir in SESSION_STORE_SUBDIRS:
        source = kept_root / subdir
        if not source.is_dir():
            continue
        try:
            shutil.copytree(source, scratch_root / target_run_id / subdir, dirs_exist_ok=True)
            restored_any = True
        except OSError:
            continue
    return restored_any


def remove_kept_session_store(workspace_root: Path | str, run_id: str) -> bool:
    """Remove the kept session store of *run_id*; returns whether one was there.

    Only the session-store subdirectories go: the run directory also holds the repair finding and
    patched copy a watchdog repair of the run published, which the integration reads after the run
    has ended. The run directory is removed only when nothing else is left in it.
    """
    root = kept_session_store_root(workspace_root, run_id)
    existed = kept_session_store_exists(workspace_root, run_id)
    for subdir in SESSION_STORE_SUBDIRS:
        shutil.rmtree(root / subdir, ignore_errors=True)
    with contextlib.suppress(OSError):
        root.rmdir()
    return existed
