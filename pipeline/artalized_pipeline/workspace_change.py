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

"""Workspace-change capture: what one node execution changed in its git work tree.

A snapshot is the HEAD commit plus a path -> content-hash map of the dirty and untracked
files. Two snapshots measure the files changed and commits made between them. Every git
failure degrades to "unknown" (None); nothing here raises.
"""

import sys
import threading
from dataclasses import dataclass, field
from pathlib import Path

from artalized_pipeline.host_git import host_git_output
from artalized_pipeline.identity import IdentityStore
from artalized_pipeline.worktree_lock import WorktreeLockStore


@dataclass(frozen=True)
class WorkspaceSnapshot:
    root: str
    head: str
    dirty_hashes: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class WorkspaceChange:
    files_changed: int
    commits_made: int


def _hash_path(root: Path, relative_path: str) -> str:
    hashed = host_git_output(root, "hash-object", "--", relative_path)
    return hashed.strip() if hashed else "<unreadable>"


def _hash_paths(root: Path, relative_paths: list[str]) -> dict[str, str]:
    """Content hash per path, in one git call when every path is a plain readable file.

    A path that is missing (a deletion), holds a newline, or any batch failure falls back to
    hashing that path on its own, so the result matches per-path hashing exactly.
    """
    hashes: dict[str, str] = {}
    batchable = [
        path
        for path in relative_paths
        if "\n" not in path and (root / path).is_file() and not (root / path).is_symlink()
    ]
    batched = None
    if batchable:
        batched = host_git_output(
            root, "hash-object", "--stdin-paths", stdin_text="\n".join(batchable) + "\n"
        )
    lines = batched.splitlines() if batched is not None else []
    if len(lines) == len(batchable):
        hashes.update(zip(batchable, (line.strip() for line in lines)))
    for path in relative_paths:
        if path not in hashes:
            hashes[path] = _hash_path(root, path)
    return hashes


def _dirty_paths(root: Path) -> list[str] | None:
    status = host_git_output(
        root, "status", "--porcelain", "-z", "--untracked-files=all", "--ignore-submodules=dirty"
    )
    paths: list[str] | None = None
    if status is not None:
        paths = []
        entries = iter(status.split("\0"))
        for entry in entries:
            if len(entry) < 4:
                continue
            paths.append(entry[3:])
            if entry[0] in "RC":
                next(entries, None)  # the rename source follows as its own field
    return paths


def capture_snapshot(root: Path | str) -> WorkspaceSnapshot | None:
    """Snapshot *root*, or None when it is not a git work tree or git fails."""
    root_path = Path(root)
    head = host_git_output(root_path, "rev-parse", "HEAD")
    paths = _dirty_paths(root_path) if head is not None else None
    snapshot: WorkspaceSnapshot | None = None
    if head is not None and paths is not None:
        hashes = _hash_paths(root_path, paths)
        snapshot = WorkspaceSnapshot(root=str(root_path), head=head.strip(), dirty_hashes=hashes)
    return snapshot


def measure_change(
    start: WorkspaceSnapshot | None, end: WorkspaceSnapshot | None
) -> WorkspaceChange | None:
    """Files changed and commits made between two snapshots; None when either is unknown."""
    if start is None or end is None:
        return None
    changed_paths = {
        path
        for path in set(start.dirty_hashes) | set(end.dirty_hashes)
        if start.dirty_hashes.get(path) != end.dirty_hashes.get(path)
    }
    commits_made = 0
    if start.head != end.head:
        committed = host_git_output(
            Path(end.root), "diff", "--name-only", f"{start.head}..{end.head}"
        )
        counted = host_git_output(
            Path(end.root), "rev-list", "--count", f"{start.head}..{end.head}"
        )
        if committed is None or counted is None or not counted.strip().isdigit():
            return None
        changed_paths |= {line for line in committed.splitlines() if line}
        commits_made = int(counted.strip())
    return WorkspaceChange(files_changed=len(changed_paths), commits_made=commits_made)


def git_toplevel(path: Path | str) -> str | None:
    """The git work-tree root containing *path*, or None outside a work tree."""
    output = host_git_output(Path(path), "rev-parse", "--show-toplevel")
    return output.strip() if output else None


@dataclass(frozen=True)
class _Execution:
    workspace_root: str
    start: WorkspaceSnapshot | None


class WorkspaceChangeTracker:
    """Records, per node execution, what it changed in its workspace (REQ-PIPELINE-151).

    `begin` snapshots the workspace right after a node run is created and stamps the node
    run's canonical workspace root; the terminal-transition listener snapshots again and
    records the attributed counts, `not_attributable` when another execution or another
    run's worktree lock could have written the same workspace meanwhile, or `unknown`.
    Capture never fails a node: every error is logged to stderr.
    """

    def __init__(self, identity_store: IdentityStore) -> None:
        self._identity_store = identity_store
        self._executions: dict[str, _Execution] = {}
        self._guard = threading.Lock()
        identity_store.add_terminal_node_run_listener(self.finish)

    def begin(self, node_run_id: str, execution_root: Path) -> None:
        try:
            root = git_toplevel(execution_root) or str(Path(execution_root).resolve())
            start = capture_snapshot(root)
            with self._guard:
                self._executions[node_run_id] = _Execution(root, start)
            self._identity_store.record_node_run_workspace_change(
                node_run_id, root, None, None, "unknown"
            )
        except Exception as error:
            print(
                f"warning: workspace change not started for {node_run_id}: {error}", file=sys.stderr
            )

    def finish(self, node_run: dict) -> None:
        with self._guard:
            execution = self._executions.pop(node_run["id"], None)
        if execution is None:
            return
        try:
            end = capture_snapshot(execution.workspace_root)
            attribution, change = self._attribute(node_run, execution, end)
            self._identity_store.record_node_run_workspace_change(
                node_run["id"],
                execution.workspace_root,
                change.files_changed if change else None,
                change.commits_made if change else None,
                attribution,
            )
        except Exception as error:
            print(
                f"warning: workspace change not recorded for {node_run['id']}: {error}",
                file=sys.stderr,
            )

    def _attribute(
        self,
        node_run: dict,
        execution: _Execution,
        end: WorkspaceSnapshot | None,
    ) -> tuple[str, WorkspaceChange | None]:
        attribution = "unknown"
        change: WorkspaceChange | None = None
        if execution.start is not None and end is not None:
            if self._shared_with_another_writer(node_run, execution.workspace_root):
                attribution = "not_attributable"
            else:
                change = measure_change(execution.start, end)
                attribution = "attributed" if change is not None else "unknown"
        return attribution, change

    def _shared_with_another_writer(self, node_run: dict, workspace_root: str) -> bool:
        overlapping = self._identity_store.concurrent_workspace_node_runs(
            node_run["id"],
            workspace_root,
            node_run["start_timestamp"],
            node_run.get("end_timestamp"),
        )
        held_elsewhere = False
        if not overlapping:
            lock_store = WorktreeLockStore(self._identity_store.db_path, self._identity_store)
            held_elsewhere = any(
                lock["worktree_path"] == str(Path(workspace_root).resolve())
                and lock["run_id"] != node_run["run_id"]
                for lock in lock_store.list_active_locks()
            )
        return bool(overlapping) or held_elsewhere


_TRACKER_ATTRIBUTE = "workspace_change_tracker"
_tracker_creation_guard = threading.Lock()


def tracker_for(identity_store: IdentityStore) -> WorkspaceChangeTracker:
    """The one tracker of *identity_store*, owned by that store and created on first use.

    The store holds the tracker as an attribute, so the tracker lives and dies with the
    store and no process-global registry exists.
    """
    with _tracker_creation_guard:
        tracker = getattr(identity_store, _TRACKER_ATTRIBUTE, None)
        if tracker is None:
            tracker = WorkspaceChangeTracker(identity_store)
            setattr(identity_store, _TRACKER_ATTRIBUTE, tracker)
    return tracker
