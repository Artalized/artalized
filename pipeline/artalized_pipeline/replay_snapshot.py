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

"""Replay snapshot of one node execution (REQ-PIPELINE-108 AC-006).

A snapshot stores only what no other table already records: the rendered
prompt, the session transcript as it stood at node start and the uncommitted
workspace diff. Large parts are history blobs registered in `history_blob_refs`
under the node-run id, so the size-cap retention prunes them with the
execution. Everything else a replay needs is referenced from its existing
table at load time: resolved inputs (`run_variables`), served model
(`node_run_usage`), offered context (`node_run_offered_context`), invocation
transcripts (`node_run_transcripts`) and the execution-root commit (`node_runs`).

The DDL is mirrored in `server/artalized_server/run_monitor.py` per the
two-writer convention.
"""

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from artalized_pipeline.history_blobs import (
    blob_digest_of,
    blob_path,
    blob_root_for,
    load,
    record_blob_reference,
    store_if_large,
)
from artalized_pipeline.history_config import load_history_settings_or_defaults
from artalized_pipeline.host_git import host_git_environment
from artalized_pipeline.timestamps import now_iso8601

SNAPSHOT_VERSION = 1

PART_PRESENT = "present"
PART_PRUNED = "pruned"
PART_ABSENT = "absent"

# Snapshot columns whose text is stored inline or, when large, as a blob reference.
STORED_PARTS = ("rendered_prompt", "session_transcript", "workspace_diff")

_GIT_TIMEOUT_SECONDS = 120

# Engine-owned state that can sit untracked inside the workspace (the identity
# database, its WAL files and the history blob store). Folding it into the diff
# would nest every earlier diff in the next one and grow the snapshot without
# bound.
_ENGINE_STATE_EXCLUDES = (
    ":(exclude).artalized",
    ":(exclude)state.db*",
    ":(exclude)blobs",
)
_BUSY_TIMEOUT_SECONDS = 30.0

REPLAY_SNAPSHOT_DDL = """
    CREATE TABLE IF NOT EXISTS node_run_replay_snapshots (
        node_run_id               TEXT PRIMARY KEY,
        run_id                    TEXT NOT NULL,
        node_id                   TEXT NOT NULL,
        attempt_number            INTEGER NOT NULL,
        snapshot_version          INTEGER NOT NULL,
        rendered_prompt           TEXT,
        session_transcript        TEXT,
        workspace_diff            TEXT,
        execution_root_commit_ref TEXT,
        pruned                    INTEGER NOT NULL DEFAULT 0,
        captured_at               TEXT NOT NULL
    );
"""


def ensure_snapshot_table(conn: sqlite3.Connection) -> None:
    """Create `node_run_replay_snapshots` (idempotent)."""
    conn.executescript(REPLAY_SNAPSHOT_DDL)


@dataclass(frozen=True)
class SnapshotSeed:
    """What the engine captures at node start, handed to `create_node_run`.

    Its presence asks for a snapshot row; `workspace_diff` is `None` for a
    clean tree.
    """

    workspace_diff: str | None


@dataclass(frozen=True)
class SnapshotPart:
    """One part of a snapshot and whether it can still be used."""

    state: str
    value: Any = None


@dataclass(frozen=True)
class ReplaySnapshot:
    """A snapshot with every part resolved from its own source."""

    node_run_id: str
    run_id: str
    node_id: str
    attempt_number: int
    snapshot_version: int
    captured_at: str
    pruned: bool
    commit_copy_consistent: bool
    parts: dict[str, SnapshotPart] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Capture
# ---------------------------------------------------------------------------


def _run_git(
    root: Path, *args: str, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess | None:
    """Run git in *root*, without the programs its config names; `None` when git is absent or times out."""
    result: subprocess.CompletedProcess | None
    try:
        result = subprocess.run(
            ["git", *args],
            cwd=root,
            capture_output=True,
            env=host_git_environment(root, env),
            timeout=_GIT_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        result = None
    return result


def git_output(root: Path, *args: str) -> str | None:
    """Return the stripped stdout of `git <args>` in *root*, or `None` when it did not succeed."""
    result = _run_git(root, *args)
    output: str | None = None
    if result is not None and result.returncode == 0:
        output = result.stdout.decode("utf-8", errors="replace").strip()
    return output


def capture_workspace_diff(exec_root: Path) -> str | None:
    """Return the uncommitted change set of *exec_root* as a `git apply --binary` diff.

    Staged, unstaged and untracked changes are folded into one diff against
    HEAD. The real index is never touched: the changes are staged into a
    private copy of it selected through `GIT_INDEX_FILE`. Engine state kept in
    the workspace (`state.db*`, `blobs/`, `.artalized/`) is left out. `None` for a clean
    tree, a directory outside a repository, or a repository without a commit.
    """
    index_probe = _run_git(exec_root, "rev-parse", "--git-path", "index")
    head_probe = _run_git(exec_root, "rev-parse", "--verify", "-q", "HEAD")
    if (
        index_probe is None
        or index_probe.returncode != 0
        or head_probe is None
        or head_probe.returncode != 0
    ):
        return None
    real_index = Path(exec_root) / index_probe.stdout.decode().strip()
    diff_text: str | None = None
    with tempfile.TemporaryDirectory(prefix="artalized-replay-index-") as scratch:
        private_index = Path(scratch) / "index"
        if real_index.is_file():
            shutil.copyfile(real_index, private_index)
        env = {**os.environ, "GIT_INDEX_FILE": str(private_index)}
        staged = _run_git(exec_root, "add", "-A", "--", ".", *_ENGINE_STATE_EXCLUDES, env=env)
        diff = (
            _run_git(
                exec_root,
                "diff",
                "--cached",
                "--binary",
                "--no-ext-diff",
                "--no-textconv",
                "HEAD",
                env=env,
            )
            if staged is not None and staged.returncode == 0
            else None
        )
        if diff is not None and diff.returncode == 0 and diff.stdout:
            diff_text = diff.stdout.decode("utf-8", errors="replace")
    return diff_text


def capture_session_transcript(config_dir: Path, session_id: str) -> str | None:
    """Return the JSONL of session *session_id* under *config_dir*, or `None` when absent.

    Located the way the sidechain locator does it:
    `<config_dir>/projects/*/<session_id>.jsonl`.
    """
    matches = sorted(Path(config_dir).glob(f"projects/*/{session_id}.jsonl"))
    transcript: str | None = None
    if matches:
        try:
            transcript = matches[0].read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            transcript = None
    return transcript


def record_snapshot(
    conn: sqlite3.Connection,
    blob_root: Path,
    threshold_bytes: int | None,
    node_run_id: str,
    parts: dict[str, str | None],
) -> bool:
    """Create or extend the snapshot of *node_run_id* with the given stored *parts*.

    A part passed as `None` records "nothing to capture" (a clean workspace, a
    node that resumed no session) and still creates the row. Run, node and
    attempt are read from the node run. Returns `False` when the node run does
    not exist.

    Raises:
        ValueError: if *parts* names something that is not a stored part.
    """
    unknown = set(parts) - set(STORED_PARTS)
    if unknown:
        raise ValueError(f"unknown snapshot parts: {sorted(unknown)}")
    node_run = conn.execute(
        "SELECT run_id, node_id, attempt, execution_root_commit FROM node_runs WHERE id = ?",
        (node_run_id,),
    ).fetchone()
    if node_run is None:
        return False
    conn.execute(
        "INSERT OR IGNORE INTO node_run_replay_snapshots "
        "(node_run_id, run_id, node_id, attempt_number, snapshot_version, "
        "execution_root_commit_ref, captured_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
        (
            node_run_id,
            node_run[0],
            node_run[1],
            node_run[2],
            SNAPSHOT_VERSION,
            node_run[3],
            now_iso8601(),
        ),
    )
    for part_name, text in parts.items():
        stored = (
            store_if_large(blob_root, text, threshold_bytes)
            if text is not None and threshold_bytes is not None
            else text
        )
        conn.execute(
            f"UPDATE node_run_replay_snapshots SET {part_name} = ? WHERE node_run_id = ?",
            (stored, node_run_id),
        )
        record_blob_reference(conn, node_run_id, f"snapshot/{part_name}", stored)
    return True


def capture_parts(
    db_path: Path,
    node_run_id: str | None,
    parts: dict[str, str | None],
    threshold_bytes: int | None = None,
) -> bool:
    """Best-effort `record_snapshot` over a short-lived connection to *db_path*.

    A bare connection, not an `IdentityStore`, because this runs on every node
    execution and must not repeat the store's schema migration chain. Any
    failure is logged to stderr and returns `False`: capture never fails a node.
    """
    recorded = False
    if node_run_id is not None:
        effective_threshold = (
            threshold_bytes
            if threshold_bytes is not None
            else load_history_settings_or_defaults().blob_threshold_bytes
        )
        try:
            conn = sqlite3.connect(str(db_path), timeout=_BUSY_TIMEOUT_SECONDS)
            try:
                ensure_snapshot_table(conn)
                recorded = record_snapshot(
                    conn, blob_root_for(Path(db_path)), effective_threshold, node_run_id, parts
                )
                conn.commit()
            finally:
                conn.close()
        except (sqlite3.Error, OSError) as error:
            print(
                f"warning: replay snapshot not recorded for node run {node_run_id}: {error}",
                file=sys.stderr,
            )
    return recorded


# ---------------------------------------------------------------------------
# Load
# ---------------------------------------------------------------------------


def _stored_part(blob_root: Path, stored: str | None, pruned: bool) -> SnapshotPart:
    """Resolve a snapshot-owned column: inline text, a blob, or its absence."""
    part: SnapshotPart
    if pruned:
        part = SnapshotPart(PART_PRUNED)
    elif stored is None:
        part = SnapshotPart(PART_ABSENT)
    else:
        digest = blob_digest_of(stored)
        if digest is not None and not blob_path(blob_root, digest).is_file():
            part = SnapshotPart(PART_PRUNED)
        else:
            part = SnapshotPart(PART_PRESENT, load(blob_root, stored))
    return part


def _referenced_part(value: Any, detail_pruned: bool) -> SnapshotPart:
    """Wrap a value read from another table; empty means pruned or never recorded."""
    part: SnapshotPart
    if value:
        part = SnapshotPart(PART_PRESENT, value)
    elif detail_pruned:
        part = SnapshotPart(PART_PRUNED)
    else:
        part = SnapshotPart(PART_ABSENT)
    return part


def _resolved_inputs(
    cursor: sqlite3.Cursor, blob_root: Path, node_run: sqlite3.Row
) -> dict[str, str]:
    """Return the node's recorded input values from the variable store."""
    scope_run_id = node_run["variable_scope"] or node_run["run_id"]
    try:
        rows = cursor.execute(
            "SELECT key, value FROM run_variables WHERE run_id = ? AND scope = ?",
            (scope_run_id, f"nodes.{node_run['node_id']}.input"),
        ).fetchall()
    except sqlite3.OperationalError:
        rows = []
    return {row["key"]: load(blob_root, row["value"]) for row in rows}


def _served_model(cursor: sqlite3.Cursor, node_run_id: str) -> str | None:
    row = cursor.execute(
        "SELECT served_model FROM node_run_usage WHERE node_run_id = ? "
        "AND served_model IS NOT NULL ORDER BY attempt_number DESC, rowid DESC LIMIT 1",
        (node_run_id,),
    ).fetchone()
    return row["served_model"] if row else None


def _offered_context(cursor: sqlite3.Cursor, node_run_id: str) -> dict[str, Any] | None:
    row = cursor.execute(
        "SELECT builtin_tools, mcp_servers, instruction_files FROM node_run_offered_context "
        "WHERE node_run_id = ? ORDER BY attempt_number DESC, rowid DESC LIMIT 1",
        (node_run_id,),
    ).fetchone()
    offered: dict[str, Any] | None = None
    if row is not None:
        offered = {
            column: None if row[column] is None else json.loads(row[column])
            for column in ("builtin_tools", "mcp_servers", "instruction_files")
        }
    return offered


def _invocation_transcripts(
    cursor: sqlite3.Cursor, blob_root: Path, node_run_id: str
) -> list[dict[str, Any]]:
    rows = cursor.execute(
        "SELECT attempt_number, command, transcript, stderr FROM node_run_transcripts "
        "WHERE node_run_id = ? ORDER BY attempt_number, created_at, rowid",
        (node_run_id,),
    ).fetchall()
    return [
        {
            "attempt_number": row["attempt_number"],
            "command": json.loads(row["command"]),
            "transcript": load(blob_root, row["transcript"]) if row["transcript"] else None,
            "stderr": load(blob_root, row["stderr"]) if row["stderr"] else None,
        }
        for row in rows
    ]


def load_snapshot(
    conn: sqlite3.Connection, blob_root: Path, node_run_id: str
) -> ReplaySnapshot | None:
    """Return the snapshot of *node_run_id* with every part resolved, or `None` without one.

    Each part reports `present`, `pruned` (the row says pruned, or a blob whose
    file is gone) or `absent` (never captured, such as the session transcript
    of a node that resumed no session).
    """
    cursor = conn.cursor()
    cursor.row_factory = sqlite3.Row
    snapshot_row = cursor.execute(
        "SELECT * FROM node_run_replay_snapshots WHERE node_run_id = ?", (node_run_id,)
    ).fetchone()
    node_run = cursor.execute(
        "SELECT run_id, node_id, variable_scope, execution_root_commit, detail_pruned "
        "FROM node_runs WHERE id = ?",
        (node_run_id,),
    ).fetchone()
    snapshot: ReplaySnapshot | None = None
    if snapshot_row is not None and node_run is not None:
        pruned = bool(snapshot_row["pruned"])
        detail_pruned = pruned or bool(node_run["detail_pruned"])
        parts = {name: _stored_part(blob_root, snapshot_row[name], pruned) for name in STORED_PARTS}
        parts["resolved_inputs"] = _referenced_part(
            _resolved_inputs(cursor, blob_root, node_run), detail_pruned
        )
        parts["served_model"] = _referenced_part(_served_model(cursor, node_run_id), detail_pruned)
        parts["offered_context"] = _referenced_part(
            _offered_context(cursor, node_run_id), detail_pruned
        )
        parts["invocation_transcript"] = _referenced_part(
            _invocation_transcripts(cursor, blob_root, node_run_id), detail_pruned
        )
        parts["execution_root_commit"] = _referenced_part(node_run["execution_root_commit"], False)
        snapshot = ReplaySnapshot(
            node_run_id=node_run_id,
            run_id=snapshot_row["run_id"],
            node_id=snapshot_row["node_id"],
            attempt_number=snapshot_row["attempt_number"],
            snapshot_version=snapshot_row["snapshot_version"],
            captured_at=snapshot_row["captured_at"],
            pruned=pruned,
            commit_copy_consistent=(
                snapshot_row["execution_root_commit_ref"] == node_run["execution_root_commit"]
            ),
            parts=parts,
        )
    return snapshot
