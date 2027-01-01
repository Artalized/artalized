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

"""Size-cap retention for node execution history (REQ-SERVER-039 D-5).

History is kept until state.db plus its WAL plus the blob directory reach the
cap from `~/.artalized/config.toml` `[server]`. Past the cap the oldest
executions lose their detail (inputs, output, output detail, per-turn rows,
offered-context rows, invocation transcripts, replay-snapshot parts and any blob no remaining row
references); their aggregate columns (status,
durations, usage totals, definition hash) stay and `detail_pruned` is set. A
non-terminal execution is never pruned.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.history_blobs import (
    blob_root_for,
    blobs_total_bytes,
    delete_blob,
    delete_variable_blob_references,
)
from artalized_pipeline.history_config import load_history_settings_or_defaults

from .kept_session_stores import remove_kept_store_of_pruned_run

_TERMINAL_STATUSES = ("completed", "failed", "cancelled", "skipped")
_PRUNE_BATCH = 1


@dataclass(frozen=True)
class StorageReport:
    cap_bytes: int
    current_bytes: int
    blob_bytes: int

    def to_dict(self) -> dict:
        return {
            "cap_bytes": self.cap_bytes,
            "current_bytes": self.current_bytes,
            "blob_bytes": self.blob_bytes,
        }


def _database_bytes(db_path: Path) -> int:
    """Live database pages (free pages excluded) plus the WAL file.

    The WAL is checkpointed and truncated first: a prune appends frames to the
    WAL, so measuring it unfolded would report growth for work that freed pages.
    """
    total = 0
    if db_path.exists():
        conn = sqlite3.connect(db_path)
        try:
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
            page_size = conn.execute("PRAGMA page_size").fetchone()[0]
            page_count = conn.execute("PRAGMA page_count").fetchone()[0]
            free_pages = conn.execute("PRAGMA freelist_count").fetchone()[0]
            total = (page_count - free_pages) * page_size
        finally:
            conn.close()
    wal_path = Path(f"{db_path}-wal")
    if wal_path.exists():
        total += wal_path.stat().st_size
    return total


def current_size_bytes(db_path: Path) -> int:
    """state.db + WAL + blob directory, the figure the cap is compared against."""
    return _database_bytes(db_path) + blobs_total_bytes(blob_root_for(db_path))


def storage_report(db_path: Path, cap_bytes: int | None = None) -> StorageReport:
    cap = cap_bytes if cap_bytes is not None else load_history_settings_or_defaults().size_cap_bytes
    return StorageReport(
        cap_bytes=cap,
        current_bytes=current_size_bytes(db_path),
        blob_bytes=blobs_total_bytes(blob_root_for(db_path)),
    )


def _referenced_digests(conn: sqlite3.Connection) -> set[str]:
    """Every blob digest any payload still points at, from the single refs registry."""
    return {row[0] for row in conn.execute("SELECT digest FROM history_blob_refs")}


def _delete_unreferenced_blobs(conn: sqlite3.Connection, blob_root: Path, candidates: set[str]):
    for digest in candidates - _referenced_digests(conn):
        delete_blob(blob_root, digest)


def _run_is_finished(conn: sqlite3.Connection, run_id: str) -> bool:
    """True when the run is terminal (or gone); its node outputs are then never read again."""
    try:
        status_row = conn.execute("SELECT status FROM runs WHERE id = ?", (run_id,)).fetchone()
    except sqlite3.OperationalError:  # no runs table yet
        return True
    return status_row is None or status_row[0] in _TERMINAL_STATUSES


def _prunable_variable_scopes(conn: sqlite3.Connection, row: sqlite3.Row) -> list[str]:
    """The run-variable scopes holding this execution's detail that may be dropped.

    Inputs always go. The output copy in `run_variables` goes only once the run
    has finished: until then a downstream node may still resolve it. Leaving
    the output behind kept its blob referenced, so a large output was never
    released however far over the cap the store was.
    """
    node_scope = f"nodes.{row['node_id']}"
    scopes = [f"{node_scope}.input"]
    if _run_is_finished(conn, row["run_id"]):
        scopes.append(f"{node_scope}.output")
    return scopes


def _prune_audit_verdicts(conn: sqlite3.Connection, node_run_id: str) -> None:
    """Drop an execution's per-run audit verdicts, its audit cost and their cache entries.

    A deep verdict stays: it belongs to a node definition and rests on several executions, so
    it stands until that definition changes (REQ-PIPELINE-152).
    """
    try:
        conn.execute(
            "DELETE FROM node_audit_cache WHERE verdict_id IN "
            "(SELECT id FROM node_run_audit_verdicts "
            "WHERE node_run_id = ? AND deep_audit_id IS NULL)",
            (node_run_id,),
        )
        conn.execute(
            "DELETE FROM node_run_audit_verdicts WHERE node_run_id = ? AND deep_audit_id IS NULL",
            (node_run_id,),
        )
        conn.execute("DELETE FROM node_run_audit_costs WHERE node_run_id = ?", (node_run_id,))
    except sqlite3.OperationalError:  # database predates the audit tables
        pass


def _prune_replay_snapshot(conn: sqlite3.Connection, node_run_id: str) -> None:
    """Mark an execution's replay snapshot pruned and clear its stored parts.

    The row stays so a later replay reports `pruned` rather than `absent`; its
    blob references are dropped by the caller with the execution's other refs.
    """
    try:
        conn.execute(
            "UPDATE node_run_replay_snapshots SET pruned = 1, rendered_prompt = NULL, "
            "session_transcript = NULL, workspace_diff = NULL WHERE node_run_id = ?",
            (node_run_id,),
        )
    except sqlite3.OperationalError:  # database predates the snapshot table
        pass


def _prune_execution(conn: sqlite3.Connection, row: sqlite3.Row) -> set[str]:
    """Drop one execution's detail; return the blob digests it referenced."""
    node_run_id = row["id"]
    candidates = {
        ref[0]
        for ref in conn.execute(
            "SELECT digest FROM history_blob_refs WHERE node_run_id = ?", (node_run_id,)
        )
    }
    scope_run_id = row["variable_scope"] or row["run_id"]
    for scope in _prunable_variable_scopes(conn, row):
        try:
            conn.execute(
                "DELETE FROM run_variables WHERE run_id = ? AND scope = ?",
                (scope_run_id, scope),
            )
        except sqlite3.OperationalError:  # no run has written variables yet
            pass
        candidates |= delete_variable_blob_references(conn, scope_run_id, scope)
    conn.execute("DELETE FROM node_run_turns WHERE node_run_id = ?", (node_run_id,))
    for detail_table in ("node_run_offered_context", "node_run_transcripts"):
        try:
            conn.execute(f"DELETE FROM {detail_table} WHERE node_run_id = ?", (node_run_id,))
        except sqlite3.OperationalError:  # database predates this table
            pass
    _prune_audit_verdicts(conn, node_run_id)
    _prune_replay_snapshot(conn, node_run_id)
    conn.execute("DELETE FROM history_blob_refs WHERE node_run_id = ?", (node_run_id,))
    conn.execute(
        "UPDATE node_runs SET output = NULL, output_detail = NULL, detail_pruned = 1 WHERE id = ?",
        (node_run_id,),
    )
    return candidates


def prune_to_cap(db_path: Path, cap_bytes: int | None = None) -> int:
    """Prune the oldest executions' detail until under the cap; return how many were pruned."""
    cap = cap_bytes if cap_bytes is not None else load_history_settings_or_defaults().size_cap_bytes
    blob_root = blob_root_for(db_path)
    pruned = 0
    pruned_run_ids: set[str] = set()
    while current_size_bytes(db_path) > cap:
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        try:
            placeholders = ",".join("?" for _ in _TERMINAL_STATUSES)
            rows = conn.execute(
                "SELECT id, run_id, node_id, variable_scope "
                f"FROM node_runs WHERE detail_pruned = 0 AND status IN ({placeholders}) "
                "ORDER BY start_timestamp ASC, id ASC LIMIT ?",
                (*_TERMINAL_STATUSES, _PRUNE_BATCH),
            ).fetchall()
            if not rows:
                break
            candidates: set[str] = set()
            for row in rows:
                candidates |= _prune_execution(conn, row)
            conn.commit()
            _delete_unreferenced_blobs(conn, blob_root, candidates)
            pruned += len(rows)
            pruned_run_ids.update(row["run_id"] for row in rows)
        finally:
            conn.close()
    for run_id in pruned_run_ids:
        remove_kept_store_of_pruned_run(db_path, run_id)
    return pruned
