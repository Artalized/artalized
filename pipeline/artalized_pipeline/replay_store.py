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

"""Storage of node replay comparisons and their samples (REQ-PIPELINE-108).

A replay re-runs one recorded node execution, original or patched, and keeps
the outcome as a comparison keyed by both definition hashes so a before/after
view can look up the stored replays of the pair it shows. Large outputs are
stored by reference through the history blob store and registered with the
comparison id as owner, so retention counts them.

Functions take an open connection and never commit; the caller owns the
transaction.

The module lives in the pipeline package because the replay worker, which the
server spawns, records its samples through it and the engine never imports
`artalized_server` (the dependency runs one way). The server re-exports it as
`artalized_server.replay_store`.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import uuid6

from artalized_pipeline import history_blobs

_COMPARISON_DDL = """
    CREATE TABLE IF NOT EXISTS node_replay_comparisons (
        id                TEXT PRIMARY KEY,
        project_id        TEXT NOT NULL,
        replay_run_id     TEXT NOT NULL,
        source_node_run_id TEXT NOT NULL,
        node_identity     TEXT NOT NULL,
        definition_hash_a TEXT NOT NULL,
        definition_hash_b TEXT NOT NULL,
        patch_blob        TEXT,
        dispatch_class    TEXT NOT NULL CHECK (dispatch_class IN ('sampled', 'single')),
        samples_per_side  INTEGER NOT NULL,
        status            TEXT NOT NULL DEFAULT 'pending'
            CHECK (status IN ('pending', 'running', 'completed', 'failed', 'refused')),
        refusal_reason    TEXT,
        fidelity          TEXT,
        distribution      TEXT,
        output_diff       TEXT,
        created_at        TEXT NOT NULL,
        completed_at      TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_node_replay_comparisons_identity
        ON node_replay_comparisons (node_identity, created_at);
    CREATE INDEX IF NOT EXISTS idx_node_replay_comparisons_hashes
        ON node_replay_comparisons (definition_hash_a, definition_hash_b);
    CREATE TABLE IF NOT EXISTS node_replay_samples (
        comparison_id    TEXT NOT NULL,
        side             TEXT NOT NULL CHECK (side IN ('a', 'b')),
        sample_index     INTEGER NOT NULL,
        node_run_id      TEXT,
        outcome          TEXT NOT NULL
            CHECK (outcome IN ('completed', 'failed', 'hitl_diverged', 'refused')),
        total_tokens     INTEGER,
        reported_cost    REAL,
        duration_seconds REAL,
        output           TEXT,
        PRIMARY KEY (comparison_id, side, sample_index)
    );
"""

_JSON_COLUMNS = ("fidelity", "distribution")
_OUTPUT_DIFF_FIELD = "replay_output_diff"


def ensure_replay_tables(conn: sqlite3.Connection) -> None:
    """Create the comparison and sample tables and their indexes when missing."""
    conn.executescript(_COMPARISON_DDL)


def _now_iso8601() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _stored_text(
    blob_root: Path | None, blob_threshold_bytes: int | None, text: str | None
) -> str | None:
    """Return *text* inline, or its blob reference when it is large and a blob root is given."""
    if text is None or blob_root is None or blob_threshold_bytes is None:
        return text
    return history_blobs.store_if_large(blob_root, text, blob_threshold_bytes)


def _dump_json(value: object) -> str | None:
    return None if value is None else json.dumps(value, sort_keys=True)


def create_comparison(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    replay_run_id: str,
    source_node_run_id: str,
    node_identity: str,
    definition_hash_a: str,
    definition_hash_b: str,
    patch_blob: str | None,
    dispatch_class: str,
    samples_per_side: int,
    status: str = "pending",
    refusal_reason: str | None = None,
    fidelity: dict | None = None,
) -> str:
    """Insert a comparison row and return its id."""
    comparison_id = str(uuid6.uuid7())
    conn.execute(
        "INSERT INTO node_replay_comparisons (id, project_id, replay_run_id, source_node_run_id, "
        "node_identity, definition_hash_a, definition_hash_b, patch_blob, dispatch_class, "
        "samples_per_side, status, refusal_reason, fidelity, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            comparison_id,
            project_id,
            replay_run_id,
            source_node_run_id,
            node_identity,
            definition_hash_a,
            definition_hash_b,
            patch_blob,
            dispatch_class,
            samples_per_side,
            status,
            refusal_reason,
            _dump_json(fidelity),
            _now_iso8601(),
        ),
    )
    return comparison_id


def mark_running(conn: sqlite3.Connection, comparison_id: str) -> None:
    """Move a pending comparison to `running` once its worker has accepted the replay."""
    conn.execute(
        "UPDATE node_replay_comparisons SET status = 'running' WHERE id = ? AND status = 'pending'",
        (comparison_id,),
    )


def find_comparison_id(conn: sqlite3.Connection, replay_run_id: str) -> str | None:
    """Return the id of the comparison created for *replay_run_id*, or `None`."""
    try:
        row = conn.execute(
            "SELECT id FROM node_replay_comparisons WHERE replay_run_id = ?", (replay_run_id,)
        ).fetchone()
    except sqlite3.OperationalError:
        row = None  # a database that never held a comparison has no table for it
    return row[0] if row else None


def record_sample(
    conn: sqlite3.Connection,
    *,
    comparison_id: str,
    side: str,
    sample_index: int,
    node_run_id: str | None,
    outcome: str,
    total_tokens: int | None,
    reported_cost: float | None,
    duration_seconds: float | None,
    output: str | None,
    blob_root: Path | None = None,
    blob_threshold_bytes: int | None = None,
) -> None:
    """Store one sample, blob-storing a large output under the comparison as owner."""
    stored_output = _stored_text(blob_root, blob_threshold_bytes, output)
    conn.execute(
        "INSERT OR REPLACE INTO node_replay_samples (comparison_id, side, sample_index, "
        "node_run_id, outcome, total_tokens, reported_cost, duration_seconds, output) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            comparison_id,
            side,
            sample_index,
            node_run_id,
            outcome,
            total_tokens,
            reported_cost,
            duration_seconds,
            stored_output,
        ),
    )
    history_blobs.record_blob_reference(
        conn, comparison_id, f"replay_output/{side}/{sample_index}", stored_output
    )


def complete_comparison(
    conn: sqlite3.Connection,
    comparison_id: str,
    *,
    status: str,
    fidelity: dict | None,
    distribution: dict | None,
    output_diff: str | None,
    refusal_reason: str | None = None,
    blob_root: Path | None = None,
    blob_threshold_bytes: int | None = None,
) -> None:
    """Close a comparison with its terminal status, fidelity, distribution and output diff."""
    stored_diff = _stored_text(blob_root, blob_threshold_bytes, output_diff)
    conn.execute(
        "UPDATE node_replay_comparisons SET status = ?, refusal_reason = ?, fidelity = ?, "
        "distribution = ?, output_diff = ?, completed_at = ? WHERE id = ?",
        (
            status,
            refusal_reason,
            _dump_json(fidelity),
            _dump_json(distribution),
            stored_diff,
            _now_iso8601(),
            comparison_id,
        ),
    )
    history_blobs.record_blob_reference(conn, comparison_id, _OUTPUT_DIFF_FIELD, stored_diff)


def _rows_as_dicts(cursor: sqlite3.Cursor) -> list[dict]:
    columns = [description[0] for description in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def _decoded_comparison(row: dict) -> dict:
    for column in _JSON_COLUMNS:
        if row[column] is not None:
            row[column] = json.loads(row[column])
    return row


def get_comparison(
    conn: sqlite3.Connection, comparison_id: str, blob_root: Path | None = None
) -> dict | None:
    """Return one comparison with its samples, blob references resolved; None when unknown."""
    rows = _rows_as_dicts(
        conn.execute("SELECT * FROM node_replay_comparisons WHERE id = ?", (comparison_id,))
    )
    if not rows:
        return None
    comparison = _decoded_comparison(rows[0])
    samples = _rows_as_dicts(
        conn.execute(
            "SELECT * FROM node_replay_samples WHERE comparison_id = ? ORDER BY side, sample_index",
            (comparison_id,),
        )
    )
    if blob_root is not None:
        history_blobs.resolve_blob_fields(blob_root, comparison, ("output_diff",))
        for sample in samples:
            history_blobs.resolve_blob_fields(blob_root, sample, ("output",))
    comparison["samples"] = samples
    return comparison


def list_comparisons(
    conn: sqlite3.Connection,
    project_id: str,
    identity: str,
    hash_a: str | None = None,
    hash_b: str | None = None,
) -> list[dict]:
    """Return a node identity's comparisons newest first, optionally for one hash pair."""
    clauses = ["project_id = ?", "node_identity = ?"]
    params: list = [project_id, identity]
    for column, value in (("definition_hash_a", hash_a), ("definition_hash_b", hash_b)):
        if value is not None:
            clauses.append(f"{column} = ?")
            params.append(value)
    rows = _rows_as_dicts(
        conn.execute(
            f"SELECT * FROM node_replay_comparisons WHERE {' AND '.join(clauses)} "
            "ORDER BY created_at DESC, id DESC",
            params,
        )
    )
    return [_decoded_comparison(row) for row in rows]
