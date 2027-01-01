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

"""REQ-SERVER-039 AC-006: size-cap pruning of the oldest executions' detail."""

import sqlite3
from pathlib import Path

import pytest

from artalized_pipeline.history_blobs import blob_digest_of, store_if_large
from artalized_server.history_retention import (
    current_size_bytes,
    prune_to_cap,
    storage_report,
)
from artalized_server.run_monitor import RunMonitorStore


@pytest.fixture
def db_path(tmp_path):
    path = tmp_path / "state.db"
    RunMonitorStore(path)
    return path


def _seed_execution(db_path: Path, node_run_id: str, second: int, status: str = "completed") -> str:
    blob_root = db_path.parent / "blobs"
    reference = store_if_large(blob_root, f"payload-{node_run_id}-" * 2000, 1000)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp, output, "
        "variable_scope, definition_hash, usage_input_tokens) "
        "VALUES (?, 'run-1', 'node', ?, ?, ?, 'run-1', 'hash', 42)",
        (node_run_id, status, f"2026-01-01T00:00:{second:02d}Z", reference),
    )
    conn.execute(
        "INSERT INTO history_blob_refs (node_run_id, field, digest) VALUES (?, 'output', ?)",
        (node_run_id, blob_digest_of(reference)),
    )
    conn.execute(
        "INSERT INTO node_run_turns (id, run_id, node_run_id, node_id, attempt_number, "
        "turn_index, turn_kind, created_at) VALUES (?, 'run-1', ?, 'node', 1, 0, "
        "'human_prompt', 'z')",
        (f"turn-{node_run_id}", node_run_id),
    )
    conn.commit()
    conn.close()
    return blob_digest_of(reference)


def _row(db_path, node_run_id):
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    row = conn.execute("SELECT * FROM node_runs WHERE id = ?", (node_run_id,)).fetchone()
    conn.close()
    return row


def test_no_pruning_under_the_cap(db_path):
    _seed_execution(db_path, "nr-old", 1)
    assert prune_to_cap(db_path, cap_bytes=10**9) == 0
    assert _row(db_path, "nr-old")["detail_pruned"] == 0


def test_oldest_detail_is_pruned_first_keeping_aggregates(db_path):
    old_digest = _seed_execution(db_path, "nr-old", 1)
    _seed_execution(db_path, "nr-new", 30)
    blob_bytes = sum(p.stat().st_size for p in (db_path.parent / "blobs").rglob("*") if p.is_file())
    cap = current_size_bytes(db_path) - blob_bytes // 2 + 1

    pruned = prune_to_cap(db_path, cap_bytes=cap)

    assert pruned == 1
    old = _row(db_path, "nr-old")
    assert (old["detail_pruned"], old["output"]) == (1, None)
    assert (old["status"], old["definition_hash"], old["usage_input_tokens"]) == (
        "completed",
        "hash",
        42,
    )
    assert not (db_path.parent / "blobs" / old_digest[:2] / old_digest).exists()
    assert _row(db_path, "nr-new")["detail_pruned"] == 0
    conn = sqlite3.connect(db_path)
    turn_ids = [r[0] for r in conn.execute("SELECT id FROM node_run_turns")]
    conn.close()
    assert turn_ids == ["turn-nr-new"]


def test_running_executions_are_never_pruned(db_path):
    _seed_execution(db_path, "nr-running", 1, status="running")
    assert prune_to_cap(db_path, cap_bytes=0) == 0
    assert _row(db_path, "nr-running")["detail_pruned"] == 0


def test_shared_blob_survives_while_another_execution_references_it(db_path):
    first = _seed_execution(db_path, "nr-a", 1)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp, output) "
        "SELECT 'nr-b', run_id, node_id, 'running', '2026-01-01T00:00:40Z', output "
        "FROM node_runs WHERE id = 'nr-a'"
    )
    conn.execute(
        "INSERT INTO history_blob_refs (node_run_id, field, digest) VALUES ('nr-b', 'output', ?)",
        (first,),
    )
    conn.commit()
    conn.close()

    prune_to_cap(db_path, cap_bytes=0)

    assert _row(db_path, "nr-a")["detail_pruned"] == 1
    assert _row(db_path, "nr-b")["detail_pruned"] == 0
    assert (db_path.parent / "blobs" / first[:2] / first).exists()


def test_storage_report_counts_database_and_blobs(db_path):
    _seed_execution(db_path, "nr-1", 1)
    report = storage_report(db_path, cap_bytes=1234)
    assert report.cap_bytes == 1234
    assert report.blob_bytes > 0
    assert report.current_bytes >= report.blob_bytes


def test_pruned_input_variable_blob_is_released_through_the_refs_registry(db_path):
    from artalized_pipeline.history_blobs import blob_path
    from artalized_pipeline.state import SQLiteStateStore

    variables = SQLiteStateStore(db_path, blob_threshold_bytes=500)
    variables.set_variable("run-1", "nodes.node.input", "prompt", "p" * 4000, "string")
    digest_row = (
        sqlite3.connect(db_path)
        .execute("SELECT digest FROM history_blob_refs WHERE node_run_id = 'run_variable:run-1'")
        .fetchone()
    )
    assert digest_row is not None
    blob_file = blob_path(db_path.parent / "blobs", digest_row[0])
    assert blob_file.exists()
    _seed_execution(db_path, "nr-old", 1)

    prune_to_cap(db_path, cap_bytes=0)

    assert not blob_file.exists()
    assert (
        sqlite3.connect(db_path)
        .execute("SELECT COUNT(*) FROM history_blob_refs WHERE node_run_id LIKE 'run_variable:%'")
        .fetchone()[0]
        == 0
    )


def _seed_run(db_path: Path, run_id: str, status: str) -> None:
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
        "dag_snapshot_id, status, start_timestamp) "
        "VALUES (?, 'pipe', 'branch', 1, 'api', 'snap', ?, 'z')",
        (run_id, status),
    )
    conn.commit()
    conn.close()


def _output_variable_blob(db_path: Path, run_id: str):
    from artalized_pipeline.history_blobs import blob_path
    from artalized_pipeline.state import SQLiteStateStore

    variables = SQLiteStateStore(db_path, blob_threshold_bytes=500)
    variables.set_variable(run_id, "nodes.node.output", "output", "o" * 4000, "string")
    digest = (
        sqlite3.connect(db_path)
        .execute(
            "SELECT digest FROM history_blob_refs WHERE node_run_id = ?",
            (f"run_variable:{run_id}",),
        )
        .fetchone()[0]
    )
    return blob_path(db_path.parent / "blobs", digest)


def test_pruned_output_variable_blob_of_a_finished_run_is_released(db_path):
    """Regression: only the input scope was dropped, so a large output's blob was never freed."""
    _seed_run(db_path, "run-1", "completed")
    blob_file = _output_variable_blob(db_path, "run-1")
    _seed_execution(db_path, "nr-old", 1)

    prune_to_cap(db_path, cap_bytes=0)

    assert not blob_file.exists()
    remaining = sqlite3.connect(db_path).execute("SELECT COUNT(*) FROM run_variables").fetchone()
    assert remaining[0] == 0


def test_output_variable_of_a_running_run_survives_pruning(db_path):
    """A downstream node of a run still in progress may yet resolve the output."""
    _seed_run(db_path, "run-1", "running")
    blob_file = _output_variable_blob(db_path, "run-1")
    _seed_execution(db_path, "nr-old", 1)

    prune_to_cap(db_path, cap_bytes=0)

    assert blob_file.exists()
    assert _row(db_path, "nr-old")["detail_pruned"] == 1


def test_prune_removes_transcript_offered_context_and_their_blob(db_path):
    from artalized_pipeline.history_blobs import record_blob_reference

    _seed_execution(db_path, "nr-old", 1)
    blob_root = db_path.parent / "blobs"
    transcript_reference = store_if_large(blob_root, "stream-json transcript " * 200, 100)
    transcript_digest = blob_digest_of(transcript_reference)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_run_transcripts (id, usage_id, run_id, node_run_id, node_id, "
        "attempt_number, command, transcript, stderr, created_at) "
        "VALUES ('t1', 'u1', 'run-1', 'nr-old', 'node', 1, '[]', ?, '', 'z')",
        (transcript_reference,),
    )
    record_blob_reference(conn, "nr-old", "transcript/1", transcript_reference)
    conn.execute(
        "INSERT INTO node_run_offered_context (id, run_id, node_run_id, node_id, "
        "attempt_number, source, created_at) VALUES ('o1', 'run-1', 'nr-old', 'node', 1, "
        "'unreported', 'z')"
    )
    conn.commit()
    conn.close()

    assert prune_to_cap(db_path, cap_bytes=1) == 1

    conn = sqlite3.connect(db_path)
    transcripts = conn.execute("SELECT COUNT(*) FROM node_run_transcripts").fetchone()[0]
    offered = conn.execute("SELECT COUNT(*) FROM node_run_offered_context").fetchone()[0]
    conn.close()
    assert (transcripts, offered) == (0, 0)
    assert not (blob_root / transcript_digest[:2] / transcript_digest).exists()
    assert _row(db_path, "nr-old")["detail_pruned"] == 1


def test_prune_marks_the_replay_snapshot_pruned_and_deletes_its_blobs(db_path):
    from artalized_pipeline.history_blobs import blob_path, record_blob_reference

    blob_root = db_path.parent / "blobs"
    _seed_execution(db_path, "nr-snap", 1)
    prompt_reference = store_if_large(blob_root, "prompt " * 500, 100)
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO node_run_replay_snapshots (node_run_id, run_id, node_id, attempt_number, "
        "snapshot_version, rendered_prompt, captured_at) "
        "VALUES ('nr-snap', 'run-1', 'node', 1, 1, ?, 'z')",
        (prompt_reference,),
    )
    record_blob_reference(conn, "nr-snap", "snapshot/rendered_prompt", prompt_reference)
    conn.commit()
    conn.close()
    prompt_digest = blob_digest_of(prompt_reference)

    prune_to_cap(db_path, cap_bytes=0)

    conn = sqlite3.connect(db_path)
    snapshot = conn.execute(
        "SELECT pruned, rendered_prompt, workspace_diff FROM node_run_replay_snapshots "
        "WHERE node_run_id = 'nr-snap'"
    ).fetchone()
    conn.close()
    assert snapshot == (1, None, None)
    assert not blob_path(blob_root, prompt_digest).exists()


def test_run_monitor_snapshot_table_matches_the_engine_ddl(tmp_path):
    from artalized_pipeline.identity import IdentityStore

    server_db = tmp_path / "server" / "state.db"
    engine_db = tmp_path / "engine" / "state.db"
    RunMonitorStore(server_db)
    IdentityStore(engine_db)

    def columns(path: Path) -> list[tuple]:
        conn = sqlite3.connect(path)
        rows = conn.execute("PRAGMA table_info(node_run_replay_snapshots)").fetchall()
        conn.close()
        return rows

    assert columns(server_db)
    assert columns(server_db) == columns(engine_db)
