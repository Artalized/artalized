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

"""REQ-PIPELINE-108 AC-004: replay comparison storage."""

import sqlite3
from pathlib import Path

import pytest

from artalized_pipeline.history_blobs import BLOB_REFERENCE_PREFIX, ensure_blob_refs_table
from artalized_server import __main__ as server_main
from artalized_server import replay_store
from artalized_server.run_monitor import RunMonitorStore

PROJECT_ID = "project-1"
IDENTITY = "pack:pipe/node"


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "state.db"


@pytest.fixture
def conn(db_path: Path):
    connection = sqlite3.connect(db_path)
    connection.row_factory = sqlite3.Row
    ensure_blob_refs_table(connection)
    replay_store.ensure_replay_tables(connection)
    yield connection
    connection.close()


def _create(conn, **overrides) -> str:
    arguments = {
        "project_id": PROJECT_ID,
        "replay_run_id": "run-replay",
        "source_node_run_id": "nr-source",
        "node_identity": IDENTITY,
        "definition_hash_a": "hash-a",
        "definition_hash_b": "hash-b",
        "patch_blob": None,
        "dispatch_class": "sampled",
        "samples_per_side": 3,
        **overrides,
    }
    return replay_store.create_comparison(conn, **arguments)


def test_tables_are_created_idempotently(conn, db_path):
    replay_store.ensure_replay_tables(conn)
    replay_store.ensure_replay_tables(conn)

    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"node_replay_comparisons", "node_replay_samples"} <= tables


def test_run_monitor_schema_initialisation_creates_the_replay_tables(db_path):
    RunMonitorStore(db_path)

    connection = sqlite3.connect(db_path)
    tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master")}
    run_columns = {row[1] for row in connection.execute("PRAGMA table_info(runs)")}
    connection.close()
    assert {"node_replay_comparisons", "node_replay_samples"} <= tables
    assert {"replay_of_node_run_id", "replay_comparison_id"} <= run_columns


def test_comparison_round_trips(conn):
    comparison_id = _create(conn)
    replay_store.record_sample(
        conn,
        comparison_id=comparison_id,
        side="a",
        sample_index=0,
        node_run_id="nr-a0",
        outcome="completed",
        total_tokens=12,
        reported_cost=0.5,
        duration_seconds=1.5,
        output="small output",
    )
    replay_store.complete_comparison(
        conn,
        comparison_id,
        status="completed",
        fidelity={"external_responses": "exact"},
        distribution={"a": {"n": 1}},
        output_diff="- a\n+ b",
    )

    stored = replay_store.get_comparison(conn, comparison_id)

    assert stored["status"] == "completed"
    assert stored["definition_hash_a"] == "hash-a"
    assert stored["definition_hash_b"] == "hash-b"
    assert stored["fidelity"] == {"external_responses": "exact"}
    assert stored["distribution"] == {"a": {"n": 1}}
    assert stored["output_diff"] == "- a\n+ b"
    assert stored["completed_at"] is not None
    assert [(s["side"], s["sample_index"], s["outcome"]) for s in stored["samples"]] == [
        ("a", 0, "completed")
    ]
    assert stored["samples"][0]["output"] == "small output"
    assert stored["samples"][0]["total_tokens"] == 12


def test_get_comparison_returns_none_when_unknown(conn):
    assert replay_store.get_comparison(conn, "missing") is None


def test_list_comparisons_filters_by_identity_and_hash_pair(conn):
    first = _create(conn)
    _create(conn, definition_hash_b="hash-c")
    _create(conn, node_identity="other:pipe/node")

    everything = replay_store.list_comparisons(conn, PROJECT_ID, IDENTITY)
    pair = replay_store.list_comparisons(conn, PROJECT_ID, IDENTITY, "hash-a", "hash-b")

    assert len(everything) == 2
    assert [item["id"] for item in pair] == [first]
    assert replay_store.list_comparisons(conn, "other-project", IDENTITY) == []


def test_large_output_is_blob_stored_and_registered(conn, db_path):
    blob_root = db_path.parent / "blobs"
    comparison_id = _create(conn)
    large_output = "x" * 500

    replay_store.record_sample(
        conn,
        comparison_id=comparison_id,
        side="b",
        sample_index=2,
        node_run_id="nr-b2",
        outcome="completed",
        total_tokens=1,
        reported_cost=None,
        duration_seconds=0.1,
        output=large_output,
        blob_root=blob_root,
        blob_threshold_bytes=100,
    )
    replay_store.complete_comparison(
        conn,
        comparison_id,
        status="completed",
        fidelity={},
        distribution=None,
        output_diff="d" * 500,
        blob_root=blob_root,
        blob_threshold_bytes=100,
    )

    raw_output = conn.execute("SELECT output FROM node_replay_samples").fetchone()[0]
    raw_diff = conn.execute("SELECT output_diff FROM node_replay_comparisons").fetchone()[0]
    fields = {
        row[0]: row[1]
        for row in conn.execute(
            "SELECT field, node_run_id FROM history_blob_refs WHERE node_run_id = ?",
            (comparison_id,),
        )
    }
    stored = replay_store.get_comparison(conn, comparison_id, blob_root=blob_root)

    assert raw_output.startswith(BLOB_REFERENCE_PREFIX)
    assert raw_diff.startswith(BLOB_REFERENCE_PREFIX)
    assert set(fields) == {"replay_output/b/2", "replay_output_diff"}
    assert stored["samples"][0]["output"] == large_output
    assert stored["output_diff"] == "d" * 500


@pytest.mark.parametrize(
    "toml_body",
    [
        "replay_default_samples = 0",
        "replay_max_samples = true",
        "replay_default_samples = 9\nreplay_max_samples = 4",
    ],
)
def test_server_startup_refuses_malformed_replay_settings(tmp_path, monkeypatch, toml_body):
    config = tmp_path / "config.toml"
    config.write_text(f"[server]\n{toml_body}\n")
    monkeypatch.setattr(
        "artalized_pipeline.history_config.default_user_config_path", lambda: config
    )
    monkeypatch.setattr(server_main, "find_server_config_path", lambda *_: tmp_path / "server.json")
    monkeypatch.setattr(server_main, "load_server_config", lambda _path: object())

    with pytest.raises(SystemExit) as exit_info:
        server_main._resolve_server_config_or_exit(tmp_path, None)

    assert "replay_" in str(exit_info.value)
