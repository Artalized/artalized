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

"""REQ-SERVER-039 AC-006/AC-007: content-addressed blob store."""

import sqlite3
from pathlib import Path

from artalized_pipeline.history_blobs import (
    blob_digest_of,
    blobs_total_bytes,
    load,
    store_if_large,
)
from artalized_pipeline.identity import IdentityStore, NodeRunStatus


def test_small_payload_stays_inline(tmp_path: Path) -> None:
    assert store_if_large(tmp_path / "blobs", "tiny", 100) == "tiny"
    assert not (tmp_path / "blobs").exists()


def test_large_payload_becomes_reference_and_round_trips(tmp_path: Path) -> None:
    root = tmp_path / "blobs"
    reference = store_if_large(root, "x" * 200, 100)
    digest = blob_digest_of(reference)
    assert digest is not None
    assert (root / digest[:2] / digest).read_text() == "x" * 200
    assert load(root, reference) == "x" * 200
    assert blobs_total_bytes(root) == 200


def test_identical_payloads_deduplicate(tmp_path: Path) -> None:
    root = tmp_path / "blobs"
    first = store_if_large(root, "y" * 200, 100)
    second = store_if_large(root, "y" * 200, 100)
    assert first == second
    assert blobs_total_bytes(root) == 200


def test_load_passes_through_non_references_and_missing_blobs(tmp_path: Path) -> None:
    assert load(tmp_path, "plain") == "plain"
    missing = "blob:sha256:" + "0" * 64
    assert load(tmp_path, missing) == missing


def _store_with_node_run(tmp_path: Path, threshold: int | None) -> tuple[IdentityStore, str]:
    store = IdentityStore(tmp_path / "state.db", blob_threshold_bytes=threshold)
    branch = store.create_branch("pipe", "main")
    run = store.create_run(
        pipeline_id="pipe", branch_id=branch["id"], trigger_source="api", dag_snapshot_id="snap"
    )
    node_run = store.create_node_run(run["id"], "node", variable_scope=run["id"])
    return store, node_run["id"]


def test_identity_store_moves_large_output_to_blob_and_reads_it_back(tmp_path: Path) -> None:
    store, node_run_id = _store_with_node_run(tmp_path, threshold=50)
    store.transition_node_run(node_run_id, NodeRunStatus.COMPLETED, output="z" * 500)
    run_id = (
        sqlite3.connect(tmp_path / "state.db")
        .execute("SELECT run_id FROM node_runs WHERE id = ?", (node_run_id,))
        .fetchone()[0]
    )
    assert store.list_node_runs(run_id)[0]["output"] == "z" * 500

    conn = sqlite3.connect(tmp_path / "state.db")
    stored = conn.execute("SELECT output FROM node_runs WHERE id = ?", (node_run_id,)).fetchone()[0]
    reference_row = conn.execute(
        "SELECT field, digest FROM history_blob_refs WHERE node_run_id = ?", (node_run_id,)
    ).fetchone()
    conn.close()

    assert stored.startswith("blob:sha256:")
    assert reference_row == ("output", blob_digest_of(stored))
    assert blobs_total_bytes(tmp_path / "blobs") == 500


def test_identity_store_default_threshold_comes_from_user_config(
    tmp_path: Path, monkeypatch
) -> None:
    config = tmp_path / "config.toml"
    config.write_text("[server]\nhistory_blob_threshold_bytes = 50\n")
    monkeypatch.setattr(
        "artalized_pipeline.history_config.default_user_config_path", lambda: config
    )
    store, node_run_id = _store_with_node_run(tmp_path, threshold=None)
    store.transition_node_run(
        node_run_id, NodeRunStatus.COMPLETED, output="z" * 500, output_detail="d" * 500
    )

    conn = sqlite3.connect(tmp_path / "state.db")
    stored = conn.execute(
        "SELECT output, output_detail FROM node_runs WHERE id = ?", (node_run_id,)
    ).fetchone()
    conn.close()
    assert all(value.startswith("blob:sha256:") for value in stored)
    assert store.get_node_run(node_run_id)["output_detail"] == "d" * 500
    assert blobs_total_bytes(tmp_path / "blobs") == 1000


def test_small_output_stays_inline_under_default_threshold(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(
        "artalized_pipeline.history_config.default_user_config_path",
        lambda: tmp_path / "absent.toml",
    )
    store, node_run_id = _store_with_node_run(tmp_path, threshold=None)
    store.transition_node_run(node_run_id, NodeRunStatus.COMPLETED, output="z" * 500)
    conn = sqlite3.connect(tmp_path / "state.db")
    stored = conn.execute("SELECT output FROM node_runs WHERE id = ?", (node_run_id,)).fetchone()[0]
    conn.close()
    assert stored == "z" * 500


def test_variable_blobs_are_registered_and_released_on_clear(tmp_path: Path) -> None:
    from artalized_pipeline.state import SQLiteStateStore

    store = SQLiteStateStore(tmp_path / "state.db", blob_threshold_bytes=50)
    store.set_variable("run1", "nodes.a.input", "big", "q" * 200, "string")
    store.set_variables("run1", "nodes.a.input", [("other", "w" * 200, "string")])
    conn = sqlite3.connect(tmp_path / "state.db")
    refs = conn.execute(
        "SELECT node_run_id, field FROM history_blob_refs ORDER BY field"
    ).fetchall()
    conn.close()
    assert refs == [
        ("run_variable:run1", "nodes.a.input/big"),
        ("run_variable:run1", "nodes.a.input/other"),
    ]
    assert blobs_total_bytes(tmp_path / "blobs") == 400

    store.clear_undeclared_keys("run1", "nodes.a.input", {"big"})
    assert blobs_total_bytes(tmp_path / "blobs") == 200
    store.clear_scope("run1", "nodes.a.input")
    conn = sqlite3.connect(tmp_path / "state.db")
    remaining = conn.execute("SELECT COUNT(*) FROM history_blob_refs").fetchone()[0]
    conn.close()
    assert remaining == 0
    assert blobs_total_bytes(tmp_path / "blobs") == 0


def test_overwriting_a_blob_variable_with_inline_value_drops_the_reference(tmp_path: Path) -> None:
    from artalized_pipeline.state import SQLiteStateStore

    store = SQLiteStateStore(tmp_path / "state.db", blob_threshold_bytes=50)
    store.set_variable("run1", "nodes.a.output", "k", "q" * 200, "string")
    store.set_variable("run1", "nodes.a.output", "k", "small", "string")
    conn = sqlite3.connect(tmp_path / "state.db")
    remaining = conn.execute("SELECT COUNT(*) FROM history_blob_refs").fetchone()[0]
    conn.close()
    assert remaining == 0
