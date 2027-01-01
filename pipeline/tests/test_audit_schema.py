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

"""REQ-PIPELINE-107: the engine-side audit schema (runs.audit_option, node_runs.node_type)."""

import sqlite3
from pathlib import Path

from artalized_pipeline.identity import IdentityStore, RunStatus


def _columns(db: Path, table: str) -> set[str]:
    conn = sqlite3.connect(db)
    try:
        return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    finally:
        conn.close()


def _running_run(store: IdentityStore) -> dict:
    branch = store.create_branch("pipe-A", "main")
    run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
    return store.transition_run(run["id"], RunStatus.RUNNING)


def test_fresh_database_has_the_audit_columns(tmp_path: Path) -> None:
    db = tmp_path / "state.db"
    IdentityStore(db)
    assert "audit_option" in _columns(db, "runs")
    assert "node_type" in _columns(db, "node_runs")


def test_preexisting_database_gains_the_audit_columns(tmp_path: Path) -> None:
    db = tmp_path / "state.db"
    IdentityStore(db)
    conn = sqlite3.connect(db)
    conn.execute("ALTER TABLE runs DROP COLUMN audit_option")
    conn.execute("ALTER TABLE node_runs DROP COLUMN node_type")
    conn.commit()
    conn.close()
    assert "audit_option" not in _columns(db, "runs")
    assert "node_type" not in _columns(db, "node_runs")

    reopened = IdentityStore(db)

    assert "audit_option" in _columns(db, "runs")
    assert "node_type" in _columns(db, "node_runs")
    # Reopening again is idempotent.
    IdentityStore(db)
    assert reopened.create_node_run(_running_run(reopened)["id"], node_id="n") is not None


def test_node_type_is_stamped_on_create_and_skipped_rows(tmp_path: Path) -> None:
    store = IdentityStore(tmp_path / "state.db")
    run = _running_run(store)

    created = store.create_node_run(run["id"], node_id="a", node_type="agent")
    skipped = store.create_skipped_node_run(run["id"], node_id="b", node_type="script")
    legacy = store.create_node_run(run["id"], node_id="c")

    assert store.get_node_run(created["id"])["node_type"] == "agent"
    assert store.get_node_run(skipped["id"])["node_type"] == "script"
    assert created["node_type"] == "agent"
    assert skipped["node_type"] == "script"
    assert store.get_node_run(legacy["id"])["node_type"] is None
