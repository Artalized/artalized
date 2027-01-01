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

"""REQ-FEATURE-004 AC-003: the server mirrors the `node_runs.served_by` column idempotently."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from artalized_server.run_monitor import RunMonitorStore, _migrate_node_runs_served_by_column


def _node_run_columns(db_path: Path) -> dict[str, str]:
    conn = sqlite3.connect(db_path)
    try:
        return {row[1]: row[2] for row in conn.execute("PRAGMA table_info(node_runs)")}
    finally:
        conn.close()


def test_a_fresh_store_has_a_nullable_served_by_column(tmp_path: Path) -> None:
    db_path = tmp_path / "state.db"
    RunMonitorStore(db_path)
    assert _node_run_columns(db_path)["served_by"] == "TEXT"


def test_opening_the_store_twice_keeps_the_column_once(tmp_path: Path) -> None:
    db_path = tmp_path / "state.db"
    RunMonitorStore(db_path)
    RunMonitorStore(db_path)
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    _migrate_node_runs_served_by_column(conn)
    conn.close()
    assert list(_node_run_columns(db_path)).count("served_by") == 1


def test_a_database_without_the_column_gains_it(tmp_path: Path) -> None:
    db_path = tmp_path / "state.db"
    RunMonitorStore(db_path)
    conn = sqlite3.connect(db_path)
    conn.execute("ALTER TABLE node_runs DROP COLUMN served_by")
    conn.commit()
    conn.close()
    assert "served_by" not in _node_run_columns(db_path)

    RunMonitorStore(db_path)
    assert _node_run_columns(db_path)["served_by"] == "TEXT"


def test_server_and_engine_node_runs_schemas_agree_on_served_by(tmp_path: Path) -> None:
    from artalized_pipeline.identity import IdentityStore

    server_db = tmp_path / "server" / "state.db"
    engine_db = tmp_path / "engine" / "state.db"
    RunMonitorStore(server_db)
    IdentityStore(engine_db)
    assert _node_run_columns(server_db)["served_by"] == _node_run_columns(engine_db)["served_by"]
