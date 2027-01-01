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

"""The usage-ledger rebuild stays correct while another process writes to the ledger."""

import sqlite3
from pathlib import Path

from artalized_pipeline.identity import _migrate_node_run_usage_agent_router_kind

_PRE_RENAME_LEDGER = (
    "CREATE TABLE node_run_usage (id TEXT PRIMARY KEY, invocation_kind TEXT NOT NULL "
    "CHECK (invocation_kind IN ('agent_node', 'logic_node')))"
)


def test_row_written_just_before_the_rebuild_is_kept_and_does_not_fail_it(tmp_path: Path) -> None:
    db_path = tmp_path / "state.db"
    connection = sqlite3.connect(db_path)
    connection.row_factory = sqlite3.Row
    connection.execute(_PRE_RENAME_LEDGER)
    connection.execute("INSERT INTO node_run_usage VALUES ('first', 'logic_node')")
    connection.commit()
    other_process = sqlite3.connect(db_path, isolation_level=None)
    inserted: list[str] = []

    def insert_when_the_rebuild_begins(statement: str) -> None:
        if statement.startswith("BEGIN") and not inserted:
            inserted.append("second")
            other_process.execute("INSERT INTO node_run_usage VALUES ('second', 'agent_node')")

    connection.set_trace_callback(insert_when_the_rebuild_begins)
    _migrate_node_run_usage_agent_router_kind(connection)
    connection.set_trace_callback(None)

    connection.execute("INSERT INTO node_run_usage VALUES ('third', 'agent_router_node')")
    connection.commit()
    rows = other_process.execute("SELECT id FROM node_run_usage ORDER BY rowid").fetchall()
    connection.close()
    other_process.close()
    assert inserted == ["second"]
    assert [row[0] for row in rows] == ["first", "second", "third"]
