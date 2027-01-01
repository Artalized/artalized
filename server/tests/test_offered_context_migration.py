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
"""REQ-PLATFORM-062 task-01: the server mirrors the offered-context table idempotently."""

from __future__ import annotations

import sqlite3

from artalized_server.run_monitor import RunMonitorStore, _migrate_node_run_offered_context_table


def test_store_creates_offered_context_table_and_migration_is_idempotent(tmp_path) -> None:
    db_path = tmp_path / "state.db"
    RunMonitorStore(db_path)
    RunMonitorStore(db_path)
    conn = sqlite3.connect(db_path)
    _migrate_node_run_offered_context_table(conn)
    columns = {row[1] for row in conn.execute("PRAGMA table_info(node_run_offered_context)")}
    conn.close()
    assert {
        "builtin_tools",
        "mcp_servers",
        "instruction_files",
        "prefix_tokens",
        "attempt_number",
    } <= columns


def _table_columns(db_path, table: str) -> dict[str, str]:
    conn = sqlite3.connect(db_path)
    try:
        return {row[1]: row[2] for row in conn.execute(f"PRAGMA table_info({table})")}
    finally:
        conn.close()


def test_server_and_engine_schemas_match_for_requirement_111_tables(tmp_path) -> None:
    from artalized_pipeline.identity import IdentityStore

    server_db = tmp_path / "server" / "state.db"
    engine_db = tmp_path / "engine" / "state.db"
    RunMonitorStore(server_db)
    IdentityStore(engine_db)
    for table in ("node_run_usage", "node_run_offered_context", "node_run_transcripts"):
        server_columns = _table_columns(server_db, table)
        assert server_columns, table
        assert server_columns == _table_columns(engine_db, table), table


def test_requirement_111_migrations_are_idempotent_on_an_old_schema(tmp_path) -> None:
    from artalized_server.run_monitor import (
        _migrate_node_run_offered_context_prefix_components,
        _migrate_node_run_transcripts_table,
        _migrate_node_run_usage_session_scope_columns,
    )

    db_path = tmp_path / "state.db"
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.executescript(
        "CREATE TABLE node_run_usage (id TEXT PRIMARY KEY, reported_cost REAL);"
        "CREATE TABLE node_run_offered_context (id TEXT PRIMARY KEY, prefix_tokens INTEGER);"
    )
    for _ in range(2):
        _migrate_node_run_usage_session_scope_columns(conn)
        _migrate_node_run_offered_context_prefix_components(conn)
        _migrate_node_run_transcripts_table(conn)
    usage = {row["name"] for row in conn.execute("PRAGMA table_info(node_run_usage)")}
    offered = {row["name"] for row in conn.execute("PRAGMA table_info(node_run_offered_context)")}
    conn.close()
    assert {"session_id", "resumed_session_id", "session_cost", "reported_cost_scope"} <= usage
    assert {
        "prefix_assistant_base_tokens",
        "prefix_unattributed_tokens",
        "prefix_instruction_sources",
    } <= offered
    assert "transcript" in _table_columns(db_path, "node_run_transcripts")
