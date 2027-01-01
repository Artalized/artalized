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

"""A gate turn's recommended default at the agent writer (REQ-CLI-037)."""

import asyncio
import sqlite3
from pathlib import Path

import pytest

from artalized_server import mcp as mcp_module
from artalized_server.mcp import _HUMAN_INPUT_TOOL, McpServer
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.state import PipelineRecord, PipelineStatus, utcnow
from artalized_server.store import SQLiteStateStore, _migrate_hitl_items

_RUN_ID = "run-rec"
_NODE_ID = "agent-node"
_NODE_RUN_ID = "nr-rec"


@pytest.fixture
def hitl_db(tmp_path: Path) -> Path:
    """A state DB seeded with a pipeline and a running node run for human_input."""
    db_path = tmp_path / "state.db"
    RunMonitorStore(db_path=db_path)
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        now = utcnow()
        store.save_pipeline(
            PipelineRecord(
                id="pipe-rec",
                workspace_path="/tmp/ws",
                pipeline_config="{}",
                status=PipelineStatus.RUNNING,
                retry_count=0,
                max_retries=0,
                last_error=None,
                pid=None,
                scheduled_at=None,
                created_at=now,
                updated_at=now,
            )
        )
        conn = store._require_open()
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.execute(
            "INSERT INTO dag_snapshots (id, pipeline_id, nodes, edges, created_at) "
            "VALUES ('snap-1', 'pipe-rec', '[]', '[]', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO branches (id, pipeline_id, branch_name, "
            "max_concurrent_runs, on_cap_reached, created_at) "
            "VALUES ('branch-1', 'pipe-rec', 'main', 1, 'queue', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO runs (id, pipeline_id, branch_id, run_number, "
            "trigger_source, dag_snapshot_id, status, start_timestamp) "
            "VALUES (?, 'pipe-rec', 'branch-1', 1, 'api', 'snap-1', 'running', ?)",
            (_RUN_ID, now),
        )
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
            "VALUES (?, ?, ?, 'running', ?)",
            (_NODE_RUN_ID, _RUN_ID, _NODE_ID, now),
        )
        conn.commit()
    finally:
        store.close()
    return db_path


@pytest.fixture
def interactive_server(tmp_path: Path, hitl_db: Path) -> McpServer:
    workspace = tmp_path / "ws"
    (workspace / ".artalized").mkdir(parents=True)
    return McpServer(
        run_id=_RUN_ID,
        node_id=_NODE_ID,
        workspace_root=workspace,
        db_path=hitl_db,
        interactive=True,
    )


def _stored_turn(db_path: Path) -> dict | None:
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        row = (
            store._require_open()
            .execute(
                "SELECT id, recommended, recommended_reason FROM hitl_items WHERE node_run_id = ?",
                (_NODE_RUN_ID,),
            )
            .fetchone()
        )
        return dict(row) if row else None
    finally:
        store.close()


def _resolve_turn(db_path: Path, item_id: str) -> None:
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        conn = store._require_open()
        conn.execute(
            "UPDATE hitl_items SET status = 'resolved', response = 'ok' WHERE id = ?", (item_id,)
        )
        conn.commit()
    finally:
        store.close()


async def _ask(server: McpServer, db_path: Path, arguments: dict) -> dict | None:
    """Call human_input, return the stored turn once it exists, then answer it."""
    call = asyncio.ensure_future(
        server._handle_tools_call(req_id=1, params={"name": "human_input", "arguments": arguments})
    )
    turn = None
    for _ in range(300):
        turn = _stored_turn(db_path)
        if turn is not None:
            break
        await asyncio.sleep(0.01)
    assert turn is not None, "human_input never created a turn"
    _resolve_turn(db_path, turn["id"])
    await asyncio.wait_for(call, timeout=5)
    return turn


@pytest.fixture(autouse=True)
def _fast_poll(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(mcp_module, "_HUMAN_INPUT_POLL_INTERVAL", 0.01)


def test_human_input_schema_advertises_both_and_requires_only_prompt() -> None:
    schema = _HUMAN_INPUT_TOOL["inputSchema"]
    assert schema["properties"]["recommended"]["type"] == "string"
    assert schema["properties"]["recommended_reason"]["type"] == "string"
    assert schema["required"] == ["prompt"]


async def test_human_input_stores_recommended_and_reason_for_free_text(
    interactive_server: McpServer, hitl_db: Path
) -> None:
    turn = await _ask(
        interactive_server,
        hitl_db,
        {"prompt": "Name?", "recommended": "Ada", "recommended_reason": "matches the repo owner"},
    )
    assert turn["recommended"] == "Ada"
    assert turn["recommended_reason"] == "matches the repo owner"


async def test_human_input_stores_recommended_inside_choices(
    interactive_server: McpServer, hitl_db: Path
) -> None:
    turn = await _ask(
        interactive_server,
        hitl_db,
        {"prompt": "Pick", "choices": ["red", "green"], "recommended": "green"},
    )
    assert turn["recommended"] == "green"
    assert turn["recommended_reason"] is None


async def test_human_input_drops_recommended_outside_choices_and_logs(
    interactive_server: McpServer, hitl_db: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    turn = await _ask(
        interactive_server,
        hitl_db,
        {
            "prompt": "Pick",
            "choices": ["red", "green"],
            "recommended": "blue",
            "recommended_reason": "because",
        },
    )
    assert turn["recommended"] is None
    assert turn["recommended_reason"] is None
    stderr = capsys.readouterr().err
    assert "blue" in stderr
    assert "red, green" in stderr


async def test_human_input_without_recommended_stores_none(
    interactive_server: McpServer, hitl_db: Path
) -> None:
    turn = await _ask(interactive_server, hitl_db, {"prompt": "Name?"})
    assert turn["recommended"] is None
    assert turn["recommended_reason"] is None


def test_migration_adds_both_columns_to_an_old_hitl_items_table(tmp_path: Path) -> None:
    db_path = tmp_path / "old.db"
    old_connection = sqlite3.connect(db_path)
    old_connection.execute(
        "CREATE TABLE hitl_items (id TEXT PRIMARY KEY, pipeline_id TEXT, content TEXT, "
        "status TEXT, response TEXT, created_at TEXT, resolved_at TEXT)"
    )
    old_connection.execute(
        "INSERT INTO hitl_items (id, pipeline_id, content, status, created_at) "
        "VALUES ('old', 'p', 'Q?', 'pending', 'now')"
    )
    old_connection.commit()
    old_connection.close()

    migrate_connection = sqlite3.connect(db_path)
    migrate_connection.row_factory = sqlite3.Row
    _migrate_hitl_items(migrate_connection)
    columns = {
        row["name"]: row["type"]
        for row in migrate_connection.execute("PRAGMA table_info(hitl_items)")
    }
    row = migrate_connection.execute(
        "SELECT recommended, recommended_reason FROM hitl_items WHERE id = 'old'"
    ).fetchone()
    migrate_connection.close()

    assert columns["recommended"] == "TEXT"
    assert columns["recommended_reason"] == "TEXT"
    assert row["recommended"] is None
    assert row["recommended_reason"] is None
