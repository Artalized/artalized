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

"""End-to-end integration test: mock agent + interactive MCP server + human_input (REQ-PIPELINE-048).

Exercises the full interactive-agent dialogue chain without an LLM or a running
websocket server:

  1. The artalized-mock-agent is invoked with a scenario that calls human_input
     twice then write_output ${human_response} — the same scenario the demo and
     reference pipelines use.
  2. The MCP server runs with --interactive (as the pipeline runner spawns it for
     interactive: true nodes), so it advertises and serves the human_input tool.
  3. Each human_input call creates a hitl_items row, transitions the node-run to
     hitl_needed, and blocks. A background resolver mimics the monitor/API by
     setting the row's status to resolved with a response.
  4. Asserts: two pending turns (turn_index 0 then 1) appear and pause the
     node-run; resolving each resumes the agent; the final output reflects the
     most recent human reply.

Uses the real artalized-mcp-server and artalized-mock-agent subprocesses (same
as production), verifying the full MCP protocol path.
"""

import json
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).parents[3]
_MOCK_AGENT_BIN = shutil.which("artalized-mock-agent") or str(
    _REPO_ROOT / "mock" / ".venv" / "bin" / "artalized-mock-agent"
)
_MCP_SERVER_BIN = shutil.which("artalized-mcp-server") or str(
    _REPO_ROOT / "server" / ".venv" / "bin" / "artalized-mcp-server"
)


def _binaries_available() -> bool:
    return Path(_MOCK_AGENT_BIN).exists() and Path(_MCP_SERVER_BIN).exists()


_SKIP_REASON: str | None = None
if not _binaries_available():
    _SKIP_REASON = (
        f"Required binaries not found. Mock agent: {_MOCK_AGENT_BIN}, "
        f"MCP server: {_MCP_SERVER_BIN}. "
        "Run 'cd mock && uv pip install -e .' and 'cd server && uv pip install -e .' first."
    )


pytestmark = pytest.mark.skipif(_SKIP_REASON is not None, reason=_SKIP_REASON or "")

_PIPELINE_ID = "test-interactive"
_NODE_ID = "converse"
_NODE_RUN_ID = "nrun-converse-001"
_RUN_ID = "run-converse-001"


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    """Create an isolated workspace with the greet scenario and a git toplevel."""
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / ".artalized").mkdir()

    mock_workflows = workspace / "mock-workflows"
    mock_workflows.mkdir()
    (mock_workflows / "greet.yaml").write_text(
        "name: greet\n"
        "description: Multi-turn human_input scenario for integration testing\n"
        "stdout_delay_ms: 0\n"
        "stdout:\n"
        '  - "Starting conversation..."\n'
        "branches:\n"
        "  - default: true\n"
        "    steps:\n"
        "      - tool: human_input\n"
        "        args:\n"
        '          prompt: "What is your name?"\n'
        "      - tool: human_input\n"
        "        args:\n"
        '          prompt: "Where would you like to travel?"\n'
        "      - tool: write_output\n"
        "        args:\n"
        '          name: "trip_plan"\n'
        '          value: "Planning a trip to ${human_response}."\n',
        encoding="utf-8",
    )

    subprocess.run(["git", "init"], cwd=workspace, capture_output=True, check=True)
    subprocess.run(
        ["git", "config", "user.email", "test@test.com"],
        cwd=workspace,
        capture_output=True,
        check=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Test"],
        cwd=workspace,
        capture_output=True,
        check=True,
    )
    return workspace


@pytest.fixture
def db_path(workspace: Path) -> Path:
    """Return a state DB seeded with a pipeline + running node_run."""
    from artalized_server.run_monitor import RunMonitorStore
    from artalized_server.state import PipelineRecord, PipelineStatus, utcnow
    from artalized_server.store import SQLiteStateStore

    db = workspace / ".artalized" / "state.db"
    RunMonitorStore(db_path=db)  # creates runs / node_runs / branches / dag_snapshots

    store = SQLiteStateStore(db_path=db)
    store.open()
    try:
        now = utcnow()
        store.save_pipeline(
            PipelineRecord(
                id=_PIPELINE_ID,
                workspace_path=str(workspace),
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
            "VALUES ('snap-1', ?, '[]', '[]', ?)",
            (_PIPELINE_ID, now),
        )
        conn.execute(
            "INSERT INTO branches (id, pipeline_id, branch_name, "
            "max_concurrent_runs, on_cap_reached, created_at) "
            "VALUES ('branch-1', ?, 'main', 1, 'queue', ?)",
            (_PIPELINE_ID, now),
        )
        conn.execute(
            "INSERT INTO runs (id, pipeline_id, branch_id, run_number, "
            "trigger_source, dag_snapshot_id, status, start_timestamp) "
            "VALUES (?, ?, 'branch-1', 1, 'api', 'snap-1', 'running', ?)",
            (_RUN_ID, _PIPELINE_ID, now),
        )
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
            "VALUES (?, ?, ?, 'running', ?)",
            (_NODE_RUN_ID, _RUN_ID, _NODE_ID, now),
        )
        conn.commit()
    finally:
        store.close()
    return db


def _mcp_config(db_path: Path) -> dict:
    """MCP config pointing to the real server with --interactive (as the runner
    spawns it). Identity travels via env vars only (REQ-PIPELINE-033 AC-001/
    AC-002); node_run_id is derived server-side from (run_id, node_id) via the
    node_runs row seeded by the `db_path` fixture."""
    return {
        "mcpServers": {
            "artalized": {
                "command": _MCP_SERVER_BIN,
                "args": ["--interactive"],
                "env": {
                    "ARTALIZED_RUN_ID": _RUN_ID,
                    "ARTALIZED_NODE_ID": _NODE_ID,
                    "ARTALIZED_DB_PATH": str(db_path),
                },
            }
        }
    }


def _node_run_status(db_path: Path) -> str:
    conn = sqlite3.connect(str(db_path))
    try:
        row = conn.execute("SELECT status FROM node_runs WHERE id = ?", (_NODE_RUN_ID,)).fetchone()
        return row[0]
    finally:
        conn.close()


def _pending_turns(db_path: Path) -> list[int]:
    conn = sqlite3.connect(str(db_path))
    try:
        rows = conn.execute(
            "SELECT turn_index FROM hitl_items WHERE node_run_id = ? "
            "AND status = 'pending' ORDER BY turn_index",
            (_NODE_RUN_ID,),
        ).fetchall()
        return [r[0] for r in rows]
    finally:
        conn.close()


def _resolve_pending(db_path: Path, response: str) -> bool:
    """Resolve the latest pending hitl item (mimics the monitor/API accept). Returns True if one was resolved."""
    conn = sqlite3.connect(str(db_path))
    try:
        row = conn.execute(
            "SELECT id FROM hitl_items WHERE node_run_id = ? AND status = 'pending' "
            "ORDER BY turn_index DESC LIMIT 1",
            (_NODE_RUN_ID,),
        ).fetchone()
        if not row:
            return False
        conn.execute(
            "UPDATE hitl_items SET status = 'resolved', response = ? WHERE id = ?",
            (response, row[0]),
        )
        conn.commit()
        return True
    finally:
        conn.close()


def test_interactive_agent_multi_turn_human_input(workspace: Path, db_path: Path) -> None:
    """Full chain: mock agent calls human_input twice, each pauses and resumes (AC-002/003/004)."""
    result_holder: dict = {}

    def _run_agent() -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            input_file = tmp / "input.txt"
            input_file.write_text("hello", encoding="utf-8")
            mcp_config_file = tmp / "mcp-config.json"
            mcp_config_file.write_text(json.dumps(_mcp_config(db_path)), encoding="utf-8")
            result_holder["result"] = subprocess.run(
                [
                    _MOCK_AGENT_BIN,
                    "--skill",
                    "mock:greet",
                    "--input",
                    str(input_file),
                    "--mcp-config",
                    str(mcp_config_file),
                ],
                capture_output=True,
                text=True,
                cwd=workspace,
                timeout=60,
            )

    agent_thread = threading.Thread(target=_run_agent, daemon=True)
    agent_thread.start()

    # Turn 0 — wait for the first pause, observe hitl_needed, then resolve.
    answers = ["Ada", "Tokyo"]
    observed_turns: list[int] = []
    for expected_turn, answer in enumerate(answers):
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            # The item row and the node-run status are two commits, so the item can be
            # visible a moment before the pause is.
            if (
                expected_turn in _pending_turns(db_path)
                and _node_run_status(db_path) == "hitl_needed"
            ):
                break
            time.sleep(0.1)
        else:
            raise AssertionError(
                f"turn {expected_turn} never paused: pending turns {_pending_turns(db_path)}, "
                f"node run {_node_run_status(db_path)!r}"
            )

        observed_turns.append(expected_turn)
        assert _resolve_pending(db_path, answer)

        # Wait for the node-run to resume out of hitl_needed before the next turn.
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if _node_run_status(db_path) == "running":
                break
            time.sleep(0.1)

    agent_thread.join(timeout=30)
    assert not agent_thread.is_alive(), "mock agent did not exit after dialogue"

    result = result_holder["result"]
    assert result.returncode == 0, f"mock agent failed: {result.stderr}"

    # Monotonic, distinct turns were surfaced.
    assert observed_turns == [0, 1]

    # The agent's final output reflects the most recent human reply
    # (REQ-PIPELINE-033 AC-004: write_output persists to run_variables).
    from artalized_server.store import SQLiteStateStore

    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        trip_plan = store.get_variable(_RUN_ID, f"nodes.{_NODE_ID}.output", "trip_plan")
    finally:
        store.close()
    assert trip_plan is not None
    assert "Tokyo" in trip_plan

    # The node-run ended back in running (the engine, not the MCP tool, marks completion).
    assert _node_run_status(db_path) == "running"
