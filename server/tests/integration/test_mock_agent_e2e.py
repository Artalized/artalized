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

"""End-to-end integration test: mock agent + MCP server + draft persistence (AC-006).

Exercises the full mock-agent flow:
  1. Mock agent invoked with a scenario → streams stdout, calls write_draft and write_output
  2. Re-invoked with different input → evaluates new branch, writes revised draft
  3. Re-invoked with "approve" → routes to approve branch, writes approved draft
  4. Asserts correct draft state after each invocation (ordering guarantee)

Uses the real artalized-mcp-server subprocess (same as production), verifying
the full MCP protocol path without an LLM or token cost.
"""

import json
import shutil
import subprocess
import tempfile
from pathlib import Path

import pytest

# ---------------------------------------------------------------------------
# Skip detection
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    """Create an isolated workspace with scenario files and state DB."""
    workspace = tmp_path / "workspace"
    workspace.mkdir()

    # Create .artalized structure
    artalized = workspace / ".artalized"
    artalized.mkdir()

    # Create mock-workflows directory at git toplevel (REQ-PIPELINE-039)
    mock_workflows = workspace / "mock-workflows"
    mock_workflows.mkdir()

    # Write a multi-turn review mock workflow (mirrors demo/mock-workflows/review.yaml)
    (mock_workflows / "review.yaml").write_text(
        "name: review\n"
        "description: Multi-turn review scenario for integration testing\n"
        "stdout_delay_ms: 0\n"
        "stdout:\n"
        '  - "Reviewing..."\n'
        "branches:\n"
        '  - contains: "approve"\n'
        "    steps:\n"
        "      - tool: write_draft\n"
        "        args:\n"
        "          type: variables\n"
        "          variables:\n"
        '            decision: "approved"\n'
        '            notes: "Approved by user"\n'
        "      - tool: write_output\n"
        "        args:\n"
        '          name: "review_status"\n'
        '          value: "Review approved"\n'
        "  - default: true\n"
        "    steps:\n"
        "      - tool: write_draft\n"
        "        args:\n"
        "          type: variables\n"
        "          variables:\n"
        '            decision: "pending"\n'
        '            notes: "Awaiting review: ${input_preview}"\n'
        "      - tool: write_output\n"
        "        args:\n"
        '          name: "review_status"\n'
        '          value: "Review pending"\n',
        encoding="utf-8",
    )

    # Initialize a git repo so the mock agent can find mock workflows via git toplevel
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
    """Return the path to the state DB for the test workspace.

    Also applies the run_monitor schema (RunMonitorStore) so `node_runs` rows
    can be seeded per invocation for the MCP's `_resolve_node_run_id()`
    lookup (REQ-PIPELINE-033 AC-002).
    """
    from artalized_server.run_monitor import RunMonitorStore
    from artalized_server.store import SQLiteStateStore

    db = workspace / ".artalized" / "state.db"
    RunMonitorStore(db_path=db)  # creates the node_runs table (schema-only)
    store = SQLiteStateStore(db_path=db)
    store.open()
    store.close()
    return db


def _seed_node_run(db_path: Path, node_run_id: str, run_id: str, node_id: str) -> None:
    """Insert a minimal `node_runs` row so `_resolve_node_run_id` succeeds."""
    from artalized_server.store import SQLiteStateStore

    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        conn = store._require_open()
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.execute(
            "INSERT OR REPLACE INTO node_runs (id, run_id, node_id, status, start_timestamp) "
            "VALUES (?, ?, ?, 'running', '2026-01-01T00:00:00Z')",
            (node_run_id, run_id, node_id),
        )
        conn.commit()
    finally:
        store.close()


def _build_mcp_config(run_id: str, node_id: str, db_path: Path) -> dict:
    """Build MCP config pointing to the real artalized-mcp-server.

    Identity travels via env vars only (REQ-PIPELINE-033 AC-001/AC-002).
    """
    return {
        "mcpServers": {
            "artalized": {
                "command": _MCP_SERVER_BIN,
                "args": [],
                "env": {
                    "ARTALIZED_RUN_ID": run_id,
                    "ARTALIZED_NODE_ID": node_id,
                    "ARTALIZED_DB_PATH": str(db_path),
                },
            }
        }
    }


def _invoke_mock_agent(
    workspace: Path,
    db_path: Path,
    input_content: str,
    pipeline_id: str = "test-pipeline",
    node_id: str = "review",
    node_run_id: str = "nrun-001",
) -> subprocess.CompletedProcess:
    """Invoke artalized-mock-agent once and return the result.

    `pipeline_id` is retained only as a naming input to derive a unique
    `run_id` per node_run_id (mirroring the one-run-per-invocation model);
    the MCP itself no longer receives a pipeline_id at all.
    """
    run_id = f"run-for-{node_run_id}"
    _seed_node_run(db_path, node_run_id, run_id, node_id)

    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp = Path(tmp_dir)

        input_file = tmp / "input.txt"
        input_file.write_text(input_content, encoding="utf-8")

        output_file = tmp / "output.txt"

        mcp_config = _build_mcp_config(run_id, node_id, db_path)
        mcp_config_file = tmp / "mcp-config.json"
        mcp_config_file.write_text(json.dumps(mcp_config), encoding="utf-8")

        result = subprocess.run(
            [
                _MOCK_AGENT_BIN,
                "--skill",
                "mock:review",
                "--input",
                str(input_file),
                "--output",
                str(output_file),
                "--mcp-config",
                str(mcp_config_file),
            ],
            capture_output=True,
            text=True,
            cwd=workspace,
            timeout=30,
        )

    return result


def _get_draft(db_path: Path, node_run_id: str) -> dict | None:
    """Read the draft for a node_run_id directly from the DB."""
    from artalized_server.store import SQLiteStateStore

    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        draft = store.get_draft(node_run_id)
        if draft is None:
            return None
        return {"type": draft.type.value, "payload": draft.payload}
    finally:
        store.close()


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestMockAgentE2E:
    """Full end-to-end: mock agent → MCP server → draft persistence."""

    def test_default_branch_writes_pending_draft(self, workspace: Path, db_path: Path) -> None:
        """First invocation with generic input → default branch → pending draft."""
        result = _invoke_mock_agent(workspace, db_path, "Please review my code changes")

        assert result.returncode == 0, f"Mock agent failed: {result.stderr}"
        assert "Reviewing..." in result.stdout

        draft = _get_draft(db_path, "nrun-001")
        assert draft is not None
        assert draft["type"] == "variables"
        assert draft["payload"]["variables"]["decision"] == "pending"
        assert "review my code" in draft["payload"]["variables"]["notes"]

    def test_approve_branch_writes_approved_draft(self, workspace: Path, db_path: Path) -> None:
        """Invocation with approve keyword → approved branch → approved draft."""
        result = _invoke_mock_agent(workspace, db_path, "I approve this change")

        assert result.returncode == 0, f"Mock agent failed: {result.stderr}"
        assert "Reviewing..." in result.stdout

        draft = _get_draft(db_path, "nrun-001")
        assert draft is not None
        assert draft["type"] == "variables"
        assert draft["payload"]["variables"]["decision"] == "approved"

    def test_multi_turn_draft_progression(self, workspace: Path, db_path: Path) -> None:
        """Simulate multi-turn: default → approve; verify draft changes on each turn."""
        node_run_id = "nrun-multiturn"

        # Turn 1: generic message → pending draft
        result1 = _invoke_mock_agent(
            workspace,
            db_path,
            "What are the implications?",
            node_run_id=node_run_id,
        )
        assert result1.returncode == 0

        draft1 = _get_draft(db_path, node_run_id)
        assert draft1 is not None
        assert draft1["payload"]["variables"]["decision"] == "pending"

        # Turn 2: approve message → approved draft (replaces previous)
        result2 = _invoke_mock_agent(
            workspace,
            db_path,
            "Looks good, I approve",
            node_run_id=node_run_id,
        )
        assert result2.returncode == 0

        draft2 = _get_draft(db_path, node_run_id)
        assert draft2 is not None
        assert draft2["payload"]["variables"]["decision"] == "approved"

    def test_write_output_persists_via_mcp(self, workspace: Path, db_path: Path) -> None:
        """Verify write_output MCP tool call persists to run_variables (AC-004)."""
        from artalized_server.store import SQLiteStateStore

        node_run_id = "nrun-output"
        result = _invoke_mock_agent(
            workspace,
            db_path,
            "Test input",
            node_run_id=node_run_id,
        )
        assert result.returncode == 0

        run_id = f"run-for-{node_run_id}"
        store = SQLiteStateStore(db_path=db_path)
        store.open()
        try:
            review_status = store.get_variable(run_id, "nodes.review.output", "review_status")
        finally:
            store.close()
        assert review_status is not None
        assert "Review pending" in review_status

    def test_unknown_scenario_exits_nonzero(self, workspace: Path, db_path: Path) -> None:
        """Mock agent with unknown scenario exits non-zero with descriptive error."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp = Path(tmp_dir)
            input_file = tmp / "input.txt"
            input_file.write_text("test", encoding="utf-8")

            result = subprocess.run(
                [
                    _MOCK_AGENT_BIN,
                    "--skill",
                    "mock:nonexistent",
                    "--input",
                    str(input_file),
                ],
                capture_output=True,
                text=True,
                cwd=workspace,
                timeout=10,
            )

        assert result.returncode != 0
        assert "not found" in result.stderr.lower() or "error" in result.stderr.lower()
