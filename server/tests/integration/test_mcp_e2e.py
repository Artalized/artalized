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

"""Automated e2e integration tests for the Artalized MCP server (AC-009).

Each scenario:
  - Spawns the real Claude Code CLI (`claude`) configured with `artalized-mcp-server`,
    identified via the REQ-PIPELINE-033 env-var contract (ARTALIZED_RUN_ID/
    ARTALIZED_NODE_ID/ARTALIZED_DB_PATH) -- no CLI argument identifies the node.
  - Uses `claude-haiku-4-5` to minimise per-run API cost
  - Drives the AI model to invoke a specific Artalized MCP tool via a directed prompt
  - Asserts the handler's observable side effect (a `run_variables` row for the
    SQLite-backed tools, or the unaffected filesystem side effect otherwise)
  - Asserts that the Claude Code CLI exits with code 0

The suite is opt-in: every test carries the `real_model_e2e` marker, which the suite's
`conftest.py` skips unless `ARTALIZED_RUN_REAL_MODEL_E2E=1` is set (see
`tests/real_model_opt_in.py`), so neither a routine pull request nor the automatic checks
of a change incur LLM API costs. Once enabled, it also skips when:
  - `claude` is not on PATH
  - Claude credentials are not configured (detected by absence of session files)

The deterministic contract of the MCP tools is covered without a model by
`tests/test_mcp.py`.
"""

import json
import logging
import os
import pwd
import shutil
import subprocess
from pathlib import Path

import pytest

from artalized_server.store import SQLiteStateStore

_log = logging.getLogger(__name__)

_MODEL = "claude-haiku-4-5"
_TIMEOUT_SECONDS = 120

# Resolve artalized-mcp-server: prefer system PATH, fall back to the server venv.
_SERVER_BINARY = shutil.which("artalized-mcp-server") or str(
    Path(__file__).parents[2] / ".venv" / "bin" / "artalized-mcp-server"
)


# ---------------------------------------------------------------------------
# Skip detection
# ---------------------------------------------------------------------------


def _operator_home() -> Path:
    """The account's home directory: the suite's conftest points ``HOME`` elsewhere."""
    return Path(pwd.getpwuid(os.getuid()).pw_dir)


def _claude_on_path() -> bool:
    return shutil.which("claude") is not None


def _credentials_configured() -> bool:
    """Heuristic check for Claude credentials.

    Claude Code stores session data under ~/.claude/sessions/ (or in
    ``CLAUDE_CONFIG_DIR``). If the directory
    contains at least one file the CLI is likely authenticated.
    """
    config_dir = Path(os.environ.get("CLAUDE_CONFIG_DIR") or _operator_home() / ".claude")
    sessions_dir = config_dir / "sessions"
    if not sessions_dir.is_dir():
        return False
    return any(sessions_dir.iterdir())


def _mcp_server_available() -> bool:
    return Path(_SERVER_BINARY).exists()


_SKIP_REASON: str | None = None
if not _claude_on_path():
    _SKIP_REASON = "claude is not on PATH"
elif not _credentials_configured():
    _SKIP_REASON = "Claude credentials are not configured (~/.claude/sessions/ is absent or empty)"
elif not _mcp_server_available():
    _SKIP_REASON = (
        f"artalized-mcp-server binary not found at {_SERVER_BINARY}; "
        "run 'cd server && uv pip install -e .' first"
    )

_skip_if_unavailable = pytest.mark.skipif(
    _SKIP_REASON is not None,
    reason=_SKIP_REASON or "",
)

# These tests spawn the real `claude` CLI directly, so it must authenticate with
# the host's own login rather than the conftest's placeholder API key.
pytestmark = [pytest.mark.no_claude_session, pytest.mark.real_model_e2e]

if _SKIP_REASON:
    _log.info("MCP e2e suite will be skipped: %s", _SKIP_REASON)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    """Return a minimal workspace with the .artalized layout."""
    artalized = tmp_path / ".artalized"
    artalized.mkdir()
    return tmp_path


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    """Return a temp SQLite path with the run_variables schema applied."""
    path = tmp_path / "state.db"
    store = SQLiteStateStore(db_path=path)
    store.open()
    store.close()
    return path


def _mcp_config(run_id: str, node_id: str, db_path: Path) -> dict:
    """Build the MCP config with the REQ-PIPELINE-033 env-var identity
    contract -- no CLI argument identifies the node (AC-001/AC-002)."""
    return {
        "mcpServers": {
            "artalized": {
                "command": _SERVER_BINARY,
                "args": [],
                "env": {
                    "ARTALIZED_RUN_ID": run_id,
                    "ARTALIZED_NODE_ID": node_id,
                    "ARTALIZED_DB_PATH": str(db_path),
                    # The server stays on the test's isolated HOME, not the one of `claude`.
                    "HOME": os.environ["HOME"],
                },
            }
        }
    }


# Environment variable prefixes that put a child claude process in SDK/sub-agent mode.
# When CLAUDECODE=1 is inherited, the child claude cannot invoke --mcp-config tools.
# These are stripped so the child process runs as a standalone CLI.
#
# ``ARTALIZED`` is stripped for a different reason. An engine script node (the lifecycle's
# checks node) exports ARTALIZED_CONFIG_ROOT, the run and node identity and more into the
# pytest process, and the MCP server `claude` spawns inherits them. ARTALIZED_CONFIG_ROOT
# re-roots the server's confidence file under the engine's config root instead of
# ``<workspace>/.artalized``, so the file this suite asserts is written elsewhere. The MCP
# config below carries the identity the scenario needs; nothing else of the engine's belongs.
_STRIP_ENV_PREFIXES = (
    "CLAUDECODE",
    "CLAUDE_CODE",
    "CLAUDE_AGENT",
    "AI_AGENT",
    "MCP_CONNECTION",
    "ARTALIZED",
)


def _clean_env() -> dict[str, str]:
    """Return os.environ for `claude`: operator's HOME, SDK sub-agent and engine vars removed."""
    environment = {
        k: v
        for k, v in os.environ.items()
        if not any(k == prefix or k.startswith(prefix + "_") for prefix in _STRIP_ENV_PREFIXES)
    }
    environment["HOME"] = str(_operator_home())
    return environment


def _run_claude(
    workspace: Path,
    run_id: str,
    node_id: str,
    db_path: Path,
    prompt: str,
) -> subprocess.CompletedProcess:
    config_path = workspace / "mcp-config.json"
    config_path.write_text(
        json.dumps(_mcp_config(run_id, node_id, db_path)),
        encoding="utf-8",
    )

    result = subprocess.run(
        [
            "claude",
            "--mcp-config",
            str(config_path),
            # Non-interactive (-p) runs deny MCP tools unless granted; the
            # server-level grant covers every artalized tool so the scenario
            # never stalls on a permission prompt the harness cannot answer.
            "--allowedTools",
            "mcp__artalized",
            "--model",
            _MODEL,
            "-p",
            prompt,
        ],
        capture_output=True,
        text=True,
        cwd=workspace,
        timeout=_TIMEOUT_SECONDS,
        env=_clean_env(),
        stdin=subprocess.DEVNULL,
    )
    _log.info(
        "claude exit=%d stdout=%r stderr_tail=%r",
        result.returncode,
        result.stdout[:500],
        result.stderr[-500:],
    )
    return result


def _get_variable(db_path: Path, run_id: str, scope: str, key: str) -> str | None:
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        return store.get_variable(run_id, scope, key)
    finally:
        store.close()


def _set_variable(
    db_path: Path, run_id: str, scope: str, key: str, value: str, value_type: str
) -> None:
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        store.set_variable(run_id, scope, key, value, value_type)
    finally:
        store.close()


def test_claude_gets_the_operators_home_and_the_mcp_server_the_isolated_one(
    db_path: Path,
) -> None:
    """The suite confines HOME, which must not hide the login from `claude`."""
    server_environment = _mcp_config("run", "node", db_path)["mcpServers"]["artalized"]["env"]

    assert _clean_env()["HOME"] == pwd.getpwuid(os.getuid()).pw_dir
    assert server_environment.get("HOME") == os.environ["HOME"]


# ---------------------------------------------------------------------------
# TC-009-A: write_output (REQ-PIPELINE-033 AC-004)
# ---------------------------------------------------------------------------


@_skip_if_unavailable
def test_write_output_tool(workspace: Path, db_path: Path) -> None:
    """The AI model invokes write_output; the run_variables row is asserted."""
    run_id = "e2e-run-001"
    node_id = "writer-node"

    result = _run_claude(
        workspace,
        run_id,
        node_id,
        db_path,
        prompt=(
            "You must call the write_output MCP tool exactly once. "
            "Pass name='result' and value='e2e test output value'. "
            "Do not add any other text, just call the tool."
        ),
    )

    assert result.returncode == 0, (
        f"claude exited with code {result.returncode}\n"
        f"stdout: {result.stdout}\nstderr: {result.stderr}"
    )

    assert (
        _get_variable(db_path, run_id, f"nodes.{node_id}.output", "result")
        == "e2e test output value"
    )


# ---------------------------------------------------------------------------
# TC-009-B: read_input (REQ-PIPELINE-033 AC-003)
# ---------------------------------------------------------------------------


@_skip_if_unavailable
def test_read_input_tool(workspace: Path, db_path: Path) -> None:
    """Pre-seed a resolved input value; AI model invokes read_input and returns it."""
    run_id = "e2e-run-002"
    node_id = "reader-node"
    expected_content = "upstream result for e2e test"

    # Pre-seed the resolved input value the engine would have written before spawn.
    _set_variable(db_path, run_id, f"nodes.{node_id}.input", "message", expected_content, "string")

    result = _run_claude(
        workspace,
        run_id,
        node_id,
        db_path,
        prompt=(
            "You must call the read_input MCP tool exactly once with name='message'. "
            "After calling it, reply with the exact content the tool returned, "
            "prefixed with 'CONTENT:' on a single line."
        ),
    )

    assert result.returncode == 0, (
        f"claude exited with code {result.returncode}\n"
        f"stdout: {result.stdout}\nstderr: {result.stderr}"
    )

    assert expected_content in result.stdout, (
        f"Expected '{expected_content}' in claude output.\nstdout: {result.stdout}"
    )


# ---------------------------------------------------------------------------
# TC-009-C: signal_confidence (filesystem side effect, unaffected by the
# SQLite rework beyond the run_id-keyed directory)
# ---------------------------------------------------------------------------


@_skip_if_unavailable
def test_signal_confidence_tool(workspace: Path, db_path: Path) -> None:
    """The AI model invokes signal_confidence; the confidence file is asserted."""
    run_id = "e2e-run-003"
    node_id = "confidence-node"

    result = _run_claude(
        workspace,
        run_id,
        node_id,
        db_path,
        prompt=(
            "You must call the signal_confidence MCP tool exactly once. "
            "Pass score=0.9 and reasoning='e2e test confidence signal'. "
            "Do not add any other text, just call the tool."
        ),
    )

    assert result.returncode == 0, (
        f"claude exited with code {result.returncode}\n"
        f"stdout: {result.stdout}\nstderr: {result.stderr}"
    )

    conf_path = workspace / ".artalized" / "runs" / run_id / "confidence" / f"{node_id}.json"
    assert conf_path.exists(), f"Expected confidence file at {conf_path}"
    data = json.loads(conf_path.read_text())
    assert data["score"] == 0.9
    assert data["node_id"] == node_id


# ---------------------------------------------------------------------------
# TC-009-D: write_feedback_item (incident-store side effect, run_id-keyed)
# ---------------------------------------------------------------------------


@_skip_if_unavailable
def test_write_feedback_item_tool(workspace: Path, db_path: Path) -> None:
    """The AI model invokes write_feedback_item; the incident row is asserted."""
    run_id = "e2e-run-004"
    node_id = "feedback-node"

    result = _run_claude(
        workspace,
        run_id,
        node_id,
        db_path,
        prompt=(
            "You must call the write_feedback_item MCP tool exactly once. "
            "Pass message='e2e feedback from AI model' and severity='warning'. "
            "Do not add any other text, just call the tool."
        ),
    )

    assert result.returncode == 0, (
        f"claude exited with code {result.returncode}\n"
        f"stdout: {result.stdout}\nstderr: {result.stderr}"
    )

    from artalized_server.run_monitor import RunMonitorStore

    incidents = RunMonitorStore(db_path=db_path).list_incidents(run_id=run_id)
    assert len(incidents) == 1, (
        f"Expected exactly one incident for run {run_id!r}, got {incidents!r}"
    )
    incident = incidents[0]
    assert incident["failure_reason"] == "e2e feedback from AI model"
    assert incident["severity"] == "warning"
    assert incident["node_id"] == node_id
    assert incident["resolved"] == 0
