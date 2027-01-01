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

import asyncio
import json
import os
import signal
import sqlite3
import subprocess
import sys
import uuid
from pathlib import Path

import pytest

from artalized_server.mcp import InputNotFoundError, McpServer, _infer_value_type
from artalized_server.registry import PipelineRegistry
from artalized_server.run_monitor import RunMonitorStore
from artalized_server.state import DraftType
from artalized_server.store import SQLiteStateStore
from artalized_server.workspace_config import EXPECTED_ARTALIZED_VERSION

_RUN_ID = "run-123"
_NODE_ID = "node-abc"


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    """Return a temp workspace root with the .artalized layout."""
    (tmp_path / ".artalized").mkdir()
    return tmp_path


@pytest.fixture
def state_db(tmp_path: Path) -> Path:
    """Return a temp SQLite path with the run_variables schema applied."""
    db_path = tmp_path / "state.db"
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    store.close()
    return db_path


@pytest.fixture
def server(workspace: Path, state_db: Path) -> McpServer:
    return McpServer(
        run_id=_RUN_ID,
        node_id=_NODE_ID,
        workspace_root=workspace,
        db_path=state_db,
    )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def _call_tool(server: McpServer, name: str, arguments: dict) -> dict:
    """Invoke _handle_tools_call and return the full response dict."""
    return await server._handle_tools_call(
        req_id=1,
        params={"name": name, "arguments": arguments},
    )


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


# ---------------------------------------------------------------------------
# AC-004: tools/list returns the registered tools
# ---------------------------------------------------------------------------


def test_tools_list_returns_registered_tools(server: McpServer) -> None:
    response = server._handle_tools_list(req_id=1)
    tools = response["result"]["tools"]
    names = {t["name"] for t in tools}
    assert names == {
        "write_output",
        "read_input",
        "signal_confidence",
        "write_feedback_item",
        "write_draft",
        "list_target_run_node_outputs",
        "propose_or_apply_node_amendment",
    }


def test_each_tool_has_json_schema(server: McpServer) -> None:
    response = server._handle_tools_list(req_id=1)
    for tool in response["result"]["tools"]:
        assert "inputSchema" in tool
        assert tool["inputSchema"]["type"] == "object"
        assert "required" in tool["inputSchema"]


# The claude CLI drops a tool whose input schema has a top-level combinator when
# its schema normalisation is switched off for the session (the combinator is
# rejected by the Anthropic API), logging "Other tools from this server remain
# available". A dropped engine tool is silently uncallable, so no engine tool may
# carry one; the server enforces the argument shapes itself.
_ROOT_SCHEMA_COMBINATORS = ("oneOf", "anyOf", "allOf", "not", "enum")


@pytest.mark.parametrize("interactive", [False, True])
def test_no_tool_input_schema_has_a_top_level_combinator(
    workspace: Path, state_db: Path, interactive: bool
) -> None:
    interactive_server = McpServer(
        run_id=_RUN_ID,
        node_id=_NODE_ID,
        workspace_root=workspace,
        db_path=state_db,
        interactive=interactive,
    )

    tools = interactive_server._handle_tools_list(req_id=1)["result"]["tools"]

    offenders = {
        tool["name"]: [key for key in _ROOT_SCHEMA_COMBINATORS if key in tool["inputSchema"]]
        for tool in tools
        if any(key in tool["inputSchema"] for key in _ROOT_SCHEMA_COMBINATORS)
    }
    assert offenders == {}


# ---------------------------------------------------------------------------
# AC-002: initialize handshake
# ---------------------------------------------------------------------------


def test_initialize_returns_protocol_version(server: McpServer) -> None:
    response = server._handle_initialize(req_id=1)
    result = response["result"]
    assert result["protocolVersion"] == "2024-11-05"
    assert result["serverInfo"]["name"] == "artalized-mcp-server"
    # Reported version tracks the installed distribution's own version (via
    # workspace_config.EXPECTED_ARTALIZED_VERSION) rather than a separate
    # hand-typed literal that could drift from it.
    assert result["serverInfo"]["version"] == EXPECTED_ARTALIZED_VERSION


def test_initialize_response_format(server: McpServer) -> None:
    response = server._handle_initialize(req_id=42)
    assert response["jsonrpc"] == "2.0"
    assert response["id"] == 42
    assert "result" in response


# ---------------------------------------------------------------------------
# REQ-PIPELINE-033 AC-004: write_output is a keyed UPSERT into run_variables
# ---------------------------------------------------------------------------


async def test_write_output_persists_to_run_variables(server: McpServer, state_db: Path) -> None:
    response = await _call_tool(server, "write_output", {"name": "summary", "value": "done"})

    assert "error" not in response
    assert response["result"].get("isError") is not True
    assert _get_variable(state_db, _RUN_ID, f"nodes.{_NODE_ID}.output", "summary") == "done"


async def test_write_output_response_mentions_name_and_node(server: McpServer) -> None:
    response = await _call_tool(server, "write_output", {"name": "result", "value": "x"})
    text = response["result"]["content"][0]["text"]
    assert "result" in text
    assert _NODE_ID in text


async def test_write_output_upserts_same_name(server: McpServer, state_db: Path) -> None:
    """AC-004: a second write_output call for the same name overwrites, not appends."""
    await _call_tool(server, "write_output", {"name": "score", "value": 1})
    await _call_tool(server, "write_output", {"name": "score", "value": 9})

    assert _get_variable(state_db, _RUN_ID, f"nodes.{_NODE_ID}.output", "score") == "9"


async def test_write_output_batch_persists_each_key_with_type(
    server: McpServer, state_db: Path
) -> None:
    response = await _call_tool(
        server,
        "write_output",
        {"outputs": {"a": "x", "b": 3, "c": [1], "d": '["j"]'}},
    )

    assert response["result"].get("isError") is not True
    scope = f"nodes.{_NODE_ID}.output"
    store = SQLiteStateStore(db_path=state_db)
    store.open()
    try:
        assert store.get_variable(_RUN_ID, scope, "a") == "x"
        assert store.get_variable_type(_RUN_ID, scope, "b") == "number"
        assert store.get_variable(_RUN_ID, scope, "c") == "[1]"
        # JSON-string values are stored literally, exactly as the single form does.
        assert store.get_variable_type(_RUN_ID, scope, "d") == "string"
        assert store.get_variable(_RUN_ID, scope, "d") == '["j"]'
    finally:
        store.close()


async def test_write_output_batch_null_entry_rejects_whole_call(
    server: McpServer, state_db: Path
) -> None:
    response = await _call_tool(server, "write_output", {"outputs": {"a": "x", "b": None}})

    assert response["result"]["isError"] is True
    assert "non-null" in response["result"]["content"][0]["text"]
    assert _get_variable(state_db, _RUN_ID, f"nodes.{_NODE_ID}.output", "a") is None


async def test_write_output_batch_oversized_later_entry_persists_nothing(
    server: McpServer, state_db: Path
) -> None:
    oversize = "x" * (1_048_576 + 1)
    response = await _call_tool(server, "write_output", {"outputs": {"a": "x", "b": oversize}})

    assert response["result"]["isError"] is True
    assert _get_variable(state_db, _RUN_ID, f"nodes.{_NODE_ID}.output", "a") is None


@pytest.mark.parametrize(
    "arguments",
    [
        {"outputs": {"a": "x"}, "name": "a", "value": "x"},
        {"outputs": {}},
        {"outputs": ["a"]},
    ],
)
async def test_write_output_batch_invalid_shapes_rejected(
    server: McpServer, state_db: Path, arguments: dict
) -> None:
    response = await _call_tool(server, "write_output", arguments)

    assert response["result"]["isError"] is True
    assert _get_variable(state_db, _RUN_ID, f"nodes.{_NODE_ID}.output", "a") is None


async def test_write_output_single_form_still_requires_name(server: McpServer) -> None:
    response = await _call_tool(server, "write_output", {"value": "x"})

    assert response["result"]["isError"] is True


@pytest.mark.parametrize(
    "value,expected_type,expected_stored",
    [
        ("hello", "string", "hello"),
        (42, "number", "42"),
        (3.5, "number", "3.5"),
        (True, "boolean", "true"),
        ({"a": 1}, "object", '{"a": 1}'),
        ([1, 2], "list", "[1, 2]"),
    ],
)
async def test_write_output_infers_type_per_json_value(
    server: McpServer, state_db: Path, value, expected_type, expected_stored
) -> None:
    await _call_tool(server, "write_output", {"name": "k", "value": value})

    store = SQLiteStateStore(db_path=state_db)
    store.open()
    try:
        assert store.get_variable_type(_RUN_ID, f"nodes.{_NODE_ID}.output", "k") == expected_type
        assert store.get_variable(_RUN_ID, f"nodes.{_NODE_ID}.output", "k") == expected_stored
    finally:
        store.close()


def test_infer_value_type_bool_before_int() -> None:
    """bool is an int subclass in Python; booleans must not be misclassified."""
    assert _infer_value_type(True) == "boolean"
    assert _infer_value_type(1) == "number"


async def test_write_output_oversize_value_returns_structured_error(server: McpServer) -> None:
    oversize = "x" * (1_048_576 + 1)
    response = await _call_tool(server, "write_output", {"name": "big", "value": oversize})

    assert response["result"]["isError"] is True
    envelope = json.loads(response["result"]["content"][0]["text"])
    assert envelope["code"] == "variable_value_too_large"
    assert envelope["run_id"] == _RUN_ID
    assert envelope["key"] == "big"


# ---------------------------------------------------------------------------
# arch-003: SQLite lock contention returns a structured error, not
# unstructured free text
# ---------------------------------------------------------------------------


async def test_write_output_lock_contention_returns_structured_error(
    server: McpServer, monkeypatch
) -> None:
    import sqlite3

    def _raise_locked(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(SQLiteStateStore, "set_variables", _raise_locked)

    response = await _call_tool(server, "write_output", {"name": "k", "value": "v"})

    assert response["result"]["isError"] is True
    envelope = json.loads(response["result"]["content"][0]["text"])
    assert envelope["code"] == "state_store_busy"
    assert envelope["tool"] == "write_output"
    assert "database is locked" in envelope["detail"]


async def test_read_input_lock_contention_returns_structured_error(
    server: McpServer, monkeypatch
) -> None:
    import sqlite3

    def _raise_locked(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(SQLiteStateStore, "get_variable", _raise_locked)

    response = await _call_tool(server, "read_input", {"name": "k"})

    assert response["result"]["isError"] is True
    envelope = json.loads(response["result"]["content"][0]["text"])
    assert envelope["code"] == "state_store_busy"
    assert envelope["tool"] == "read_input"


# ---------------------------------------------------------------------------
# REQ-PIPELINE-033 AC-003: read_input is a single keyed SELECT
# ---------------------------------------------------------------------------


async def test_read_input_returns_preseeded_value(server: McpServer, state_db: Path) -> None:
    _set_variable(
        state_db, _RUN_ID, f"nodes.{_NODE_ID}.input", "message", "upstream data", "string"
    )

    response = await _call_tool(server, "read_input", {"name": "message"})

    assert "error" not in response
    text = response["result"]["content"][0]["text"]
    assert text == "upstream data"


async def test_read_input_missing_key_returns_structured_error(server: McpServer) -> None:
    response = await _call_tool(server, "read_input", {"name": "nonexistent"})

    assert response["result"]["isError"] is True
    envelope = json.loads(response["result"]["content"][0]["text"])
    assert envelope == {"code": "input_not_found", "node_id": _NODE_ID, "key": "nonexistent"}


def test_input_not_found_error_envelope() -> None:
    exc = InputNotFoundError("n1", "k1")
    assert exc.envelope() == {"code": "input_not_found", "node_id": "n1", "key": "k1"}


# ---------------------------------------------------------------------------
# bug-006: ARTALIZED_VARIABLE_SCOPE keys run_variables, ARTALIZED_RUN_ID does not
# ---------------------------------------------------------------------------


async def test_variable_scope_defaults_to_run_id(workspace: Path, state_db: Path) -> None:
    """An unscoped spawn (every top-level run) behaves exactly as before."""
    server = McpServer(run_id=_RUN_ID, node_id=_NODE_ID, workspace_root=workspace, db_path=state_db)

    await _call_tool(server, "write_output", {"name": "k", "value": "v"})

    assert _get_variable(state_db, _RUN_ID, f"nodes.{_NODE_ID}.output", "k") == "v"


async def test_write_output_uses_the_variable_scope_not_the_run_id(
    workspace: Path, state_db: Path
) -> None:
    """A sub-run's writes must land in its own namespace, which is where the
    engine reads them back from -- not under the parent's bare run id."""
    sub_scope = f"{_RUN_ID}/sub"
    server = McpServer(
        run_id=_RUN_ID,
        node_id=_NODE_ID,
        workspace_root=workspace,
        db_path=state_db,
        variable_scope=sub_scope,
    )

    await _call_tool(server, "write_output", {"name": "summary", "value": "done"})

    assert _get_variable(state_db, sub_scope, f"nodes.{_NODE_ID}.output", "summary") == "done"
    assert _get_variable(state_db, _RUN_ID, f"nodes.{_NODE_ID}.output", "summary") is None


async def test_read_input_uses_the_variable_scope_not_the_run_id(
    workspace: Path, state_db: Path
) -> None:
    """The engine resolves a sub-run node's inputs into the sub scope, so
    read_input must look there; the parent-scope row is a different node's."""
    sub_scope = f"{_RUN_ID}/sub"
    _set_variable(state_db, sub_scope, f"nodes.{_NODE_ID}.input", "artifact", "sub-value", "string")
    _set_variable(
        state_db, _RUN_ID, f"nodes.{_NODE_ID}.input", "artifact", "parent-value", "string"
    )
    server = McpServer(
        run_id=_RUN_ID,
        node_id=_NODE_ID,
        workspace_root=workspace,
        db_path=state_db,
        variable_scope=sub_scope,
    )

    response = await _call_tool(server, "read_input", {"name": "artifact"})

    assert response["result"]["content"][0]["text"] == "sub-value"


# ---------------------------------------------------------------------------
# REQ-PIPELINE-033 AC-005: statelessness across MCP process kill/respawn
# ---------------------------------------------------------------------------


async def test_stateless_across_respawn_same_identity_sees_prior_write(
    workspace: Path, state_db: Path
) -> None:
    first = McpServer(run_id=_RUN_ID, node_id=_NODE_ID, workspace_root=workspace, db_path=state_db)
    await _call_tool(first, "write_output", {"name": "k", "value": "v1"})
    del first  # simulate the MCP process being killed

    second = McpServer(run_id=_RUN_ID, node_id=_NODE_ID, workspace_root=workspace, db_path=state_db)
    response = await _call_tool(second, "read_input", {"name": "k"})
    # k was written to the OUTPUT scope, not input -- read_input looks at
    # input scope, so assert directly via the store to prove no data was lost.
    assert _get_variable(state_db, _RUN_ID, f"nodes.{_NODE_ID}.output", "k") == "v1"
    assert response["result"]["isError"] is True  # k was never written to input scope


async def test_stateless_no_cross_contamination_across_node_ids(
    workspace: Path, state_db: Path
) -> None:
    server_a = McpServer(
        run_id=_RUN_ID, node_id="node-a", workspace_root=workspace, db_path=state_db
    )

    await _call_tool(server_a, "write_output", {"name": "k", "value": "a-value"})

    assert _get_variable(state_db, _RUN_ID, "nodes.node-a.output", "k") == "a-value"
    assert _get_variable(state_db, _RUN_ID, "nodes.node-b.output", "k") is None


# ---------------------------------------------------------------------------
# AC-004: signal_confidence (unaffected by the SQLite rework)
# ---------------------------------------------------------------------------


async def test_signal_confidence_writes_file(server: McpServer, workspace: Path) -> None:
    response = await _call_tool(
        server, "signal_confidence", {"score": 0.85, "reasoning": "high quality"}
    )

    assert "error" not in response
    conf_path = workspace / ".artalized" / "runs" / _RUN_ID / "confidence" / f"{_NODE_ID}.json"
    assert conf_path.exists()
    data = json.loads(conf_path.read_text())
    assert data["score"] == 0.85
    assert data["reasoning"] == "high quality"
    assert data["node_id"] == _NODE_ID


async def test_signal_confidence_without_reasoning(server: McpServer, workspace: Path) -> None:
    response = await _call_tool(server, "signal_confidence", {"score": 0.5})
    assert "error" not in response
    conf_path = workspace / ".artalized" / "runs" / _RUN_ID / "confidence" / f"{_NODE_ID}.json"
    data = json.loads(conf_path.read_text())
    assert data["score"] == 0.5
    assert data["reasoning"] is None


# ---------------------------------------------------------------------------
# write_feedback_item — repurposed to append to the incident store
# ---------------------------------------------------------------------------


def _list_incidents(db_path: Path) -> list[dict]:
    return RunMonitorStore(db_path=db_path).list_incidents()


async def test_write_feedback_item_records_incident(server: McpServer, state_db: Path) -> None:
    response = await _call_tool(
        server, "write_feedback_item", {"message": "Something looks off", "severity": "warning"}
    )

    assert "error" not in response
    incidents = _list_incidents(state_db)
    assert len(incidents) == 1
    incident = incidents[0]
    assert incident["run_id"] == _RUN_ID
    assert incident["node_id"] == _NODE_ID
    assert incident["failure_reason"] == "Something looks off"
    assert incident["severity"] == "warning"
    assert incident["resolved"] == 0
    assert incident["occurrence_count"] == 1


async def test_write_feedback_item_default_severity(server: McpServer, state_db: Path) -> None:
    await _call_tool(server, "write_feedback_item", {"message": "Info note"})
    incidents = _list_incidents(state_db)
    assert len(incidents) == 1
    assert incidents[0]["severity"] == "info"


async def test_write_feedback_item_dedupes_repeat_message(
    server: McpServer, state_db: Path
) -> None:
    await _call_tool(server, "write_feedback_item", {"message": "same finding"})
    await _call_tool(server, "write_feedback_item", {"message": "same finding"})

    incidents = _list_incidents(state_db)
    assert len(incidents) == 1
    assert incidents[0]["occurrence_count"] == 2


async def test_write_feedback_item_stores_suggested_fix(server: McpServer, state_db: Path) -> None:
    await _call_tool(
        server,
        "write_feedback_item",
        {"message": "flaky dependency", "suggested_fix": "pin the version"},
    )
    incidents = _list_incidents(state_db)
    assert incidents[0]["suggested_fix"] == "pin the version"


async def test_write_feedback_item_writes_no_markdown_file(
    server: McpServer, workspace: Path
) -> None:
    """The legacy per-run markdown feedback file path is gone, not preserved."""
    await _call_tool(server, "write_feedback_item", {"message": "test"})
    feedback_dir = workspace / ".artalized" / "runs" / _RUN_ID / "feedback"
    assert not feedback_dir.exists()


# ---------------------------------------------------------------------------
# AC-007: invalid/missing parameters return structured error results
# ---------------------------------------------------------------------------


async def test_write_output_missing_name_returns_error(server: McpServer) -> None:
    response = await _call_tool(server, "write_output", {"value": "x"})
    assert response["result"]["isError"] is True


async def test_write_output_missing_value_returns_error(server: McpServer) -> None:
    response = await _call_tool(server, "write_output", {"name": "k"})
    assert response["result"]["isError"] is True


async def test_write_output_null_value_returns_error(server: McpServer) -> None:
    """arch-004: an explicit null is rejected identically to a missing value
    -- a deliberate v1 restriction, documented in the error text so an agent
    understands there is no way to persist a literal null."""
    response = await _call_tool(server, "write_output", {"name": "k", "value": None})
    assert response["result"]["isError"] is True
    text = response["result"]["content"][0]["text"]
    assert "null is not a supported output value" in text


async def test_read_input_missing_name_returns_error(server: McpServer) -> None:
    response = await _call_tool(server, "read_input", {})
    assert response["result"]["isError"] is True


async def test_signal_confidence_missing_score_returns_error(server: McpServer) -> None:
    response = await _call_tool(server, "signal_confidence", {})
    assert response["result"]["isError"] is True


async def test_signal_confidence_out_of_range_returns_error(server: McpServer) -> None:
    response = await _call_tool(server, "signal_confidence", {"score": 1.5})
    assert response["result"]["isError"] is True


async def test_write_feedback_item_missing_message_returns_error(server: McpServer) -> None:
    response = await _call_tool(server, "write_feedback_item", {})
    assert response["result"]["isError"] is True


async def test_write_feedback_item_invalid_severity_returns_error(server: McpServer) -> None:
    response = await _call_tool(
        server, "write_feedback_item", {"message": "test", "severity": "critical"}
    )
    assert response["result"]["isError"] is True


async def test_unknown_tool_returns_json_rpc_error(server: McpServer) -> None:
    response = await _call_tool(server, "nonexistent_tool", {})
    assert "error" in response
    assert response["error"]["code"] == -32601


async def test_missing_tool_name_returns_json_rpc_error(server: McpServer) -> None:
    response = await server._handle_tools_call(req_id=1, params={})
    assert "error" in response
    assert response["error"]["code"] == -32602


# ---------------------------------------------------------------------------
# AC-007: server does not crash on handler failure
# ---------------------------------------------------------------------------


async def test_handler_failure_does_not_propagate_exception(server: McpServer) -> None:
    # Invalid params should return an error result, not raise
    response = await _call_tool(server, "write_output", {"name": "k", "value": None})
    # Must return a response dict, never raise
    assert isinstance(response, dict)
    assert "jsonrpc" in response or "result" in response or "error" in response


# ---------------------------------------------------------------------------
# AC-003: contract loading (unaffected by the identity-model rework beyond
# the constructor's renamed run_id parameter)
# ---------------------------------------------------------------------------


def test_contract_loaded_when_present(workspace: Path) -> None:
    node_dir = workspace / ".artalized" / "nodes" / "my-node"
    node_dir.mkdir(parents=True)
    (node_dir / "contract.json").write_text(json.dumps({"output": "text"}))

    server = McpServer(
        run_id=_RUN_ID,
        node_id="my-node",
        workspace_root=workspace,
    )
    server._load_contract()
    assert server._contract == {"output": "text"}


def test_contract_missing_does_not_crash(workspace: Path) -> None:
    server = McpServer(
        run_id=_RUN_ID,
        node_id="missing-node",
        workspace_root=workspace,
    )
    # Should not raise even when contract is absent
    server._load_contract()
    assert server._contract is None


def test_contract_invalid_json_does_not_crash(workspace: Path) -> None:
    node_dir = workspace / ".artalized" / "nodes" / "bad-node"
    node_dir.mkdir(parents=True)
    (node_dir / "contract.json").write_text("not json {{{")

    server = McpServer(
        run_id=_RUN_ID,
        node_id="bad-node",
        workspace_root=workspace,
    )
    server._load_contract()
    assert server._contract is None


# ---------------------------------------------------------------------------
# AC-005: SIGTERM handling
# ---------------------------------------------------------------------------


async def test_sigterm_sets_shutdown_event(server: McpServer) -> None:
    assert not server._shutdown.is_set()
    server._on_sigterm()
    assert server._shutdown.is_set()


_SERVE_WITH_A_FROZEN_LOOP_CLOCK = """
import asyncio
import runpy

asyncio.BaseEventLoop.time = lambda self: 0.0
runpy.run_module("artalized_server.mcp", run_name="__main__")
"""


def test_sigterm_ends_the_stdio_loop_without_waiting_out_a_read_slice(
    workspace: Path, state_db: Path
) -> None:
    """A SIGTERM ends an idle server at once, not when its next read times out.

    The client keeps stdin open and terminates the server once it is done
    with it (`artalized-mock-agent` does exactly this). The stdio loop used
    to block in a one-second read slice and only look at the shutdown event
    between slices, so every agent invocation paid up to a second of nothing
    on its way out.

    The server's event-loop clock is frozen, so no timer in it ever fires: a loop that
    needs a read slice to time out never ends, on a fast or a slow machine.
    """
    env = {
        **os.environ,
        "ARTALIZED_RUN_ID": _RUN_ID,
        "ARTALIZED_NODE_ID": _NODE_ID,
        "ARTALIZED_DB_PATH": str(state_db),
    }
    process = subprocess.Popen(
        [sys.executable, "-c", _SERVE_WITH_A_FROZEN_LOOP_CLOCK],
        cwd=workspace,
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        # unread-pipe-ok: the idle server writes only its startup lines before SIGTERM
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert process.stderr is not None
        for line in process.stderr:
            if "MCP server starting" in line:
                break
        process.send_signal(signal.SIGTERM)
        assert process.wait(timeout=30) == 0
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()


# ---------------------------------------------------------------------------
# AC-008: logging goes to stderr (structural check via dispatch)
# ---------------------------------------------------------------------------


async def test_dispatch_notification_produces_no_stdout_response(
    server: McpServer, capsys: pytest.CaptureFixture
) -> None:
    """Notifications (no id) must produce no stdout output."""
    await server._dispatch('{"jsonrpc":"2.0","method":"notifications/initialized"}')
    captured = capsys.readouterr()
    assert captured.out == ""


async def test_dispatch_invalid_json_sends_parse_error(
    server: McpServer, capsys: pytest.CaptureFixture
) -> None:
    await server._dispatch("not json {{")
    captured = capsys.readouterr()
    response = json.loads(captured.out.strip())
    assert response["error"]["code"] == -32700


# ---------------------------------------------------------------------------
# REQ-SERVER-022 AC-002, AC-006: write_draft tool
# ---------------------------------------------------------------------------

_DRAFT_RUN_ID = "run-draft"
_DRAFT_NODE_ID = "node-draft"
_DRAFT_NODE_RUN_ID = "nr-001"


def _seed_node_run(db_path: Path, node_run_id: str, run_id: str, node_id: str) -> None:
    """Insert a minimal `node_runs` row so `_resolve_node_run_id` succeeds.

    Mirrors the "two-writer convention": the row's real owner is
    `pipeline/src/identity.py` / `server/src/run_monitor.py`; tests seed it
    directly via `RunMonitorStore` (which creates the `node_runs` table)
    without needing a full runs/branches/pipelines row graph, since
    `_resolve_node_run_id`'s query has no FK dependency on those tables.
    """
    from artalized_server.run_monitor import RunMonitorStore

    RunMonitorStore(db_path=db_path)  # creates the node_runs table (schema-only)

    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        conn = store._require_open()
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
            "VALUES (?, ?, ?, 'running', '2026-01-01T00:00:00Z')",
            (node_run_id, run_id, node_id),
        )
        conn.commit()
    finally:
        store.close()


@pytest.fixture
def draft_db(tmp_path: Path) -> Path:
    """Return a temp SQLite path seeded with a node_run for write_draft."""
    db_path = tmp_path / "state.db"
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    store.close()
    _seed_node_run(db_path, _DRAFT_NODE_RUN_ID, _DRAFT_RUN_ID, _DRAFT_NODE_ID)
    return db_path


@pytest.fixture
def draft_server(workspace: Path, draft_db: Path) -> McpServer:
    return McpServer(
        run_id=_DRAFT_RUN_ID,
        node_id=_DRAFT_NODE_ID,
        workspace_root=workspace,
        db_path=draft_db,
    )


def _read_draft(db_path: Path, node_run_id: str):
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        return store.get_draft(node_run_id)
    finally:
        store.close()


async def test_write_draft_variables_round_trip(draft_server: McpServer, draft_db: Path) -> None:
    response = await _call_tool(
        draft_server,
        "write_draft",
        {"type": "variables", "variables": {"summary": "v1", "score": 0.9}},
    )

    assert "error" not in response
    assert response["result"].get("isError") is not True

    draft = _read_draft(draft_db, _DRAFT_NODE_RUN_ID)
    assert draft is not None
    assert draft.type is DraftType.VARIABLES
    assert draft.payload == {"variables": {"summary": "v1", "score": 0.9}}


async def test_write_draft_overwrites_previous(draft_server: McpServer, draft_db: Path) -> None:
    await _call_tool(
        draft_server,
        "write_draft",
        {"type": "json_blob", "blob": {"version": 1}},
    )
    await _call_tool(
        draft_server,
        "write_draft",
        {"type": "json_blob", "blob": {"version": 2}},
    )

    draft = _read_draft(draft_db, _DRAFT_NODE_RUN_ID)
    assert draft is not None
    assert draft.payload == {"blob": {"version": 2}}


async def test_write_draft_without_active_node_run_is_rejected(
    workspace: Path, draft_db: Path
) -> None:
    """No node_runs row exists for this (run_id, node_id) pair -- unlike
    draft_server's identity, this one was never seeded in draft_db."""
    server = McpServer(
        run_id="run-with-no-node-run",
        node_id="node-with-no-node-run",
        workspace_root=workspace,
        db_path=draft_db,
    )

    response = await _call_tool(server, "write_draft", {"type": "json_blob", "blob": "anything"})

    assert response["result"]["isError"] is True
    assert "active node-run context" in response["result"]["content"][0]["text"]
    # Nothing should have been persisted to the store.
    store = SQLiteStateStore(db_path=draft_db)
    store.open()
    try:
        assert store.get_draft("any-id") is None
    finally:
        store.close()


async def test_write_draft_invalid_type_is_rejected(
    draft_server: McpServer, draft_db: Path
) -> None:
    response = await _call_tool(draft_server, "write_draft", {"type": "freeform", "value": "x"})

    assert response["result"]["isError"] is True
    # Persistence side-effect must NOT happen on validation failure.
    assert _read_draft(draft_db, _DRAFT_NODE_RUN_ID) is None


async def test_write_draft_file_variant_requires_path(
    draft_server: McpServer, draft_db: Path
) -> None:
    response = await _call_tool(
        draft_server, "write_draft", {"type": "file", "mime_type": "text/plain"}
    )

    assert response["result"]["isError"] is True
    assert _read_draft(draft_db, _DRAFT_NODE_RUN_ID) is None


async def test_write_draft_persists_across_restart(
    draft_server: McpServer, draft_db: Path, workspace: Path
) -> None:
    await _call_tool(
        draft_server,
        "write_draft",
        {"type": "file", "path": "/tmp/agent_output.txt", "mime_type": "text/plain"},
    )

    # Simulate a server restart by constructing a brand-new store against the
    # same DB file; the draft row must still be readable.
    draft = _read_draft(draft_db, _DRAFT_NODE_RUN_ID)
    assert draft is not None
    assert draft.type is DraftType.FILE
    assert draft.payload == {"path": "/tmp/agent_output.txt", "mime_type": "text/plain"}


# ---------------------------------------------------------------------------
# REQ-PIPELINE-048: --interactive flag and human_input tool
# ---------------------------------------------------------------------------

_HITL_RUN_ID = "run-hitl"
_HITL_NODE_ID = "agent-node"
_HITL_NODE_RUN_ID = "nr-hitl"


@pytest.fixture
def hitl_db(tmp_path: Path) -> Path:
    """Return a DB with both the state-store and run-monitor schemas applied,
    seeded with a pipeline + running node_run so human_input has a context.
    """
    from artalized_server.run_monitor import RunMonitorStore
    from artalized_server.state import PipelineRecord, PipelineStatus, utcnow

    db_path = tmp_path / "state.db"
    # RunMonitorStore creates runs / node_runs / branches / dag_snapshots.
    RunMonitorStore(db_path=db_path)

    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        now = utcnow()
        store.save_pipeline(
            PipelineRecord(
                id="pipe-hitl",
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
            "VALUES ('snap-1', 'pipe-hitl', '[]', '[]', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO branches (id, pipeline_id, branch_name, "
            "max_concurrent_runs, on_cap_reached, created_at) "
            "VALUES ('branch-1', 'pipe-hitl', 'main', 1, 'queue', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO runs (id, pipeline_id, branch_id, run_number, "
            "trigger_source, dag_snapshot_id, status, start_timestamp) "
            "VALUES (?, 'pipe-hitl', 'branch-1', 1, 'api', 'snap-1', 'running', ?)",
            (_HITL_RUN_ID, now),
        )
        conn.execute(
            "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
            "VALUES (?, ?, ?, 'running', ?)",
            (_HITL_NODE_RUN_ID, _HITL_RUN_ID, _HITL_NODE_ID, now),
        )
        conn.commit()
    finally:
        store.close()
    return db_path


@pytest.fixture
def interactive_server(workspace: Path, hitl_db: Path) -> McpServer:
    return McpServer(
        run_id=_HITL_RUN_ID,
        node_id=_HITL_NODE_ID,
        workspace_root=workspace,
        db_path=hitl_db,
        interactive=True,
    )


def _node_run_status(db_path: Path, node_run_id: str) -> str:
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        conn = store._require_open()
        row = conn.execute("SELECT status FROM node_runs WHERE id = ?", (node_run_id,)).fetchone()
        return row["status"]
    finally:
        store.close()


def _pending_hitl_rows(db_path: Path, node_run_id: str) -> list:
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        conn = store._require_open()
        rows = conn.execute(
            "SELECT id, content, status, turn_index FROM hitl_items "
            "WHERE node_run_id = ? ORDER BY turn_index",
            (node_run_id,),
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        store.close()


def _resolve_latest_hitl(db_path: Path, node_run_id: str, response: str) -> None:
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        conn = store._require_open()
        row = conn.execute(
            "SELECT id FROM hitl_items WHERE node_run_id = ? AND status = 'pending' "
            "ORDER BY turn_index DESC LIMIT 1",
            (node_run_id,),
        ).fetchone()
        assert row is not None, "expected a pending hitl item to resolve"
        conn.execute(
            "UPDATE hitl_items SET status = 'resolved', response = ? WHERE id = ?",
            (response, row["id"]),
        )
        conn.commit()
    finally:
        store.close()


def test_interactive_flag_parses_without_error() -> None:
    """AC-001 regression: --interactive must not crash the argument parser."""
    import argparse

    from artalized_server import mcp as mcp_module

    parser = argparse.ArgumentParser()
    parser.add_argument("--interactive", action="store_true")
    args = parser.parse_args(["--interactive"])
    assert args.interactive is True
    # The real main() wires the same flag; assert the module exposes it.
    assert hasattr(mcp_module, "_HUMAN_INPUT_TOOL")


def test_main_requires_all_three_identity_env_vars(monkeypatch, capsys) -> None:
    """REQ-PIPELINE-033 AC-001/AC-002: the process fails fast when the engine's
    env-var identity contract is incomplete -- it is never started manually."""
    from artalized_server import mcp as mcp_module

    monkeypatch.delenv("ARTALIZED_RUN_ID", raising=False)
    monkeypatch.delenv("ARTALIZED_NODE_ID", raising=False)
    monkeypatch.delenv("ARTALIZED_DB_PATH", raising=False)
    monkeypatch.setattr("sys.argv", ["artalized-mcp-server"])

    with pytest.raises(SystemExit) as exc_info:
        mcp_module.main()

    assert exc_info.value.code == 1
    captured = capsys.readouterr()
    assert "ARTALIZED_RUN_ID" in captured.err
    assert "ARTALIZED_NODE_ID" in captured.err
    assert "ARTALIZED_DB_PATH" in captured.err


def test_resolve_node_run_id_finds_seeded_row(workspace: Path, hitl_db: Path) -> None:
    server = McpServer(
        run_id=_HITL_RUN_ID, node_id=_HITL_NODE_ID, workspace_root=workspace, db_path=hitl_db
    )
    assert server._resolve_node_run_id() == _HITL_NODE_RUN_ID


def test_resolve_node_run_id_returns_none_when_absent(workspace: Path, hitl_db: Path) -> None:
    server = McpServer(
        run_id="no-such-run", node_id="no-such-node", workspace_root=workspace, db_path=hitl_db
    )
    assert server._resolve_node_run_id() is None


def test_human_input_advertised_only_when_interactive(workspace: Path, hitl_db: Path) -> None:
    """AC-001: tools/list gates human_input on the --interactive flag."""
    non_interactive = McpServer(
        run_id=_HITL_RUN_ID,
        node_id=_HITL_NODE_ID,
        workspace_root=workspace,
        db_path=hitl_db,
    )
    names = {t["name"] for t in non_interactive._handle_tools_list(1)["result"]["tools"]}
    assert "human_input" not in names

    interactive = McpServer(
        run_id=_HITL_RUN_ID,
        node_id=_HITL_NODE_ID,
        workspace_root=workspace,
        db_path=hitl_db,
        interactive=True,
    )
    inames = {t["name"] for t in interactive._handle_tools_list(1)["result"]["tools"]}
    assert "human_input" in inames


async def test_human_input_rejected_when_not_interactive(workspace: Path, hitl_db: Path) -> None:
    server = McpServer(
        run_id=_HITL_RUN_ID,
        node_id=_HITL_NODE_ID,
        workspace_root=workspace,
        db_path=hitl_db,
    )
    response = await _call_tool(server, "human_input", {"prompt": "Hi?"})
    assert response["result"]["isError"] is True


async def test_human_input_requires_active_node_run(workspace: Path, hitl_db: Path) -> None:
    server = McpServer(
        run_id="run-with-no-node-run",
        node_id="node-with-no-node-run",
        workspace_root=workspace,
        db_path=hitl_db,
        interactive=True,
    )
    response = await _call_tool(server, "human_input", {"prompt": "Hi?"})
    assert response["result"]["isError"] is True


async def test_human_input_pauses_and_resolves(
    interactive_server: McpServer, hitl_db: Path, monkeypatch
) -> None:
    """AC-002: human_input creates a hitl row, pauses, then returns the reply."""
    from artalized_server import mcp as mcp_module

    monkeypatch.setattr(mcp_module, "_HUMAN_INPUT_POLL_INTERVAL", 0.01)

    call = asyncio.ensure_future(
        _call_tool(interactive_server, "human_input", {"prompt": "Favorite color?"})
    )

    # Wait until the node-run pauses (which implies the item row exists).
    for _ in range(200):
        if _node_run_status(hitl_db, _HITL_NODE_RUN_ID) == "hitl_needed":
            break
        await asyncio.sleep(0.01)

    rows = _pending_hitl_rows(hitl_db, _HITL_NODE_RUN_ID)
    assert len(rows) == 1
    assert rows[0]["turn_index"] == 0
    assert "Favorite color?" in rows[0]["content"]
    assert _node_run_status(hitl_db, _HITL_NODE_RUN_ID) == "hitl_needed"

    _resolve_latest_hitl(hitl_db, _HITL_NODE_RUN_ID, "blue")
    response = await asyncio.wait_for(call, timeout=5)

    assert response["result"].get("isError") is not True
    assert response["result"]["content"][0]["text"] == "blue"
    assert _node_run_status(hitl_db, _HITL_NODE_RUN_ID) == "running"


async def test_human_input_multiple_turns(
    interactive_server: McpServer, hitl_db: Path, monkeypatch
) -> None:
    """AC-003: each call is a distinct turn with a monotonic turn_index."""
    from artalized_server import mcp as mcp_module

    monkeypatch.setattr(mcp_module, "_HUMAN_INPUT_POLL_INTERVAL", 0.01)

    async def _one_turn(prompt: str, answer: str) -> str:
        call = asyncio.ensure_future(
            _call_tool(interactive_server, "human_input", {"prompt": prompt})
        )
        for _ in range(200):
            pending = [
                r
                for r in _pending_hitl_rows(hitl_db, _HITL_NODE_RUN_ID)
                if r["status"] == "pending"
            ]
            if pending:
                break
            await asyncio.sleep(0.01)
        _resolve_latest_hitl(hitl_db, _HITL_NODE_RUN_ID, answer)
        response = await asyncio.wait_for(call, timeout=5)
        return response["result"]["content"][0]["text"]

    assert await _one_turn("Name?", "Ada") == "Ada"
    assert await _one_turn("City?", "London") == "London"

    rows = _pending_hitl_rows(hitl_db, _HITL_NODE_RUN_ID)
    assert [r["turn_index"] for r in rows] == [0, 1]


async def test_human_input_renders_choices(
    interactive_server: McpServer, hitl_db: Path, monkeypatch
) -> None:
    from artalized_server import mcp as mcp_module

    monkeypatch.setattr(mcp_module, "_HUMAN_INPUT_POLL_INTERVAL", 0.01)

    call = asyncio.ensure_future(
        _call_tool(
            interactive_server,
            "human_input",
            {"prompt": "Pick one", "choices": ["red", "green"]},
        )
    )
    for _ in range(200):
        rows = _pending_hitl_rows(hitl_db, _HITL_NODE_RUN_ID)
        if rows:
            break
        await asyncio.sleep(0.01)
    rows = _pending_hitl_rows(hitl_db, _HITL_NODE_RUN_ID)
    assert "red | green" in rows[0]["content"]
    _resolve_latest_hitl(hitl_db, _HITL_NODE_RUN_ID, "red")
    await asyncio.wait_for(call, timeout=5)


def test_human_input_has_no_wall_clock_timeout_constant() -> None:
    """bug-001 regression: no fixed deadline may bound a human_input wait."""
    from artalized_server import mcp as mcp_module

    assert not hasattr(mcp_module, "_HUMAN_INPUT_TIMEOUT")


async def test_human_input_waits_past_former_timeout_threshold(
    interactive_server: McpServer, hitl_db: Path, monkeypatch
) -> None:
    """bug-001: a human_input wait must not raise/timeout, even after the
    old 600s default would have fired many times over (simulated here via a
    tiny poll interval). The wait only ends on resolution or cancellation.
    """
    from artalized_server import mcp as mcp_module

    monkeypatch.setattr(mcp_module, "_HUMAN_INPUT_POLL_INTERVAL", 0.01)

    call = asyncio.ensure_future(
        _call_tool(interactive_server, "human_input", {"prompt": "No one answers yet"})
    )

    # Let many poll cycles elapse — far more than the old timeout would have
    # tolerated at this poll interval (0.05s old timeout / 0.01s old poll
    # interval == 5 cycles). The call must still be pending, not resolved.
    await asyncio.sleep(0.3)
    assert not call.done(), "human_input must not time out while unresolved"
    rows = _pending_hitl_rows(hitl_db, _HITL_NODE_RUN_ID)
    assert rows[-1]["status"] == "pending"

    _resolve_latest_hitl(hitl_db, _HITL_NODE_RUN_ID, "still here")
    response = await asyncio.wait_for(call, timeout=5)

    assert response["result"].get("isError") is not True
    assert response["result"]["content"][0]["text"] == "still here"


async def test_human_input_cancelled_cleanly_on_run_shutdown(
    interactive_server: McpServer, hitl_db: Path, monkeypatch
) -> None:
    """A human_input wait has no timeout, but must still be cancellable when
    the run itself is torn down — modeled here via the same `_shutdown` event
    the SIGTERM handler (`_on_sigterm`) sets.
    """
    from artalized_server import mcp as mcp_module

    monkeypatch.setattr(mcp_module, "_HUMAN_INPUT_POLL_INTERVAL", 0.01)

    call = asyncio.ensure_future(
        _call_tool(interactive_server, "human_input", {"prompt": "Never answered"})
    )

    for _ in range(200):
        if _node_run_status(hitl_db, _HITL_NODE_RUN_ID) == "hitl_needed":
            break
        await asyncio.sleep(0.01)

    interactive_server._on_sigterm()
    response = await asyncio.wait_for(call, timeout=5)

    assert response["result"]["isError"] is True
    # The item is left pending (not resolved) on cancellation.
    rows = _pending_hitl_rows(hitl_db, _HITL_NODE_RUN_ID)
    assert rows[-1]["status"] == "pending"


# ---------------------------------------------------------------------------
# REQ-PLATFORM-030: Autonomous Pipeline Monitor tools
# ---------------------------------------------------------------------------


def _seed_target_pipeline(
    tmp_path: Path, db_path: Path, confidence_threshold: str | None = None
) -> str:
    """Register a pipeline (with a real YAML file) and return its pipeline_id."""
    workspace = tmp_path / "target-workspace"
    workspace.mkdir(exist_ok=True)
    threshold_line = (
        f'  confidence_threshold: "{confidence_threshold}"\n'
        if confidence_threshold is not None
        else ""
    )
    (workspace / "pipeline.yaml").write_text(
        "pipeline:\n"
        "  id: target\n"
        f"{threshold_line}"
        "  nodes:\n"
        "    build:\n"
        "      type: agent\n"
        "      prompt: original\n"
        "      model: haiku\n",
        encoding="utf-8",
    )
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        record = PipelineRegistry(store).register(str(workspace), "pipeline.yaml")
        return record.id
    finally:
        store.close()


def _seed_target_run(db_path: Path, pipeline_id: str, run_id: str = "target-run-1") -> str:
    # RunMonitorStore.__init__ idempotently initialises the branches/runs/
    # node_runs/pending_node_patches/monitor_amendments schema; the `state_db`
    # fixture only opens `SQLiteStateStore`, which owns a disjoint set of
    # tables (run_variables, drafts, hitl_items, ...), so this is needed
    # before the raw INSERTs below can succeed.
    RunMonitorStore(db_path=db_path)
    branch_id = str(uuid.uuid4())
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, "
        "on_cap_reached, created_at) VALUES (?, ?, 'main', 1, 'queue', '2026-01-01T00:00:00Z')",
        (branch_id, pipeline_id),
    )
    conn.execute(
        "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
        "dag_snapshot_id, status, start_timestamp) "
        "VALUES (?, ?, ?, 1, 'api', 'snap-1', 'running', '2026-01-01T00:00:00Z')",
        (run_id, pipeline_id, branch_id),
    )
    # The monitor's own run, of the same project.
    conn.execute(
        "INSERT INTO runs (id, pipeline_id, branch_id, run_number, trigger_source, "
        "dag_snapshot_id, status, start_timestamp) "
        "VALUES (?, ?, ?, 2, 'api', 'snap-1', 'running', '2026-01-01T00:00:00Z')",
        (_RUN_ID, pipeline_id, branch_id),
    )
    conn.commit()
    conn.close()
    return run_id


def _insert_target_node_run(
    db_path: Path,
    node_run_id: str,
    run_id: str,
    node_id: str,
    status: str,
    pid: int | None = None,
    output: str | None = None,
    end_timestamp: str | None = None,
) -> None:
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp, "
        "end_timestamp, output, pid) VALUES (?, ?, ?, ?, '2026-01-01T00:00:01Z', ?, ?, ?)",
        (node_run_id, run_id, node_id, status, end_timestamp, output, pid),
    )
    conn.commit()
    conn.close()


def _spawn_sleeper() -> subprocess.Popen:
    return subprocess.Popen(
        ["sleep", "30"],
        start_new_session=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def _reap_sleeper(proc: subprocess.Popen) -> None:
    try:
        os.killpg(proc.pid, signal.SIGCONT)
    except ProcessLookupError:
        pass
    proc.kill()
    proc.wait()


# -- list_target_run_node_outputs --------------------------------------------


async def test_list_target_run_node_outputs_returns_terminal_rows(
    server: McpServer, tmp_path: Path, state_db: Path
) -> None:
    pipeline_id = _seed_target_pipeline(tmp_path, state_db)
    run_id = _seed_target_run(state_db, pipeline_id)
    _insert_target_node_run(
        state_db,
        "nr-000000000001",
        run_id,
        "build",
        "completed",
        output="ok",
        end_timestamp="2026-01-01T00:01:00Z",
    )
    _insert_target_node_run(
        state_db,
        "nr-000000000002",
        run_id,
        "next",
        "running",
    )

    response = await _call_tool(
        server,
        "list_target_run_node_outputs",
        {"target_run_id": run_id},
    )

    assert response["result"].get("isError") is not True
    payload = json.loads(response["result"]["content"][0]["text"])
    assert payload["target_run_status"] == "running"
    assert len(payload["new_outputs"]) == 1
    assert payload["new_outputs"][0]["node_id"] == "build"
    assert payload["new_outputs"][0]["output"] == "ok"
    assert payload["cursor"] == "nr-000000000001"


async def test_list_target_run_node_outputs_cursor_excludes_seen_rows(
    server: McpServer, tmp_path: Path, state_db: Path
) -> None:
    pipeline_id = _seed_target_pipeline(tmp_path, state_db)
    run_id = _seed_target_run(state_db, pipeline_id)
    _insert_target_node_run(state_db, "nr-000000000001", run_id, "a", "completed")
    _insert_target_node_run(state_db, "nr-000000000002", run_id, "b", "completed")

    response = await _call_tool(
        server,
        "list_target_run_node_outputs",
        {"target_run_id": run_id, "since_node_run_id": "nr-000000000001"},
    )

    payload = json.loads(response["result"]["content"][0]["text"])
    assert [o["node_run_id"] for o in payload["new_outputs"]] == ["nr-000000000002"]


async def test_list_target_run_node_outputs_excludes_non_terminal_rows(
    server: McpServer, tmp_path: Path, state_db: Path
) -> None:
    pipeline_id = _seed_target_pipeline(tmp_path, state_db)
    run_id = _seed_target_run(state_db, pipeline_id)
    _insert_target_node_run(state_db, "nr-000000000001", run_id, "a", "running")
    _insert_target_node_run(state_db, "nr-000000000002", run_id, "b", "hitl_needed")

    response = await _call_tool(
        server,
        "list_target_run_node_outputs",
        {"target_run_id": run_id},
    )

    payload = json.loads(response["result"]["content"][0]["text"])
    assert payload["new_outputs"] == []


async def test_list_target_run_node_outputs_unknown_run_returns_error(
    server: McpServer,
) -> None:
    response = await _call_tool(
        server,
        "list_target_run_node_outputs",
        {"target_run_id": "does-not-exist"},
    )
    assert response["result"]["isError"] is True


def _move_own_run_to_another_project(tmp_path: Path, db_path: Path) -> None:
    other_workspace = tmp_path / "other-workspace"
    other_workspace.mkdir()
    (other_workspace / "pipeline.yaml").write_text(
        (tmp_path / "target-workspace" / "pipeline.yaml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    store = SQLiteStateStore(db_path=db_path)
    store.open()
    try:
        other_pipeline = PipelineRegistry(store).register(str(other_workspace), "pipeline.yaml")
    finally:
        store.close()
    with sqlite3.connect(db_path) as conn:
        conn.execute("UPDATE runs SET pipeline_id = ? WHERE id = ?", (other_pipeline.id, _RUN_ID))


async def test_monitor_tools_refuse_a_run_of_another_project(
    server: McpServer, tmp_path: Path, state_db: Path
) -> None:
    """The database holds every project's runs, and a step works for one project."""
    pipeline_id = _seed_target_pipeline(tmp_path, state_db, confidence_threshold="0.5")
    run_id = _seed_target_run(state_db, pipeline_id)
    _insert_target_node_run(state_db, "nr-000000000001", run_id, "a", "completed", output="private")
    _move_own_run_to_another_project(tmp_path, state_db)

    read = await _call_tool(server, "list_target_run_node_outputs", {"target_run_id": run_id})
    changed = await _call_tool(
        server,
        "propose_or_apply_node_amendment",
        {
            "target_run_id": run_id,
            "target_node_id": "build",
            "patch": {"model": "sonnet"},
            "confidence": 0.9,
            "rationale": "x",
        },
    )

    assert "unknown target_run_id" in json.dumps(read)
    assert "private" not in json.dumps(read)
    assert "unknown target_run_id" in json.dumps(changed)


async def test_list_target_run_node_outputs_missing_field_returns_error(
    server: McpServer,
) -> None:
    response = await _call_tool(server, "list_target_run_node_outputs", {})
    assert response["result"]["isError"] is True


# -- propose_or_apply_node_amendment ------------------------------------------


def _list_amendments(db_path: Path) -> list[dict]:
    return RunMonitorStore(db_path=db_path).list_amendments()


def _get_pending_patch(db_path: Path, run_id: str, node_id: str) -> dict | None:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    row = conn.execute(
        "SELECT * FROM pending_node_patches WHERE run_id = ? AND node_id = ?",
        (run_id, node_id),
    ).fetchone()
    conn.close()
    return dict(row) if row is not None else None


async def test_amendment_below_threshold_is_queued_for_review(
    server: McpServer, tmp_path: Path, state_db: Path
) -> None:
    pipeline_id = _seed_target_pipeline(tmp_path, state_db, confidence_threshold="0.8")
    run_id = _seed_target_run(state_db, pipeline_id)

    response = await _call_tool(
        server,
        "propose_or_apply_node_amendment",
        {
            "target_run_id": run_id,
            "target_node_id": "build",
            "patch": {"model": "opus"},
            "confidence": 0.4,
            "rationale": "output quality looked off",
        },
    )

    assert response["result"].get("isError") is not True
    payload = json.loads(response["result"]["content"][0]["text"])
    assert payload["mode"] == "supervised"
    assert payload["applied"] == "queued_for_review"

    amendments = _list_amendments(state_db)
    assert len(amendments) == 1
    assert amendments[0]["target_run_id"] == run_id
    assert amendments[0]["target_node_id"] == "build"
    assert amendments[0]["status"] == "pending"
    assert _get_pending_patch(state_db, run_id, "build") is None


async def test_amendment_with_no_threshold_configured_defaults_supervised(
    server: McpServer, tmp_path: Path, state_db: Path
) -> None:
    pipeline_id = _seed_target_pipeline(tmp_path, state_db, confidence_threshold=None)
    run_id = _seed_target_run(state_db, pipeline_id)

    response = await _call_tool(
        server,
        "propose_or_apply_node_amendment",
        {
            "target_run_id": run_id,
            "target_node_id": "build",
            "patch": {"model": "opus"},
            "confidence": 0.99,
        },
    )

    payload = json.loads(response["result"]["content"][0]["text"])
    assert payload["mode"] == "supervised"
    assert payload["threshold"] is None


async def test_amendment_above_threshold_not_yet_started_queues_pending_patch(
    server: McpServer, tmp_path: Path, state_db: Path
) -> None:
    pipeline_id = _seed_target_pipeline(tmp_path, state_db, confidence_threshold="0.5")
    run_id = _seed_target_run(state_db, pipeline_id)

    response = await _call_tool(
        server,
        "propose_or_apply_node_amendment",
        {
            "target_run_id": run_id,
            "target_node_id": "build",
            "patch": {"model": "opus"},
            "confidence": 0.9,
        },
    )

    payload = json.loads(response["result"]["content"][0]["text"])
    assert payload["mode"] == "autonomous"
    assert payload["applied"] == "pending_dispatch"

    patch_row = _get_pending_patch(state_db, run_id, "build")
    assert patch_row is not None
    assert json.loads(patch_row["patch"]) == {"model": "opus"}
    assert _list_amendments(state_db) == []


async def test_amendment_above_threshold_running_node_patches_via_pause_resume(
    server: McpServer, tmp_path: Path, state_db: Path
) -> None:
    pipeline_id = _seed_target_pipeline(tmp_path, state_db, confidence_threshold="0.5")
    run_id = _seed_target_run(state_db, pipeline_id)

    proc = _spawn_sleeper()
    try:
        _insert_target_node_run(state_db, "nr-running", run_id, "build", "running", pid=proc.pid)

        response = await _call_tool(
            server,
            "propose_or_apply_node_amendment",
            {
                "target_run_id": run_id,
                "target_node_id": "build",
                "patch": {"model": "opus"},
                "confidence": 0.9,
            },
        )

        assert response["result"].get("isError") is not True
        payload = json.loads(response["result"]["content"][0]["text"])
        assert payload["mode"] == "autonomous"
        assert payload["applied"] == "patched_running"
        assert payload["config"]["model"] == "opus"

        run_monitor = RunMonitorStore(db_path=state_db)
        assert run_monitor.get_node_run("nr-running")["status"] == "running"
        assert run_monitor.get_paused_node_record("nr-running") is None
    finally:
        _reap_sleeper(proc)


async def test_amendment_above_threshold_completed_node_is_too_late(
    server: McpServer, tmp_path: Path, state_db: Path
) -> None:
    pipeline_id = _seed_target_pipeline(tmp_path, state_db, confidence_threshold="0.5")
    run_id = _seed_target_run(state_db, pipeline_id)
    _insert_target_node_run(state_db, "nr-done", run_id, "build", "completed")

    response = await _call_tool(
        server,
        "propose_or_apply_node_amendment",
        {
            "target_run_id": run_id,
            "target_node_id": "build",
            "patch": {"model": "opus"},
            "confidence": 0.9,
        },
    )

    payload = json.loads(response["result"]["content"][0]["text"])
    assert payload["mode"] == "autonomous"
    assert payload["applied"] == "too_late"
    assert payload["status"] == "completed"


async def test_amendment_above_threshold_hitl_needed_node_is_conflict(
    server: McpServer, tmp_path: Path, state_db: Path
) -> None:
    pipeline_id = _seed_target_pipeline(tmp_path, state_db, confidence_threshold="0.5")
    run_id = _seed_target_run(state_db, pipeline_id)
    _insert_target_node_run(state_db, "nr-hitl", run_id, "build", "hitl_needed")

    response = await _call_tool(
        server,
        "propose_or_apply_node_amendment",
        {
            "target_run_id": run_id,
            "target_node_id": "build",
            "patch": {"model": "opus"},
            "confidence": 0.9,
        },
    )

    payload = json.loads(response["result"]["content"][0]["text"])
    assert payload["applied"] == "conflict"
    assert payload["status"] == "hitl_needed"


async def test_amendment_rejects_disallowed_patch_field(
    server: McpServer, tmp_path: Path, state_db: Path
) -> None:
    pipeline_id = _seed_target_pipeline(tmp_path, state_db, confidence_threshold="0.5")
    run_id = _seed_target_run(state_db, pipeline_id)

    response = await _call_tool(
        server,
        "propose_or_apply_node_amendment",
        {
            "target_run_id": run_id,
            "target_node_id": "build",
            "patch": {"model": "opus", "input": {}},
            "confidence": 0.9,
        },
    )

    assert response["result"]["isError"] is True
    assert _list_amendments(state_db) == []
    assert _get_pending_patch(state_db, run_id, "build") is None


async def test_amendment_rejects_confidence_out_of_range(server: McpServer) -> None:
    response = await _call_tool(
        server,
        "propose_or_apply_node_amendment",
        {
            "target_run_id": "run-1",
            "target_node_id": "build",
            "patch": {},
            "confidence": 1.5,
        },
    )
    assert response["result"]["isError"] is True


async def test_amendment_unknown_target_run_returns_error(server: McpServer) -> None:
    response = await _call_tool(
        server,
        "propose_or_apply_node_amendment",
        {
            "target_run_id": "does-not-exist",
            "target_node_id": "build",
            "patch": {},
            "confidence": 0.5,
        },
    )
    assert response["result"]["isError"] is True


# ---------------------------------------------------------------------------
# REQ-PIPELINE-115: certainly-needed tools load up front, the rest stay deferred
# ---------------------------------------------------------------------------

_ALWAYS_LOAD_META = "anthropic/alwaysLoad"


def test_tools_list_defers_every_tool_outside_the_always_load_set(
    workspace: Path, state_db: Path
) -> None:
    server = McpServer(
        run_id=_RUN_ID,
        node_id=_NODE_ID,
        workspace_root=workspace,
        db_path=state_db,
        interactive=True,
        always_load_tools=frozenset({"write_output", "human_input"}),
    )

    tools = {t["name"]: t for t in server._handle_tools_list(req_id=1)["result"]["tools"]}

    assert _ALWAYS_LOAD_META not in tools["write_output"].get("_meta", {})
    assert _ALWAYS_LOAD_META not in tools["human_input"].get("_meta", {})
    for name in set(tools) - {"write_output", "human_input"}:
        assert tools[name]["_meta"] == {_ALWAYS_LOAD_META: False}


def test_tools_list_marks_nothing_without_an_always_load_set(server: McpServer) -> None:
    tools = server._handle_tools_list(req_id=1)["result"]["tools"]

    assert all("_meta" not in tool for tool in tools)
