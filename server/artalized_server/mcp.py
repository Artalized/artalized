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

import argparse
import asyncio
import json
import os
import signal
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

from artalized_pipeline.config_root import bind_from_environment, config_root
from artalized_pipeline.gate_recommendation import check_recommended
from artalized_pipeline.state import infer_variable_type, write_node_outputs
from artalized_pipeline.step_writable_file import write_below

from . import debug_patch
from .confidence import resolve_target_confidence_threshold
from .patch_guard import disallowed_patch_fields
from .run_monitor import RunMonitorStore
from .state import Draft, DraftValidationError
from .store import DEFAULT_DB_PATH, SQLiteStateStore, VariableSizeError
from .workspace_config import EXPECTED_ARTALIZED_VERSION

_PROTOCOL_VERSION = "2024-11-05"
_SERVER_NAME = "artalized-mcp-server"
# Read from the installed artalized-server distribution's own metadata (via
# workspace_config, which already derives it) rather than a second hand-typed
# literal that scripts/release.py::bump_all never touches.
_SERVER_VERSION = EXPECTED_ARTALIZED_VERSION

# Mirror the interactive script-node dialog poll interval
# (pipeline/artalized_pipeline/runner.py: _DIALOG_ITEM_POLL_INTERVAL) without
# importing the pipeline package — the server must stay independent. There is
# deliberately no wall-clock timeout constant here (bug-001): a genuine
# human_input wait is unbounded by design (PRD "Human-in-the-Loop by Design")
# and must only end via resolution or explicit run cancellation, never an
# elapsed-time deadline.
_HUMAN_INPUT_POLL_INTERVAL: float = 2.0

# Node-run lifecycle states touched by the human_input dialog. String literals
# (matching server/artalized_server/api.py) keep the server independent of the pipeline
# package's NodeRunStatus enum.
_NODE_RUN_RUNNING = "running"
_NODE_RUN_HITL_NEEDED = "hitl_needed"

_TOOLS: list[dict] = [
    {
        "name": "write_output",
        "description": (
            "Persist a named output value for the current node run. Values are "
            "validated against the node's declared output schema once, at node "
            "exit -- not on this call (REQ-PIPELINE-033 AC-004). A value for a "
            "list/object/number/boolean output may be sent natively or as its "
            "JSON-string encoding; a JSON-string that decodes to the declared "
            "type is accepted at node exit and stored as the native value, while "
            "string/enum outputs are stored literally. A deliberate v1 "
            "restriction: an explicit JSON null 'value' is rejected identically "
            "to omitting 'value' entirely -- there is no way to persist a "
            "literal null. To skip an optional output, declare it "
            "'required: false' in the schema and simply do not call "
            "write_output for that key, rather than writing null. A node with "
            "several outputs should write them all in ONE call by passing an "
            "'outputs' object map ({key: value, ...}) instead of 'name'/'value'; "
            "the batch is all-or-nothing and each key is stored exactly as a "
            "single call would store it. 'outputs' and 'name'/'value' are "
            "mutually exclusive."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {
                    "type": "string",
                    "description": "Declared output key to write.",
                },
                "value": {
                    "description": (
                        "Output value. Any JSON type (string, number, boolean, "
                        "object, or list) matching the node's declared schema. "
                        "Must not be null -- null is not a supported output value."
                    ),
                },
                "outputs": {
                    "type": "object",
                    "description": (
                        "Batched form: a map of declared output key to value, "
                        "written in one call. Mutually exclusive with "
                        "'name'/'value'; no value may be null."
                    ),
                },
            },
            # No top-level `oneOf`: the claude CLI drops a tool with a root
            # combinator when its schema normalisation is off for the session,
            # leaving the node unable to call write_output. The 'outputs' versus
            # 'name'/'value' exclusivity is enforced in `_tool_write_output`.
            "required": [],
        },
    },
    {
        "name": "read_input",
        "description": "Read a pre-resolved input value for the current node run.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {
                    "type": "string",
                    "description": "Declared input parameter name to read.",
                }
            },
            "required": ["name"],
        },
    },
    {
        "name": "signal_confidence",
        "description": "Record a confidence score for the current node execution.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "score": {
                    "type": "number",
                    "description": "Confidence score between 0.0 and 1.0.",
                    "minimum": 0.0,
                    "maximum": 1.0,
                },
                "reasoning": {
                    "type": "string",
                    "description": "Optional explanation for the confidence score.",
                },
            },
            "required": ["score"],
        },
    },
    {
        "name": "write_feedback_item",
        "description": (
            "Record an incident in the pipeline incident store. Incidents are "
            "deduplicated per run: a repeat identical message for the same "
            "node increments the existing incident's occurrence count instead "
            "of creating a new record."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "message": {
                    "type": "string",
                    "description": "Incident description (stored as the failure reason).",
                },
                "severity": {
                    "type": "string",
                    "description": "Severity level: 'info', 'warning', or 'error'.",
                    "enum": ["info", "warning", "error"],
                },
                "suggested_fix": {
                    "type": "string",
                    "description": "Optional free-text suggested persistent fix.",
                },
            },
            "required": ["message"],
        },
    },
    {
        "name": "write_draft",
        "description": (
            "Publish or update the HITL draft artifact for the current node run. "
            "The draft is a discriminated union: 'variables' (key/value snapshot), "
            "'file' (path + optional MIME type), or 'json_blob' (opaque JSON)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "type": {
                    "type": "string",
                    "description": "Draft variant discriminator.",
                    "enum": ["variables", "file", "json_blob"],
                },
                "variables": {
                    "type": "object",
                    "description": "Variant 'variables': string-keyed snapshot.",
                },
                "path": {
                    "type": "string",
                    "description": "Variant 'file': workspace-relative or absolute path.",
                },
                "mime_type": {
                    "type": "string",
                    "description": "Variant 'file': optional MIME type (RFC 2046).",
                },
                "blob": {
                    "description": "Variant 'json_blob': any JSON value, including null.",
                },
            },
            "required": ["type"],
        },
    },
    {
        "name": "list_target_run_node_outputs",
        "description": (
            "Autonomous Pipeline Monitor (REQ-PLATFORM-030): read completed node "
            "outputs for a target pipeline run from the SQLite state store, "
            "without polling the target pipeline's process or API directly. "
            "Returns node runs that reached a terminal status (completed/failed) "
            "after 'since_node_run_id', plus the target run's own current "
            "status so a caller can detect when the target run has finished."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "target_run_id": {
                    "type": "string",
                    "description": "The `runs.id` of the target pipeline run to observe.",
                },
                "since_node_run_id": {
                    "type": "string",
                    "description": (
                        "Optional cursor: only node runs that completed after this "
                        "one (by UUIDv7 ordering) are returned. Omit on the first call."
                    ),
                },
            },
            "required": ["target_run_id"],
        },
    },
    {
        "name": "propose_or_apply_node_amendment",
        "description": (
            "Autonomous Pipeline Monitor (REQ-PLATFORM-030): propose a config "
            "change (prompt text and/or model selection only -- never DAG "
            "structure) for a node in a target pipeline run. Routes "
            "automatically by comparing 'confidence' against the target "
            "pipeline's own confidence_threshold: below threshold, the "
            "amendment is queued for human review (supervised mode) and NOT "
            "applied; at or above threshold, the patch is applied immediately "
            "-- to the node's queued config if it has not started yet, or via "
            "pause/patch/resume (REQ-PIPELINE-073) if it is currently running. "
            "A node that has already finished, or is mid-pause for an unrelated "
            "reason, is reported back rather than patched."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "target_run_id": {
                    "type": "string",
                    "description": "The `runs.id` of the target pipeline run.",
                },
                "target_node_id": {
                    "type": "string",
                    "description": "The target node's storage key (short id or uuid).",
                },
                "patch": {
                    "type": "object",
                    "description": (
                        "Config fields to change. Only 'model' and "
                        "'additional_context' are accepted; any other key is "
                        "rejected outright."
                    ),
                },
                "confidence": {
                    "type": "number",
                    "description": "The monitor's own confidence in this proposal, 0.0-1.0.",
                    "minimum": 0.0,
                    "maximum": 1.0,
                },
                "rationale": {
                    "type": "string",
                    "description": "Free-text explanation of what was observed and why.",
                },
            },
            "required": ["target_run_id", "target_node_id", "patch", "confidence"],
        },
    },
]

# Engine-shipped interactive dialogue tool (REQ-PIPELINE-048). Advertised in
# tools/list only when the server runs with --interactive; kept out of _TOOLS
# so non-interactive behavior is unchanged.
_HUMAN_INPUT_TOOL: dict = {
    "name": "human_input",
    "description": (
        "Ask the human operator a question and wait for their reply. The call "
        "blocks until a human responds, then returns their response as the "
        "tool result. May be called multiple times in a run to hold a "
        "multi-turn dialogue."
    ),
    "inputSchema": {
        "type": "object",
        "properties": {
            "prompt": {
                "type": "string",
                "description": "Question or prompt to present to the human.",
            },
            "type": {
                "type": "string",
                "description": "Expected response kind, e.g. 'text'.",
            },
            "choices": {
                "type": "array",
                "items": {"type": "string"},
                "description": "Optional fixed choices to present to the human.",
            },
            "recommended": {
                "type": "string",
                "description": (
                    "Optional answer you recommend. When 'choices' is given it must be "
                    "one of them, otherwise it is dropped."
                ),
            },
            "recommended_reason": {
                "type": "string",
                "description": "Optional one-line reason for the recommended answer.",
            },
        },
        "required": ["prompt"],
    },
}


# `_meta` key the claude CLI reads to exempt one tool from a server-level
# `alwaysLoad` (REQ-PIPELINE-115).
_ALWAYS_LOAD_META_KEY = "anthropic/alwaysLoad"

# Env var carrying the comma-separated certainly-needed tool names; set by the
# engine's `build_mcp_config` (`ALWAYS_LOAD_TOOLS_ENV_VAR`).
_ALWAYS_LOAD_TOOLS_ENV_VAR = "ARTALIZED_ALWAYS_LOAD_TOOLS"


class InputNotFoundError(Exception):
    """Raised by `read_input` when the requested key has no persisted row.

    REQ-PIPELINE-033 AC-003: a missing input returns a structured error
    rather than raising an unstructured exception or hanging.
    """

    def __init__(self, node_id: str, key: str) -> None:
        self.node_id = node_id
        self.key = key
        super().__init__(f"input '{key}' not found for node '{node_id}'")

    def envelope(self) -> dict:
        return {"code": "input_not_found", "node_id": self.node_id, "key": self.key}


class StateStoreBusyError(Exception):
    """Raised when a state-store write times out waiting for the SQLite lock.

    arch-003: lock contention beyond the writer's busy-timeout
    (`pipeline/artalized_pipeline/state.py`/`server/artalized_server/store.py`, both 30s) surfaces as
    `sqlite3.OperationalError`; this wraps it in the same structured-envelope
    convention as `InputNotFoundError`/`VariableSizeError` so the agent can
    detect and retry the tool call instead of receiving unstructured
    free-text error output.
    """

    def __init__(self, tool: str, detail: str) -> None:
        self.tool = tool
        self.detail = detail
        super().__init__(f"state store busy while handling '{tool}': {detail}")

    def envelope(self) -> dict:
        return {"code": "state_store_busy", "tool": self.tool, "detail": self.detail}


def _infer_value_type(value: object) -> str:
    """Map a decoded Python value to a `run_variables.type` label (shared with the engine)."""
    return infer_variable_type(value)


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def _log_stderr(
    level: str,
    message: str,
    *,
    run_id: str,
    node_id: str,
    tool: str | None = None,
) -> None:
    """Write a structured JSON log entry to stderr."""
    entry: dict = {
        "timestamp": _utcnow(),
        "level": level,
        "message": message,
        "run_id": run_id,
        "node_id": node_id,
    }
    if tool is not None:
        entry["tool"] = tool
    print(json.dumps(entry), file=sys.stderr, flush=True)


def _send(msg: dict) -> None:
    """Write a JSON-RPC message to stdout, flushing immediately."""
    print(json.dumps(msg), flush=True)


def _error_response(req_id: object, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


def _success_response(req_id: object, result: dict) -> dict:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


class McpServer:
    """Artalized MCP server — speaks MCP over stdio for a single pipeline node invocation.

    Identity is fully determined at spawn by environment variables
    (REQ-PIPELINE-033 AC-001/AC-002): ``ARTALIZED_RUN_ID``, ``ARTALIZED_NODE_ID``
    (the node's stable storage-key UUID, AC-001a), ``ARTALIZED_DB_PATH``, and
    ``ARTALIZED_VARIABLE_SCOPE``. No CLI argument identifies the node —
    ``node_run_id`` (needed only by the pre-existing ``write_draft``/
    ``human_input`` tools) is derived on demand from ``(run_id, node_id)`` via
    the ``node_runs`` table rather than passed at spawn time.

    ``run_id`` and ``variable_scope`` are two separate identities on purpose
    (bug-006). ``run_id`` addresses rows and paths that exist once per real run
    (``runs``, ``node_runs``, ``.artalized/runs/<run_id>/``); ``variable_scope``
    keys ``run_variables``, which the engine namespaces per subpipeline
    invocation so two sides of a subpipeline boundary cannot collide on a shared
    node id. For a top-level run the two are equal.
    """

    def __init__(
        self,
        run_id: str,
        node_id: str,
        workspace_root: Path,
        db_path: Path | None = None,
        interactive: bool = False,
        variable_scope: str | None = None,
        always_load_tools: frozenset[str] = frozenset(),
    ) -> None:
        self._always_load_tools = always_load_tools
        self._run_id = run_id
        self._node_id = node_id
        self._workspace_root = workspace_root
        self._db_path = db_path or DEFAULT_DB_PATH
        self._interactive = interactive
        self._variable_scope = variable_scope or run_id
        self._shutdown = asyncio.Event()
        self._contract: dict | None = None
        self._node_run_id_cache: str | None = None

    def _log(self, level: str, message: str, *, tool: str | None = None) -> None:
        _log_stderr(
            level,
            message,
            run_id=self._run_id,
            node_id=self._node_id,
            tool=tool,
        )

    def _load_contract(self) -> None:
        contract_path = (
            config_root(self._workspace_root) / "nodes" / self._node_id / "contract.json"
        )
        if not contract_path.exists():
            self._log("warning", f"Contract not found at {contract_path}; proceeding without")
            return
        try:
            self._contract = json.loads(contract_path.read_text())
            self._log("info", f"Contract loaded from {contract_path}")
        except (json.JSONDecodeError, OSError) as exc:
            self._log("warning", f"Failed to load contract: {exc}")

    def _resolve_node_run_id(self) -> str | None:
        """Resolve the active `node_runs.id` for `(run_id, node_id)`.

        Resolves through `SQLiteStateStore.get_node_run_id_for` against the
        `node_runs` table (owned by `pipeline/artalized_pipeline/identity.py`, mirrored in
        `server/artalized_server/run_monitor.py` -- the established "two-writer convention"
        for tables shared across the pipeline engine and server on one
        physical DB file) rather than relying on a spawn-time CLI argument,
        keeping the MCP's env vars as the sole identity contract
        (REQ-PIPELINE-033 AC-002). Cached after the first successful
        resolution: a `(run_id, node_id)` pair maps to exactly one node_run
        for the duration of one invocation.

        Returns `None` when no matching row exists yet (e.g. the engine
        has not created the node_run row before spawning, or the DB path is
        wrong) so callers can surface a clear "no active run context" error.

        REQ-PIPELINE-062 AC-003: for a fan-out interior `agent` node, `self._node_id`
        (this MCP server's `ARTALIZED_NODE_ID`) is already the engine's
        branch-qualified storage key, not the node's bare short ID -- see
        `pipeline/artalized_pipeline/engine.py::_execute_branch_node`. Folding the
        branch discriminator into `node_id` at spawn time means this lookup
        resolves the branch-specific `node_runs` row by construction: two
        branch instances of the same interior agent node spawn under two
        distinct `node_id` values and can never collide on the most-recent
        row, closing the REQ-PIPELINE-033 arch-001 gap without a schema
        change or an additional identity env var.
        """
        if self._node_run_id_cache is not None:
            return self._node_run_id_cache
        store = SQLiteStateStore(db_path=self._db_path)
        store.open()
        try:
            node_run_id = store.get_node_run_id_for(self._run_id, self._node_id)
        finally:
            store.close()
        if node_run_id is None:
            return None
        self._node_run_id_cache = node_run_id
        return self._node_run_id_cache

    def _resolve_pipeline_id(self, node_run_id: str) -> str:
        """Return the FK-valid `pipelines.id` for *node_run_id*, or `run_id`.

        Mirrors the pre-existing `_create_dialog_item` fallback: the
        node-run -> run -> pipeline_id chain is the FK-valid value; falling
        back to `run_id` (rather than raising) keeps `write_draft` usable
        even if the join fails for an edge-case row shape.
        """
        store = SQLiteStateStore(db_path=self._db_path)
        store.open()
        try:
            return store.get_node_run_pipeline_id(node_run_id) or self._run_id
        finally:
            store.close()

    def _on_sigterm(self) -> None:
        self._log("info", "SIGTERM received; finishing in-flight requests")
        self._shutdown.set()

    async def run(self) -> None:
        """Start the MCP stdio server loop."""
        loop = asyncio.get_running_loop()
        loop.add_signal_handler(signal.SIGTERM, self._on_sigterm)

        self._load_contract()
        self._log("info", "MCP server starting")

        reader = asyncio.StreamReader()
        transport, _ = await loop.connect_read_pipe(
            lambda: asyncio.StreamReaderProtocol(reader),
            sys.stdin.buffer,
        )

        # The next line and the shutdown event are awaited together, so a
        # SIGTERM ends an idle loop at once. Polling the event between
        # one-second read slices made every terminated server linger for up
        # to a second. A request already being dispatched still finishes.
        shutdown = asyncio.ensure_future(self._shutdown.wait())
        try:
            while not self._shutdown.is_set():
                next_line = asyncio.ensure_future(reader.readline())
                await asyncio.wait({next_line, shutdown}, return_when=asyncio.FIRST_COMPLETED)
                if not next_line.done():
                    next_line.cancel()
                    break
                line_bytes = next_line.result()

                if not line_bytes:
                    break

                line = line_bytes.decode(errors="replace").strip()
                if line:
                    await self._dispatch(line)
        finally:
            shutdown.cancel()
            transport.close()

        sys.stdout.flush()
        self._log("info", "MCP server shutdown complete")

    async def _dispatch(self, raw: str) -> None:
        """Parse and route a single JSON-RPC message."""
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError as exc:
            _send(_error_response(None, -32700, f"Parse error: {exc}"))
            return

        req_id = msg.get("id")
        method = msg.get("method", "")
        params = msg.get("params") or {}

        # Notifications carry no id and require no response.
        if req_id is None:
            return

        try:
            response = await self._handle(req_id, method, params)
        except Exception as exc:
            self._log("error", f"Unhandled error dispatching '{method}': {exc}")
            response = _error_response(req_id, -32603, f"Internal error: {exc}")

        _send(response)

    async def _handle(self, req_id: object, method: str, params: dict) -> dict:
        if method == "initialize":
            return self._handle_initialize(req_id)
        if method == "tools/list":
            return self._handle_tools_list(req_id)
        if method == "tools/call":
            return await self._handle_tools_call(req_id, params)
        return _error_response(req_id, -32601, f"Method not found: {method}")

    def _handle_initialize(self, req_id: object) -> dict:
        self._log("info", "MCP initialize handshake")
        return _success_response(
            req_id,
            {
                "protocolVersion": _PROTOCOL_VERSION,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": _SERVER_NAME, "version": _SERVER_VERSION},
            },
        )

    def _handle_tools_list(self, req_id: object) -> dict:
        tools = list(_TOOLS)
        if self._interactive:
            tools.append(_HUMAN_INPUT_TOOL)
        return _success_response(req_id, {"tools": self._with_load_hints(tools)})

    def _with_load_hints(self, tools: list[dict]) -> list[dict]:
        """Mark every tool outside the node's certainly-needed set as deferred.

        REQ-PIPELINE-115: the engine's MCP config sets ``alwaysLoad`` on this
        server so the tools the node certainly calls are callable on turn one;
        the CLI exempts a tool the server lists with ``_meta``
        ``anthropic/alwaysLoad`` false, which keeps every other engine tool
        behind tool search and adds no schema tokens for tools never called.
        With no set provided nothing is marked.
        """
        if not self._always_load_tools:
            return tools
        return [
            tool
            if tool["name"] in self._always_load_tools
            else {**tool, "_meta": {_ALWAYS_LOAD_META_KEY: False}}
            for tool in tools
        ]

    async def _handle_tools_call(self, req_id: object, params: dict) -> dict:
        name = params.get("name")
        arguments = params.get("arguments") or {}

        if not name:
            return _error_response(req_id, -32602, "Missing required parameter: name")

        self._log("info", f"Tool invocation: {name}", tool=name)

        try:
            if name == "write_output":
                text = await self._tool_write_output(arguments)
            elif name == "read_input":
                text = await self._tool_read_input(arguments)
            elif name == "signal_confidence":
                text = await self._tool_signal_confidence(arguments)
            elif name == "write_feedback_item":
                text = await self._tool_write_feedback_item(arguments)
            elif name == "write_draft":
                text = await self._tool_write_draft(arguments)
            elif name == "list_target_run_node_outputs":
                text = await self._tool_list_target_run_node_outputs(arguments)
            elif name == "propose_or_apply_node_amendment":
                text = await self._tool_propose_or_apply_node_amendment(arguments)
            elif name == "human_input":
                if not self._interactive:
                    raise ValueError(
                        "human_input is only available when the MCP server runs with --interactive"
                    )
                text = await self._tool_human_input(arguments)
            else:
                return _error_response(req_id, -32601, f"Unknown tool: {name}")
        except (InputNotFoundError, VariableSizeError) as exc:
            # Structured envelopes (REQ-PIPELINE-033 AC-003/AC-005): the agent
            # can parse `exc.envelope()`'s `code` field to react programmatically,
            # rather than pattern-matching free text.
            self._log("error", f"Tool '{name}' structured error: {exc}", tool=name)
            return _success_response(
                req_id,
                {
                    "content": [{"type": "text", "text": json.dumps(exc.envelope())}],
                    "isError": True,
                },
            )
        except sqlite3.OperationalError as exc:
            # arch-003: lock contention beyond the writer's busy-timeout
            # surfaces here rather than as an unstructured "Error: ..."
            # string, so the agent can detect and retry the call.
            structured = StateStoreBusyError(name, str(exc))
            self._log("error", f"Tool '{name}' structured error: {structured}", tool=name)
            return _success_response(
                req_id,
                {
                    "content": [{"type": "text", "text": json.dumps(structured.envelope())}],
                    "isError": True,
                },
            )
        except ValueError as exc:
            self._log("error", f"Tool '{name}' parameter error: {exc}", tool=name)
            return _success_response(
                req_id,
                {
                    "content": [{"type": "text", "text": f"Parameter error: {exc}"}],
                    "isError": True,
                },
            )
        except Exception as exc:
            self._log("error", f"Tool '{name}' handler failed: {exc}", tool=name)
            return _success_response(
                req_id,
                {
                    "content": [{"type": "text", "text": f"Error: {exc}"}],
                    "isError": True,
                },
            )

        return _success_response(req_id, {"content": [{"type": "text", "text": text}]})

    async def _tool_write_output(self, args: dict) -> str:
        """Persist a named output value (REQ-PIPELINE-033 AC-004).

        UPSERT into `run_variables` under
        `(<variable scope>, nodes.<node_id>.output)`; schema validation happens
        once at node exit (the engine collects every written key via
        `list_variables` against the same scope), not on this call.

        arch-004: an explicit JSON ``null`` is rejected identically to a
        missing ``value`` key -- a deliberate v1 restriction, not an
        oversight. Persisting a literal null is not supported; an optional
        output is instead declared ``required: false`` in the schema and
        simply never written.
        """
        if "outputs" in args:
            if "name" in args or "value" in args:
                raise ValueError(
                    "write_output accepts either 'outputs' or 'name'/'value', not both"
                )
            outputs = args["outputs"]
            if not isinstance(outputs, dict) or not outputs:
                raise ValueError("write_output 'outputs' must be a non-empty object map")
            entries = list(outputs.items())
        else:
            entries = [(args.get("name"), args.get("value", None))]
        for name, value in entries:
            self._validate_output_entry(name, value)
        self._persist_outputs(entries)

        names = [name for name, _ in entries]
        for name in names:
            self._log("info", f"write_output: wrote '{name}'", tool="write_output")
        if len(names) == 1:
            return f"Output '{names[0]}' persisted for node '{self._node_id}'"
        quoted = ", ".join(f"'{name}'" for name in names)
        return f"Outputs {quoted} persisted for node '{self._node_id}'"

    @staticmethod
    def _validate_output_entry(name: object, value: object) -> None:
        """Reject an empty name or a null value (arch-004) before anything persists."""
        if not isinstance(name, str) or not name.strip():
            raise ValueError("write_output requires 'name' (non-empty string)")
        if value is None:
            raise ValueError(
                "write_output requires a non-null 'value' -- null is not a "
                "supported output value (deliberate v1 restriction); to skip "
                "an optional output, declare it 'required: false' and do not "
                "call write_output for that key"
            )

    def _persist_outputs(self, entries: list[tuple[str, object]]) -> None:
        """Persist all validated entries atomically: all land or none do."""
        store = SQLiteStateStore(db_path=self._db_path)
        store.open()
        try:
            write_node_outputs(store, self._variable_scope, self._node_id, dict(entries))
        finally:
            store.close()

    async def _tool_read_input(self, args: dict) -> str:
        """Read a pre-resolved input value (REQ-PIPELINE-033 AC-003).

        A single keyed SELECT against `run_variables` under
        `(<variable scope>, nodes.<node_id>.input)` — the same scope the engine
        resolved this node's inputs into; a missing row raises
        :class:`InputNotFoundError` (rendered as a structured error, not an
        unhandled exception).
        """
        name = args.get("name")
        if not isinstance(name, str) or not name.strip():
            raise ValueError("read_input requires 'name' (non-empty string)")

        store = SQLiteStateStore(db_path=self._db_path)
        store.open()
        try:
            value = store.get_variable(self._variable_scope, f"nodes.{self._node_id}.input", name)
        finally:
            store.close()

        if value is None:
            raise InputNotFoundError(self._node_id, name)

        self._log("info", f"read_input: read '{name}'", tool="read_input")
        return value

    async def _tool_signal_confidence(self, args: dict) -> str:
        score = args.get("score")
        if score is None:
            raise ValueError("signal_confidence requires 'score' (number)")
        if not isinstance(score, (int, float)):
            raise ValueError("signal_confidence 'score' must be a number")

        score_float = float(score)
        if not (0.0 <= score_float <= 1.0):
            raise ValueError("signal_confidence 'score' must be between 0.0 and 1.0")

        reasoning = args.get("reasoning")
        if reasoning is not None and not isinstance(reasoning, str):
            raise ValueError("signal_confidence 'reasoning' must be a string")

        write_below(
            config_root(self._workspace_root),
            Path("runs", self._run_id, "confidence", f"{self._node_id}.json"),
            json.dumps(
                {
                    "node_id": self._node_id,
                    "score": score_float,
                    "reasoning": reasoning,
                    "timestamp": _utcnow(),
                }
            ),
        )

        self._log("info", f"Confidence {score_float} recorded", tool="signal_confidence")
        return f"Confidence score {score_float} recorded for node '{self._node_id}'"

    async def _tool_write_feedback_item(self, args: dict) -> str:
        """Record an incident in the engine incident store.

        Repurposed from the orphan markdown-file writer: the incident store
        in the shared SQLite state DB is the single source of truth for
        failures and agent-raised findings, so this tool appends there with
        the same per-run dedupe semantics the engine producer uses (a repeat
        identical message for the same node increments `occurrence_count`).
        """
        message = args.get("message")
        if not isinstance(message, str) or not message.strip():
            raise ValueError("write_feedback_item requires 'message' (non-empty string)")

        severity = args.get("severity", "info")
        if severity not in ("info", "warning", "error"):
            raise ValueError("write_feedback_item 'severity' must be 'info', 'warning', or 'error'")

        suggested_fix = args.get("suggested_fix")
        if suggested_fix is not None and not isinstance(suggested_fix, str):
            raise ValueError("write_feedback_item 'suggested_fix' must be a string")

        def _record() -> dict:
            monitor_store = RunMonitorStore(db_path=self._db_path)
            run_row = monitor_store.get_run_raw(self._run_id)
            pipeline_id = (run_row or {}).get("pipeline_id") or self._run_id
            return monitor_store.record_incident(
                run_id=self._run_id,
                pipeline_id=pipeline_id,
                failure_reason=message,
                node_id=self._node_id,
                severity=severity,
                suggested_fix=suggested_fix,
            )

        incident = await asyncio.to_thread(_record)

        verb = "recorded" if incident["created"] else "deduplicated into"
        self._log(
            "info",
            f"Incident {verb} id={incident['id']} "
            f"(occurrence_count={incident['occurrence_count']})",
            tool="write_feedback_item",
        )
        return (
            f"Incident {verb} incident id {incident['id']} for node "
            f"'{self._node_id}' (occurrence {incident['occurrence_count']})"
        )

    async def _tool_write_draft(self, args: dict) -> str:
        """Persist or update the HITL draft for the active node run.

        Rejection cases (REQ-SERVER-022 AC-002):
        - No active node_run row exists yet for `(run_id, node_id)`.
        - ``args.type`` is missing or not one of the union variants.
        - Variant payload fails the rules in :class:`Draft.from_wire`.
        """
        node_run_id = self._resolve_node_run_id()
        if not node_run_id:
            raise ValueError(
                "write_draft requires an active node-run context; none found "
                f"for run_id={self._run_id!r} node_id={self._node_id!r}"
            )

        try:
            draft = Draft.from_wire(node_run_id, self._resolve_pipeline_id(node_run_id), args)
        except DraftValidationError as exc:
            raise ValueError(str(exc)) from exc

        await asyncio.to_thread(self._persist_draft, draft)

        self._log(
            "info",
            f"Draft ({draft.type.value}) persisted for node_run_id={node_run_id}",
            tool="write_draft",
        )
        return f"Draft persisted for node_run_id={node_run_id}"

    def _persist_draft(self, draft: Draft) -> None:
        store = SQLiteStateStore(db_path=self._db_path)
        store.open()
        try:
            store.save_draft(draft)
        finally:
            store.close()

    # ------------------------------------------------------------------
    # REQ-PLATFORM-030: Autonomous Pipeline Monitor tools
    # ------------------------------------------------------------------

    # Node-run statuses that mean "this node has already finished running" --
    # a patch proposal arriving after this point can no longer change what
    # ran, so it is reported back as "too_late" rather than silently dropped
    # or raised as an error.
    _TERMINAL_NODE_RUN_STATUSES = frozenset({"completed", "failed", "cancelled", "skipped"})

    def _run_of_this_project(self, run_monitor: RunMonitorStore, run_id: str) -> dict | None:
        """Return the run, or None when it does not exist or belongs to another project.

        The database holds the runs of every project, and a step works for one of them.
        """
        run = run_monitor.get_run_raw(run_id)
        own_run = run_monitor.get_run_raw(self._run_id)
        if run is None or own_run is None:
            return None
        store = SQLiteStateStore(db_path=self._db_path)
        store.open()
        try:
            target, own = (store.get_pipeline(row["pipeline_id"]) for row in (run, own_run))
        finally:
            store.close()
        is_same_project = (
            target is not None and own is not None and target.workspace_path == own.workspace_path
        )
        return run if is_same_project else None

    async def _tool_list_target_run_node_outputs(self, args: dict) -> str:
        """Read completed node outputs for a target run (REQ-PLATFORM-030 AC-002).

        Reads the SQLite state store via `RunMonitorStore` -- the same
        read-side query layer the server's own `runs.get`/`runs.dag` WebSocket
        handlers use -- never the target pipeline's own process or API. This
        is the single read channel AC-002 requires: no polling of the target
        pipeline directly.
        """
        target_run_id = args.get("target_run_id")
        if not isinstance(target_run_id, str) or not target_run_id.strip():
            raise ValueError(
                "list_target_run_node_outputs requires 'target_run_id' (non-empty string)"
            )
        since_node_run_id = args.get("since_node_run_id")
        if since_node_run_id is not None and not isinstance(since_node_run_id, str):
            raise ValueError("list_target_run_node_outputs 'since_node_run_id' must be a string")

        def _read() -> tuple[str | None, list[dict]]:
            run_monitor = RunMonitorStore(db_path=self._db_path)
            run_row = self._run_of_this_project(run_monitor, target_run_id)
            target_run_status = run_row["status"] if run_row is not None else None
            # `list_run_node_run_states` returns a narrower column set (no
            # `output`/`output_detail`) tuned for the poll-loop broadcast it
            # was built for; re-fetch the full row per terminal candidate via
            # `get_node_run` so this tool can surface the actual output.
            candidates = [
                nr
                for nr in run_monitor.list_run_node_run_states(target_run_id)
                if nr["status"] in self._TERMINAL_NODE_RUN_STATUSES
            ]
            terminal = [run_monitor.get_node_run(nr["id"]) for nr in candidates]
            # UUIDv7 ids sort lexicographically in creation order, so a plain
            # string sort gives a stable, monotonic cursor without a second
            # query keyed by timestamp.
            terminal.sort(key=lambda nr: nr["id"])
            if since_node_run_id is not None:
                terminal = [nr for nr in terminal if nr["id"] > since_node_run_id]
            return target_run_status, terminal

        target_run_status, terminal = await asyncio.to_thread(_read)

        if target_run_status is None:
            raise ValueError(
                f"list_target_run_node_outputs: unknown target_run_id {target_run_id!r}"
            )

        new_outputs = [
            {
                "node_run_id": nr["id"],
                "node_id": nr["node_id"],
                "short_id": nr["short_id"],
                "status": nr["status"],
                "output": nr["output"],
                "output_detail": nr["output_detail"],
                "end_timestamp": nr["end_timestamp"],
            }
            for nr in terminal
        ]
        cursor = new_outputs[-1]["node_run_id"] if new_outputs else since_node_run_id

        self._log(
            "info",
            f"list_target_run_node_outputs: {len(new_outputs)} new output(s) for "
            f"target_run_id={target_run_id} (target_run_status={target_run_status})",
            tool="list_target_run_node_outputs",
        )
        return json.dumps(
            {
                "target_run_status": target_run_status,
                "new_outputs": new_outputs,
                "cursor": cursor,
            }
        )

    async def _tool_propose_or_apply_node_amendment(self, args: dict) -> str:
        """Queue or apply a config amendment for a target node (AC-004/AC-005).

        Routes on the target pipeline's own `confidence_threshold`: below it,
        queues a `monitor_amendments` row for human review and applies
        nothing (AC-004). At or above it, applies immediately -- to
        `pending_node_patches` when the target node has not started yet, or
        via pause/patch/resume (REQ-PIPELINE-073, reimplemented in
        `debug_patch.py`) when it is currently running (AC-005). A `None`
        threshold (unset or unparseable `confidence_threshold`) is treated as
        supervised -- never silently autonomous on ambiguous configuration.
        """
        target_run_id = args.get("target_run_id")
        if not isinstance(target_run_id, str) or not target_run_id.strip():
            raise ValueError(
                "propose_or_apply_node_amendment requires 'target_run_id' (non-empty string)"
            )
        target_node_id = args.get("target_node_id")
        if not isinstance(target_node_id, str) or not target_node_id.strip():
            raise ValueError(
                "propose_or_apply_node_amendment requires 'target_node_id' (non-empty string)"
            )
        patch = args.get("patch")
        if not isinstance(patch, dict):
            raise ValueError("propose_or_apply_node_amendment requires 'patch' (object)")
        disallowed = disallowed_patch_fields(patch)
        if disallowed:
            raise ValueError(
                f"propose_or_apply_node_amendment: patch carries disallowed field(s) "
                f"{disallowed} -- only 'model' and 'additional_context' may be patched "
                "(DAG structure stays supervised-and-proposal-only per REQ-PLATFORM-030)"
            )
        confidence = args.get("confidence")
        if not isinstance(confidence, (int, float)):
            raise ValueError("propose_or_apply_node_amendment requires 'confidence' (number)")
        confidence = float(confidence)
        if not (0.0 <= confidence <= 1.0):
            raise ValueError(
                "propose_or_apply_node_amendment 'confidence' must be between 0.0 and 1.0"
            )
        rationale = args.get("rationale")
        if rationale is not None and not isinstance(rationale, str):
            raise ValueError("propose_or_apply_node_amendment 'rationale' must be a string")

        def _resolve() -> dict:
            run_monitor = RunMonitorStore(db_path=self._db_path)
            run_row = self._run_of_this_project(run_monitor, target_run_id)
            if run_row is None:
                raise ValueError(
                    f"propose_or_apply_node_amendment: unknown target_run_id {target_run_id!r}"
                )
            pipeline_id = run_row["pipeline_id"]
            threshold = resolve_target_confidence_threshold(self._db_path, pipeline_id)
            mode = (
                "autonomous" if threshold is not None and confidence >= threshold else "supervised"
            )

            if mode == "supervised":
                amendment = run_monitor.create_amendment(
                    target_run_id=target_run_id,
                    target_node_id=target_node_id,
                    patch=json.dumps(patch),
                    monitor_run_id=self._run_id,
                    confidence=confidence,
                    rationale=rationale,
                )
                return {
                    "mode": mode,
                    "threshold": threshold,
                    "applied": "queued_for_review",
                    "amendment_id": amendment["id"],
                }

            node_runs = [
                nr
                for nr in run_monitor.list_run_node_run_states(target_run_id)
                if nr["node_id"] == target_node_id
            ]
            latest = node_runs[-1] if node_runs else None

            if latest is None:
                run_monitor.create_pending_node_patch(
                    run_id=target_run_id,
                    node_id=target_node_id,
                    patch=json.dumps(patch),
                    monitor_run_id=self._run_id,
                    confidence=confidence,
                    rationale=rationale,
                )
                return {"mode": mode, "threshold": threshold, "applied": "pending_dispatch"}

            if latest["status"] == "running":
                try:
                    result = debug_patch.pause_patch_resume_running_node(
                        run_monitor,
                        self._db_path,
                        latest["id"],
                        patch,
                    )
                except debug_patch.NodeNotRunningError:
                    return {
                        "mode": mode,
                        "threshold": threshold,
                        "applied": "conflict",
                        "status": latest["status"],
                    }
                except debug_patch.NoLiveProcessError as exc:
                    return {
                        "mode": mode,
                        "threshold": threshold,
                        "applied": "conflict",
                        "error": str(exc),
                    }
                return {
                    "mode": mode,
                    "threshold": threshold,
                    "applied": "patched_running",
                    "node_run_id": result["node_run_id"],
                    "config": result["config"],
                }

            if latest["status"] in self._TERMINAL_NODE_RUN_STATUSES:
                return {
                    "mode": mode,
                    "threshold": threshold,
                    "applied": "too_late",
                    "status": latest["status"],
                }

            # `paused` (REQ-PIPELINE-073 debug pause), `hitl_needed`
            # (REQ-PIPELINE-027) or `recovering` (REQ-UI-114, the Agent
            # Watchdog already intervening): a distinct lifecycle state this
            # tool does not attempt to layer a second intervention on top of.
            return {
                "mode": mode,
                "threshold": threshold,
                "applied": "conflict",
                "status": latest["status"],
            }

        result = await asyncio.to_thread(_resolve)

        self._log(
            "info",
            f"propose_or_apply_node_amendment: mode={result['mode']} "
            f"applied={result['applied']} target_node_id={target_node_id}",
            tool="propose_or_apply_node_amendment",
        )
        return json.dumps(result)

    async def _tool_human_input(self, args: dict) -> str:
        """Ask the human a question and block until a human resolves the item.

        Creates a ``hitl_items`` row for the active node run, transitions the
        node-run ``running -> hitl_needed``, polls until the item is resolved,
        then returns the human's response and transitions ``hitl_needed ->
        running`` — reusing the same table and lifecycle as interactive script
        nodes (REQ-PIPELINE-027 AC-004, REQ-PIPELINE-048 AC-002).

        This wait has no wall-clock deadline (bug-001): waiting on a human
        reply is fundamentally unbounded, and the platform's
        Human-in-the-Loop-by-Design principle requires the pipeline to stay
        paused for as long as it takes a person to respond. The only way the
        wait ends without a resolution is an explicit run cancellation, which
        delivers SIGTERM to this MCP server process and sets ``self._shutdown``
        (see ``_on_sigterm``); the poll loop below checks that event every
        cycle so the wait stays cleanly cancellable instead of a true
        unconditional hang.
        """
        prompt = args.get("prompt")
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("human_input requires 'prompt' (non-empty string)")
        node_run_id = self._resolve_node_run_id()
        if not node_run_id:
            raise ValueError(
                "human_input requires an active node-run context; none found "
                f"for run_id={self._run_id!r} node_id={self._node_id!r}"
            )

        choices = args.get("choices")
        content = prompt
        if isinstance(choices, list) and choices:
            rendered = " | ".join(str(choice) for choice in choices)
            content = f"{prompt}\n\nChoices: {rendered}"

        recommended, recommended_reason, warning = check_recommended(
            args.get("recommended"),
            args.get("recommended_reason"),
            [str(choice) for choice in choices] if isinstance(choices, list) else None,
            None,
            self._node_id,
        )
        if warning:
            self._log("warning", warning, tool="human_input")

        item_id = await asyncio.to_thread(
            self._create_dialog_item,
            node_run_id,
            content,
            prompt,
            recommended,
            recommended_reason,
        )

        while not self._shutdown.is_set():
            resolution = await asyncio.to_thread(self._read_dialog_resolution, item_id)
            if resolution is not None and resolution[0] == "resolved":
                await asyncio.to_thread(self._set_node_run_status, node_run_id, _NODE_RUN_RUNNING)
                self._log(
                    "info",
                    f"human_input resolved for node_run_id={node_run_id}",
                    tool="human_input",
                )
                return resolution[1] or ""
            try:
                await asyncio.wait_for(self._shutdown.wait(), timeout=_HUMAN_INPUT_POLL_INTERVAL)
            except asyncio.TimeoutError:
                pass

        raise RuntimeError(
            "human_input cancelled: pipeline run is shutting down before a "
            "human response was received"
        )

    def _create_dialog_item(
        self,
        node_run_id: str,
        content: str,
        prompt: str,
        recommended: str | None = None,
        recommended_reason: str | None = None,
    ) -> str:
        store = SQLiteStateStore(db_path=self._db_path)
        store.open()
        try:
            run_id = store.get_node_run_run_id(node_run_id)
            if run_id is None:
                raise RuntimeError(
                    f"Unknown node_run_id '{node_run_id}'; cannot create human_input dialog item"
                )
            pipeline_id = store.get_node_run_pipeline_id(node_run_id) or self._run_id
            item_id = store.create_hitl_dialog_item(
                pipeline_id=pipeline_id,
                content=content,
                run_id=run_id,
                node_run_id=node_run_id,
                node_label=prompt,
                recommended=recommended,
                recommended_reason=recommended_reason,
            )
            store.update_node_run_status(node_run_id, _NODE_RUN_HITL_NEEDED)
        finally:
            store.close()
        return item_id

    def _read_dialog_resolution(self, item_id: str) -> tuple[str, str | None] | None:
        store = SQLiteStateStore(db_path=self._db_path)
        store.open()
        try:
            return store.get_hitl_item_resolution(item_id)
        finally:
            store.close()

    def _set_node_run_status(self, node_run_id: str, status: str) -> None:
        store = SQLiteStateStore(db_path=self._db_path)
        store.open()
        try:
            store.update_node_run_status(node_run_id, status)
        finally:
            store.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=_SERVER_NAME)
    parser.add_argument(
        "--interactive",
        action="store_true",
        help=(
            "Advertise the engine-shipped 'human_input' tool so an interactive "
            "agent node can pause for human replies mid-run."
        ),
    )
    args = parser.parse_args()

    # REQ-PIPELINE-033 AC-001/AC-002: identity is fully determined by these
    # env vars -- no CLI argument identifies the node. Fail fast with a
    # clear diagnostic rather than starting with a partial/wrong identity;
    # this process is always engine-spawned, never started manually.
    run_id = os.environ.get("ARTALIZED_RUN_ID")
    node_id = os.environ.get("ARTALIZED_NODE_ID")
    db_path_env = os.environ.get("ARTALIZED_DB_PATH")
    # Optional: absent means "the variable scope is the run id", which is what
    # every top-level run uses. Only a sub-run needs an explicit value, so an
    # older engine that does not set it keeps working unchanged.
    variable_scope_env = os.environ.get("ARTALIZED_VARIABLE_SCOPE")
    always_load_tools = frozenset(
        name for name in os.environ.get(_ALWAYS_LOAD_TOOLS_ENV_VAR, "").split(",") if name
    )
    missing = [
        var_name
        for var_name, value in (
            ("ARTALIZED_RUN_ID", run_id),
            ("ARTALIZED_NODE_ID", node_id),
            ("ARTALIZED_DB_PATH", db_path_env),
        )
        if not value
    ]
    if missing:
        print(
            f"{_SERVER_NAME}: missing required environment variable(s): "
            f"{', '.join(missing)}. The engine sets these when spawning the MCP "
            "server per node invocation (REQ-PIPELINE-033 AC-001); this process "
            "is not intended to be started manually.",
            file=sys.stderr,
        )
        sys.exit(1)

    workspace_root = Path(os.getcwd())
    bind_from_environment(workspace_root)
    server = McpServer(
        run_id=run_id,
        node_id=node_id,
        workspace_root=workspace_root,
        db_path=Path(db_path_env),
        interactive=args.interactive,
        variable_scope=variable_scope_env,
        always_load_tools=always_load_tools,
    )
    asyncio.run(server.run())


if __name__ == "__main__":
    main()
