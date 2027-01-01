#!/usr/bin/env python3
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

"""Autonomous e2e test runner for Artalized scenario YAMLs.

Discovers *.yaml scenario files across a configurable set of roots (see
``_DEFAULT_SCENARIO_ROOTS``) — the demo tree (``demo/pipelines/<pipeline>/tests/``),
the reference-pack tree (``packs/reference/tests/``), and the artalized pack
tree (``packs/artalized/tests/``) — drives a running Artalized server over
WebSocket, executes every step type, and reports Pass/Fail with structured failure
details.

Each scenario binds to a registered pipeline config. Demo scenarios infer it from
their ``<pipeline>/tests/`` directory name; pack scenarios (flat layout) declare
it explicitly via a top-level ``pipeline:`` field (a pack's pipeline id / config
name need not match its scenario filename).

Prerequisites:
  - Artalized server running (provides .artalized/dev.json)
  - Demo workspace initialised (demo/init.sh completed)
  - Demo pipelines registered (demo/register.sh completed)
  - mock binding profile active for development pipeline nodes
  - artalized CLI available (cd pipeline && uv sync)

Usage (from repo root, via the shell wrapper):
  ./demo/run-tests.sh [--scenario NAME]

Direct invocation (from server/ directory):
  uv run python ../demo/run_tests.py [--url URL] [--token TOKEN] [--scenario NAME]
"""

import argparse
import asyncio
import json
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from artalized_pipeline.pack_resolution import resolve_pack_address

_DEFAULT_WS_URL = "ws://127.0.0.1:8765"
_DEFAULT_STATE_DB = Path.home() / ".artalized" / "state.db"
_DEFAULT_HITL_TIMEOUT = 60.0
_DEFAULT_RUN_TIMEOUT = 120.0
_RESPONSE_TIMEOUT = 15.0


# ---------------------------------------------------------------------------
# Result types
# ---------------------------------------------------------------------------


@dataclass
class StepFailure:
    step_type: str
    node: str | None
    expected: str
    observed: str | None
    elapsed_s: float
    detail: str | None = None

    def format(self) -> str:
        parts = [f"step={self.step_type}"]
        if self.node:
            parts.append(f"node={self.node}")
        parts.append(f"expected={self.expected!r}")
        parts.append(f"observed={self.observed!r}")
        parts.append(f"elapsed={self.elapsed_s:.1f}s")
        if self.detail:
            parts.append(f"detail={self.detail!r}")
        return ", ".join(parts)


@dataclass
class ScenarioResult:
    name: str
    passed: bool
    failure: StepFailure | None = None
    duration_s: float = 0.0

    def format_line(self) -> str:
        status = "PASS" if self.passed else "FAIL"
        line = f"  [{status}] {self.name} ({self.duration_s:.1f}s)"
        if self.failure:
            line += f"\n         {self.failure.format()}"
        return line


# ---------------------------------------------------------------------------
# Event bus
# ---------------------------------------------------------------------------


class EventBus:
    """Routes WebSocket messages to state caches and per-type response queues.

    One instance per scenario run. The background receive_loop dispatches every
    incoming message here; step executors call wait_* methods to block until
    the expected event arrives or the timeout elapses.
    """

    def __init__(self) -> None:
        self._node_states: dict[str, str] = {}
        self._hitl_pending: dict[str, dict] = {}
        self._run_states: dict[str, str] = {}
        self._hitl_chunks: list[dict] = []
        # Per message-type FIFO queues: each registered waiter gets its own queue.
        self._response_queues: dict[str, list[asyncio.Queue]] = {}
        self._state_waiters: list[asyncio.Event] = []
        self._last_error: dict | None = None
        # The run this bus is currently tracking. The server's HitlPoller
        # re-broadcasts every pending HITL item to all connections on every
        # cycle (idempotent by design, deduped client-side by stable node id).
        # Scenarios that leave a HITL turn unresolved therefore keep emitting
        # `hitl.pending` for old runs, which — keyed only by short id — would
        # clobber the current run's pending entry and make `hitl.get` fetch a
        # stale node_run_id (server replies not_found). Pinning the active run
        # keeps pending tracking run-scoped so stale broadcasts are ignored.
        self._active_run_id: str | None = None

    def dispatch(self, msg: dict) -> None:
        msg_type = msg.get("type")

        if msg_type == "node_run_state_changed":
            short_id = msg.get("short_id") or msg.get("node_id")
            # REQ-PIPELINE-030 AC-010: the server broadcasts a state frame for
            # every node run of the run, including nodes that executed inside a
            # subpipeline, each tagged with its `variable_scope`. This cache is
            # keyed by node id and `wait_state` steps name nodes of the
            # TRIGGERED pipeline's DAG, so it is a node-id -> node-run mapping
            # and applies the boundary predicate: a subpipeline node sharing a
            # name with a parent node would otherwise satisfy (or falsify) a
            # scenario assertion about the parent's node.
            scope = msg.get("variable_scope")
            run_id = msg.get("run_id")
            own_dag = scope is None or scope == run_id
            if short_id and own_dag:
                self._node_states[short_id] = msg.get("status", "")
        elif msg_type == "hitl.pending":
            short_id = msg.get("short_id") or msg.get("node_id")
            run_id = msg.get("run_id")
            in_scope = self._active_run_id is None or run_id == self._active_run_id
            if short_id and in_scope:
                self._hitl_pending[short_id] = msg
        elif msg_type == "run_state_changed":
            run_id = msg.get("run_id")
            if run_id:
                self._run_states[run_id] = msg.get("status", "")
        elif msg_type == "hitl.get_chunk":
            self._hitl_chunks.append(msg)
        elif msg_type == "error":
            self._last_error = msg

        # Deliver to one waiting response queue (FIFO per type)
        if msg_type and msg_type in self._response_queues:
            queues = self._response_queues[msg_type]
            if queues:
                q = queues.pop(0)
                q.put_nowait(msg)
                if not queues:
                    del self._response_queues[msg_type]

        self._notify_state_waiters()

    def _notify_state_waiters(self) -> None:
        for ev in list(self._state_waiters):
            ev.set()

    async def _wait_condition(
        self,
        condition_fn: Callable[[], bool],
        timeout_s: float,
    ) -> None:
        if condition_fn():
            return
        deadline = asyncio.get_event_loop().time() + timeout_s
        while True:
            remaining = deadline - asyncio.get_event_loop().time()
            if remaining <= 0:
                raise asyncio.TimeoutError()
            ev = asyncio.Event()
            self._state_waiters.append(ev)
            try:
                await asyncio.wait_for(ev.wait(), timeout=min(remaining, 1.0))
            except asyncio.TimeoutError:
                pass
            finally:
                try:
                    self._state_waiters.remove(ev)
                except ValueError:
                    pass
            if condition_fn():
                return

    async def wait_response(self, msg_type: str, timeout: float = _RESPONSE_TIMEOUT) -> dict:
        """Register a queue for msg_type and wait for exactly one message."""
        q: asyncio.Queue = asyncio.Queue()
        self._response_queues.setdefault(msg_type, []).append(q)
        try:
            return await asyncio.wait_for(q.get(), timeout=timeout)
        except asyncio.TimeoutError:
            queues = self._response_queues.get(msg_type, [])
            if q in queues:
                queues.remove(q)
                if not queues:
                    self._response_queues.pop(msg_type, None)
            error_ctx = self._last_error
            if error_ctx:
                raise RuntimeError(
                    f"Waiting for {msg_type!r} but got server error: "
                    f"{error_ctx.get('message', error_ctx)}"
                ) from None
            raise

    async def wait_node_state(
        self,
        short_id: str,
        expected: str,
        timeout_s: float,
    ) -> None:
        await self._wait_condition(
            lambda: self._node_states.get(short_id) == expected,
            timeout_s,
        )

    async def wait_hitl_pending(self, short_id: str, timeout_s: float) -> dict:
        await self._wait_condition(
            lambda: short_id in self._hitl_pending,
            timeout_s,
        )
        return self._hitl_pending[short_id]

    async def wait_run_state(
        self,
        run_id: str,
        expected: str,
        timeout_s: float,
    ) -> None:
        terminal = {"completed", "failed", "cancelled", "incomplete"}

        def condition() -> bool:
            state = self._run_states.get(run_id)
            if state == expected:
                return True
            if state in terminal and state != expected:
                raise AssertionError(
                    f"run {run_id!r} reached terminal state {state!r} instead of {expected!r}"
                )
            return False

        await self._wait_condition(condition, timeout_s)

    async def drain_hitl_chunks(self, timeout: float = _RESPONSE_TIMEOUT) -> tuple[str, int]:
        """Collect hitl.get_chunk messages until final=True. Returns (content, turn_index)."""
        content_parts: list[str] = []
        turn_index = 0
        start = asyncio.get_event_loop().time()
        while True:
            while self._hitl_chunks:
                chunk = self._hitl_chunks.pop(0)
                content_parts.append(chunk.get("content", ""))
                turn_index = chunk.get("turn_index", 0)
                if chunk.get("final"):
                    return "".join(content_parts), turn_index
            elapsed = asyncio.get_event_loop().time() - start
            remaining = timeout - elapsed
            if remaining <= 0:
                raise asyncio.TimeoutError("Timed out waiting for final hitl.get_chunk")
            ev = asyncio.Event()
            self._state_waiters.append(ev)
            try:
                await asyncio.wait_for(ev.wait(), timeout=min(remaining, 1.0))
            except asyncio.TimeoutError:
                pass
            finally:
                try:
                    self._state_waiters.remove(ev)
                except ValueError:
                    pass

    def get_node_state(self, short_id: str) -> str | None:
        return self._node_states.get(short_id)

    def get_run_state(self, run_id: str) -> str | None:
        return self._run_states.get(run_id)

    def clear_hitl_chunks(self) -> None:
        self._hitl_chunks.clear()

    def clear_hitl_pending(self, short_id: str) -> None:
        self._hitl_pending.pop(short_id, None)

    def set_active_run(self, run_id: str) -> None:
        """Pin the run this bus tracks and drop any pending captured for others.

        Called once the scenario's run id is known (right after trigger). Any
        `hitl.pending` collected for a different run — a stale re-broadcast from
        an earlier scenario's unresolved turn — is discarded so `wait_hitl_pending`
        only ever resolves the current run's node_run_id.
        """
        self._active_run_id = run_id
        self._hitl_pending = {
            short_id: msg
            for short_id, msg in self._hitl_pending.items()
            if msg.get("run_id") == run_id
        }

    def reset(self) -> None:
        """Clear all per-run state. Call at the start of each scenario."""
        self._node_states.clear()
        self._hitl_pending.clear()
        self._run_states.clear()
        self._hitl_chunks.clear()
        self._last_error = None
        self._active_run_id = None


# ---------------------------------------------------------------------------
# Background receive loop
# ---------------------------------------------------------------------------


async def receive_loop(ws: Any, bus: EventBus) -> None:
    try:
        async for raw in ws:
            try:
                bus.dispatch(json.loads(raw))
            except (json.JSONDecodeError, Exception):
                pass
    except Exception:
        pass


# ---------------------------------------------------------------------------
# Step executors
# ---------------------------------------------------------------------------


async def step_trigger(
    ws: Any,
    bus: EventBus,
    step: dict,
    pipeline_id: str,
    binding_profile: str | None,
) -> str:
    """Send trigger_pipeline, subscribe at run scope. Returns run_id."""
    inputs: dict = step.get("inputs") or {}
    msg: dict[str, Any] = {
        "type": "trigger_pipeline",
        "pipeline_id": pipeline_id,
        "inputs": inputs,
    }
    if binding_profile:
        msg["binding_profile"] = binding_profile

    await ws.send(json.dumps(msg))
    resp = await bus.wait_response("pipeline_triggered")
    run_id: str = resp["run_id"]

    # Pin the bus to this run before subscribing so stale `hitl.pending`
    # re-broadcasts from earlier scenarios are filtered out from here on.
    bus.set_active_run(run_id)

    # Subscribe to run scope. The server replays the run's current run-level
    # and node-level state on subscribe and pushes both run_state_changed and
    # node_run_state_changed to run-scope subscribers, so this single
    # subscription yields run progress, node progress, and pending-HITL replay
    # — the same contract `artalized run` blocks on (REQ-CLI-012).
    await ws.send(json.dumps({
        "type": "runs.subscribe",
        "scope": "run",
        "scope_id": run_id,
    }))
    await bus.wait_response("runs_subscribed")

    return run_id


async def step_wait_state(bus: EventBus, step: dict) -> None:
    node: str = step["node"]
    state: str = step["state"]
    timeout_s: float = float(step.get("timeout_s", _DEFAULT_HITL_TIMEOUT))
    await bus.wait_node_state(node, state, timeout_s)


async def step_hitl_send(ws: Any, bus: EventBus, step: dict, run_id: str) -> None:
    """Send a mid-dialogue HITL message. Node stays paused."""
    node: str = step["node"]
    message: str = step["message"]
    timeout_s: float = float(step.get("timeout_s", _DEFAULT_HITL_TIMEOUT))

    pending = await bus.wait_hitl_pending(node, timeout_s)
    node_run_id: str = pending["node_run_id"]

    bus.clear_hitl_chunks()
    await ws.send(json.dumps({
        "type": "hitl.get",
        "run_id": run_id,
        "node_run_id": node_run_id,
    }))
    _, turn_index = await bus.drain_hitl_chunks()

    await ws.send(json.dumps({
        "type": "hitl.respond.message",
        "run_id": run_id,
        "node_run_id": node_run_id,
        "turn_index": turn_index,
        "response": message,
    }))
    await bus.wait_response("hitl.respond.message_ok")
    bus.clear_hitl_chunks()  # discard the echo chunk


async def step_hitl_accept(ws: Any, bus: EventBus, step: dict, run_id: str) -> None:
    """Send a finalising HITL accept. Unblocks the node and resumes the pipeline."""
    node: str = step["node"]
    timeout_s: float = float(step.get("timeout_s", _DEFAULT_HITL_TIMEOUT))

    pending = await bus.wait_hitl_pending(node, timeout_s)
    node_run_id: str = pending["node_run_id"]

    bus.clear_hitl_chunks()
    await ws.send(json.dumps({
        "type": "hitl.get",
        "run_id": run_id,
        "node_run_id": node_run_id,
    }))
    _, turn_index = await bus.drain_hitl_chunks()

    await ws.send(json.dumps({
        "type": "hitl.respond.accept",
        "run_id": run_id,
        "node_run_id": node_run_id,
        "turn_index": turn_index,
    }))
    await bus.wait_response("hitl.respond.accept_ok")
    bus.clear_hitl_pending(node)


async def step_hitl_choice(ws: Any, bus: EventBus, step: dict, run_id: str) -> None:
    """Send a choice as a mid-dialogue message then finalise. Used for choice-type HITL nodes."""
    node: str = step["node"]
    choice: str = step["choice"]
    timeout_s: float = float(step.get("timeout_s", _DEFAULT_HITL_TIMEOUT))

    pending = await bus.wait_hitl_pending(node, timeout_s)
    node_run_id: str = pending["node_run_id"]

    bus.clear_hitl_chunks()
    await ws.send(json.dumps({
        "type": "hitl.get",
        "run_id": run_id,
        "node_run_id": node_run_id,
    }))
    _, turn_index = await bus.drain_hitl_chunks()

    # Send choice text as the human's response
    await ws.send(json.dumps({
        "type": "hitl.respond.message",
        "run_id": run_id,
        "node_run_id": node_run_id,
        "turn_index": turn_index,
        "response": choice,
    }))
    await bus.wait_response("hitl.respond.message_ok")
    bus.clear_hitl_chunks()

    # Finalise — turn_index is unchanged after hitl.respond.message
    await ws.send(json.dumps({
        "type": "hitl.respond.accept",
        "run_id": run_id,
        "node_run_id": node_run_id,
        "turn_index": turn_index,
    }))
    await bus.wait_response("hitl.respond.accept_ok")
    bus.clear_hitl_pending(node)


async def step_assert_state(bus: EventBus, step: dict) -> None:
    """Assert a node is in the expected state.

    For non-started assertions the check is immediate. For other states a
    short grace window (5 s) lets late-arriving events settle before failing.
    """
    node: str = step["node"]
    expected: str = step["state"]

    if expected == "not_started":
        observed = bus.get_node_state(node)
        effective = observed if observed is not None else "not_started"
        if effective != expected:
            raise AssertionError(
                f"node={node!r} expected={expected!r} observed={effective!r}"
            )
        return

    try:
        await bus.wait_node_state(node, expected, timeout_s=5.0)
    except asyncio.TimeoutError:
        observed = bus.get_node_state(node)
        effective = observed if observed is not None else "not_started"
        raise AssertionError(
            f"node={node!r} expected={expected!r} observed={effective!r}"
        ) from None


async def step_assert_output(
    step: dict,
    state_db: Path,
    workspace_path: str,
    pipeline_config: str,
) -> None:
    """Assert a node's script output contains the expected substring.

    Reads engine_node_executions.output from the shared state DB — the only
    way to access script stdout without server changes.
    """
    node: str = step["node"]
    contains: str = step["contains"]

    # `pipeline_config` is either a `<pack>:<relative>` pack address (a pack
    # pipeline, resolved through the workspace's authored/fetched directories
    # or the platform pack source) or a plain workspace-relative path (a
    # user-owned pipeline). `resolve_pack_address` tells the two apart the
    # same way the server and engine do.
    yaml_path = resolve_pack_address(Path(workspace_path), pipeline_config)
    if yaml_path is None:
        raise AssertionError(
            f"assert_output: cannot resolve pipeline config {pipeline_config!r} "
            f"in workspace {workspace_path!r}"
        )
    pipeline_yaml_id = _read_pipeline_yaml_id(yaml_path)
    if pipeline_yaml_id is None:
        raise AssertionError(
            f"assert_output: cannot read pipeline.id from {yaml_path}"
        )

    output = _query_node_output(state_db, pipeline_yaml_id, node)
    if output is None:
        raise AssertionError(
            f"assert_output: node={node!r} — output not found in state DB "
            f"(pipeline_id={pipeline_yaml_id!r})"
        )
    if contains not in output:
        raise AssertionError(
            f"assert_output: node={node!r} — output does not contain {contains!r}; "
            f"got {output!r}"
        )


async def step_assert_run_overlays(step: dict, state_db: Path, run_id: str) -> None:
    """Assert the run row recorded the project overlay the run applied (REQ-PIPELINE-120).

    ``file`` is the recorded overlay path (workspace-relative); ``changed_nodes``
    the node ids it must list. The entry must carry a 64-hex SHA-256, so an
    empty or placeholder record cannot satisfy the step.
    """
    expected_file: str = step["file"]
    expected_nodes: list[str] = list(step.get("changed_nodes") or [])

    connection = sqlite3.connect(f"file:{state_db}?mode=ro", uri=True)
    try:
        row = connection.execute(
            "SELECT applied_overlays FROM runs WHERE id = ?", (run_id,)
        ).fetchone()
    finally:
        connection.close()
    if row is None:
        raise AssertionError(f"assert_run_overlays: run {run_id!r} not found in state DB")
    recorded = json.loads(row[0] or "[]")
    entry = next((item for item in recorded if item.get("file") == expected_file), None)
    if entry is None:
        raise AssertionError(
            f"assert_run_overlays: run {run_id!r} recorded no overlay {expected_file!r}; "
            f"applied_overlays={recorded!r}"
        )
    content_hash = entry.get("content_hash", "")
    if len(content_hash) != 64 or any(ch not in "0123456789abcdef" for ch in content_hash):
        raise AssertionError(
            f"assert_run_overlays: overlay {expected_file!r} has no SHA-256; got {content_hash!r}"
        )
    if sorted(entry.get("changed_node_ids", [])) != sorted(expected_nodes):
        raise AssertionError(
            f"assert_run_overlays: overlay {expected_file!r} changed nodes "
            f"{entry.get('changed_node_ids')!r}, expected {expected_nodes!r}"
        )


async def step_assert_run_context_sources(step: dict, state_db: Path, run_id: str) -> None:
    """Assert the run row recorded each node's effective context sources (REQ-PIPELINE-124).

    ``pipeline_id`` names the pipeline in the recorded map; ``nodes`` maps a node
    id to the ``value`` (the effective ``context_sources`` list, ``[]`` included)
    and the ``level`` it came from (node, pipeline, workspace, or an overlay level).
    """
    pipeline_id: str = step["pipeline_id"]
    expected_nodes: dict = step["nodes"]

    connection = sqlite3.connect(f"file:{state_db}?mode=ro", uri=True)
    try:
        row = connection.execute(
            "SELECT agent_context_sources FROM runs WHERE id = ?", (run_id,)
        ).fetchone()
    finally:
        connection.close()
    if row is None:
        raise AssertionError(f"assert_run_context_sources: run {run_id!r} not found in state DB")
    recorded = json.loads(row[0] or "{}").get(pipeline_id, {})
    for node_id, expected in expected_nodes.items():
        field = recorded.get(node_id, {}).get("context_sources")
        if field is None:
            raise AssertionError(
                f"assert_run_context_sources: run {run_id!r} recorded no context_sources "
                f"for node {node_id!r}; recorded={recorded!r}"
            )
        if field.get("value") != expected["value"] or field.get("level") != expected["level"]:
            raise AssertionError(
                f"assert_run_context_sources: node {node_id!r} recorded {field!r}, "
                f"expected value={expected['value']!r} level={expected['level']!r}"
            )


async def step_wait_run_state(bus: EventBus, step: dict, run_id: str) -> None:
    expected: str = step["state"]
    timeout_s: float = float(step.get("timeout_s", _DEFAULT_RUN_TIMEOUT))
    await bus.wait_run_state(run_id, expected, timeout_s)


# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------


def _read_pipeline_yaml_id(yaml_path: Path) -> str | None:
    try:
        raw = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return None
        section = raw.get("pipeline")
        if not isinstance(section, dict):
            return None
        declared = section.get("id")
        return declared.strip() if isinstance(declared, str) and declared.strip() else None
    except (OSError, yaml.YAMLError):
        return None


def _query_node_output(
    state_db: Path,
    pipeline_yaml_id: str,
    node_short_id: str,
) -> str | None:
    if not state_db.is_file():
        return None
    try:
        conn = sqlite3.connect(str(state_db))
        conn.row_factory = sqlite3.Row
        try:
            row = conn.execute(
                "SELECT output FROM engine_node_executions "
                "WHERE pipeline_id = ? AND (node_id = ? OR short_id = ?) "
                "AND status = 'complete' "
                "ORDER BY started_at DESC LIMIT 1",
                (pipeline_yaml_id, node_short_id, node_short_id),
            ).fetchone()
        finally:
            conn.close()
        return row["output"] if row else None
    except sqlite3.Error:
        return None


# ---------------------------------------------------------------------------
# Server config + authentication helpers
# ---------------------------------------------------------------------------


def _resolve_server_config(repo_root: Path) -> tuple[str, str, Path]:
    """Read (server_url, workspace_path, state_db) from .artalized/dev.json."""
    dev_json = repo_root / ".artalized" / "dev.json"
    if dev_json.is_file():
        try:
            data = json.loads(dev_json.read_text(encoding="utf-8"))
            port = int(data.get("port", 8765))
            workspace = data["workspace_path"]
            state_db_str = data.get("state_db_path", str(_DEFAULT_STATE_DB))
            return f"ws://127.0.0.1:{port}", workspace, Path(state_db_str)
        except (KeyError, ValueError, json.JSONDecodeError, OSError):
            pass
    return _DEFAULT_WS_URL, str(repo_root / "demo"), _DEFAULT_STATE_DB


def _resolve_token_from_keyring() -> str | None:
    try:
        result = subprocess.run(
            [
                "secret-tool",
                "lookup",
                "account",
                "com.artalized.artalized_ui.secureStorage",
            ],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if result.returncode == 0 and result.stdout.strip():
            data = json.loads(result.stdout.strip())
            return data.get("artalized.session_token") or None
    except Exception:
        pass
    return None


async def _authenticate(ws: Any, token: str | None) -> None:
    # An empty token is sent in no-auth mode (sign-in optional); a no-auth server
    # binds an anonymous session and replies auth_ok. An auth-required server replies
    # auth_error, which surfaces below as an actionable message.
    await ws.send(json.dumps({"type": "resume", "session_token": token or ""}))
    resp = json.loads(await asyncio.wait_for(ws.recv(), timeout=10.0))
    if resp.get("type") != "auth_ok":
        msg = resp.get("error", "unknown error")
        raise RuntimeError(
            f"Authentication failed — {msg}. Log in via the Flutter UI and re-run "
            "(or start the server with --no-auth and pass --no-auth)."
        )


async def _find_pipeline_id(
    ws: Any,
    bus: EventBus,
    workspace_path: str,
    pipeline_config: str,
) -> str:
    """List registered pipelines and return the UUID for workspace+config."""
    await ws.send(json.dumps({"type": "list_pipelines"}))
    resp = await bus.wait_response("pipelines_list")
    for p in resp.get("pipelines", []):
        if (
            p["workspace_path"] == workspace_path
            and p["pipeline_config"] == pipeline_config
        ):
            return p["id"]
    raise RuntimeError(
        f"Pipeline not registered: workspace={workspace_path!r}, "
        f"config={pipeline_config!r}. Run demo/register.sh first."
    )


# ---------------------------------------------------------------------------
# Scenario discovery
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ScenarioRoot:
    """A directory tree to scan for scenario YAMLs, with its binding strategy.

    ``relative_path`` is resolved against ``repo_root`` — discovery never uses
    an absolute path literal (AC-001).

    ``layout`` selects how a discovered scenario binds to its registered
    pipeline config:
      - ``"nested"``: ``<root>/<pipeline>/tests/*.yaml``. The registered
        ``pipeline_config`` is inferred from the ``<pipeline>`` directory name
        (``.artalized/pipelines/<pipeline>.yaml``) unless the scenario declares
        an explicit ``pipeline:`` field, which then takes precedence. Existing
        demo scenarios omit the field, preserving REQ-PIPELINE-044 behaviour
        (AC-004).
      - ``"flat"``: ``<root>/*.yaml``. Each scenario MUST declare a ``pipeline:``
        field naming the registered ``pipeline_config`` to bind. A pack's
        ``pipeline.id`` / config name need not match the scenario filename, so
        neither directory- nor filename-inference is reliable here.
    """

    relative_path: Path
    layout: str


# The configurable discovery surface (AC-001). Append a ScenarioRoot here to
# extend e2e coverage to another pipeline tree — no other runner change needed.
_DEFAULT_SCENARIO_ROOTS: tuple[ScenarioRoot, ...] = (
    ScenarioRoot(Path("demo") / "pipelines", "nested"),
    ScenarioRoot(Path("packs") / "reference" / "tests", "flat"),
    ScenarioRoot(Path("packs") / "artalized" / "tests", "flat"),
)


@dataclass(frozen=True)
class DiscoveredScenario:
    """A scenario file plus the registered pipeline_config it binds to."""

    path: Path
    pipeline_config: str
    label: str


def _read_scenario_pipeline_field(yaml_path: Path) -> str | None:
    """Return the scenario's top-level ``pipeline:`` field, or None if absent."""
    try:
        raw = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        return None
    if not isinstance(raw, dict):
        return None
    value = raw.get("pipeline")
    return value.strip() if isinstance(value, str) and value.strip() else None


def _discover_nested(
    scan_root: Path,
    scenario_filter: str | None,
) -> list[DiscoveredScenario]:
    """Scan ``<scan_root>/<pipeline>/tests/*.yaml`` (demo layout)."""
    results: list[DiscoveredScenario] = []
    for pipeline_dir in sorted(scan_root.iterdir()):
        if not pipeline_dir.is_dir():
            continue
        tests_dir = pipeline_dir / "tests"
        if not tests_dir.is_dir():
            continue
        for yaml_file in sorted(tests_dir.glob("*.yaml")):
            if scenario_filter and yaml_file.stem != scenario_filter:
                continue
            declared = _read_scenario_pipeline_field(yaml_file)
            pipeline_config = declared or f".artalized/pipelines/{pipeline_dir.name}.yaml"
            results.append(
                DiscoveredScenario(
                    path=yaml_file,
                    pipeline_config=pipeline_config,
                    label=Path(pipeline_config).stem,
                )
            )
    return results


def _discover_flat(
    scan_root: Path,
    scenario_filter: str | None,
) -> list[DiscoveredScenario]:
    """Scan ``<scan_root>/*.yaml`` (pack layout); each scenario names its bind target."""
    results: list[DiscoveredScenario] = []
    for yaml_file in sorted(scan_root.glob("*.yaml")):
        if scenario_filter and yaml_file.stem != scenario_filter:
            continue
        declared = _read_scenario_pipeline_field(yaml_file)
        if not declared:
            raise RuntimeError(
                f"Scenario {yaml_file} omits the required 'pipeline:' field. "
                f"Flat scenario roots must name the registered pipeline config to "
                f"bind, e.g. 'pipeline: reference:pipelines/<name>.yaml'."
            )
        results.append(
            DiscoveredScenario(
                path=yaml_file,
                pipeline_config=declared,
                label=Path(declared).stem,
            )
        )
    return results


def _discover_scenarios(
    repo_root: Path,
    scenario_filter: str | None,
    roots: tuple[ScenarioRoot, ...] = _DEFAULT_SCENARIO_ROOTS,
) -> list[DiscoveredScenario]:
    """Discover scenarios across every configured root.

    Returns a list of :class:`DiscoveredScenario` sorted by
    (pipeline_config, filename), each carrying the registered ``pipeline_config``
    to bind. ``nested`` roots infer the config from the ``<pipeline>/tests/``
    directory name (unless the scenario declares an explicit ``pipeline:`` field);
    ``flat`` roots require the scenario's ``pipeline:`` field.

    Raises:
        RuntimeError: A scenario under a ``flat`` root omits the required
            ``pipeline:`` field, or a root declares an unknown layout.
    """
    results: list[DiscoveredScenario] = []
    for root in roots:
        scan_root = repo_root / root.relative_path
        if not scan_root.is_dir():
            continue
        if root.layout == "nested":
            results.extend(_discover_nested(scan_root, scenario_filter))
        elif root.layout == "flat":
            results.extend(_discover_flat(scan_root, scenario_filter))
        else:
            raise RuntimeError(
                f"Unknown scenario root layout {root.layout!r} for {scan_root}"
            )
    results.sort(key=lambda s: (s.pipeline_config, s.path.name))
    return results


# ---------------------------------------------------------------------------
# Scenario runner
# ---------------------------------------------------------------------------


async def run_scenario(
    ws: Any,
    bus: EventBus,
    scenario_path: Path,
    pipeline_config: str,
    workspace_path: str,
    state_db: Path,
) -> ScenarioResult:
    """Execute one scenario YAML file. Returns a ScenarioResult.

    ``pipeline_config`` is the registered pipeline config the scenario binds to
    (resolved during discovery from the scenario's ``pipeline:`` field or the
    demo ``<pipeline>/tests/`` directory name).
    """
    with scenario_path.open(encoding="utf-8") as fh:
        scenario = yaml.safe_load(fh)

    name: str = scenario.get("name") or scenario_path.stem
    binding_profile: str | None = scenario.get("agent")
    steps: list[dict] = scenario.get("steps") or []

    bus.reset()

    pipeline_id = await _find_pipeline_id(ws, bus, workspace_path, pipeline_config)
    run_id: str | None = None
    start_time = time.monotonic()

    for step_dict in steps:
        if not isinstance(step_dict, dict) or not step_dict:
            continue
        step_type, step_data = next(iter(step_dict.items()))
        if step_data is None:
            step_data = {}

        step_start = time.monotonic()

        try:
            if step_type == "trigger":
                run_id = await step_trigger(ws, bus, step_data, pipeline_id, binding_profile)
            elif step_type == "wait_state":
                await step_wait_state(bus, step_data)
            elif step_type == "hitl_send":
                if run_id is None:
                    raise RuntimeError("hitl_send step reached before trigger")
                await step_hitl_send(ws, bus, step_data, run_id)
            elif step_type == "hitl_accept":
                if run_id is None:
                    raise RuntimeError("hitl_accept step reached before trigger")
                await step_hitl_accept(ws, bus, step_data, run_id)
            elif step_type == "hitl_choice":
                if run_id is None:
                    raise RuntimeError("hitl_choice step reached before trigger")
                await step_hitl_choice(ws, bus, step_data, run_id)
            elif step_type == "assert_state":
                await step_assert_state(bus, step_data)
            elif step_type == "assert_output":
                await step_assert_output(step_data, state_db, workspace_path, pipeline_config)
            elif step_type == "wait_run_state":
                if run_id is None:
                    raise RuntimeError("wait_run_state step reached before trigger")
                await step_wait_run_state(bus, step_data, run_id)
            elif step_type == "assert_run_overlays":
                if run_id is None:
                    raise RuntimeError("assert_run_overlays step reached before trigger")
                await step_assert_run_overlays(step_data, state_db, run_id)
            elif step_type == "assert_run_context_sources":
                if run_id is None:
                    raise RuntimeError("assert_run_context_sources step reached before trigger")
                await step_assert_run_context_sources(step_data, state_db, run_id)
            else:
                raise RuntimeError(f"Unknown step type: {step_type!r}")

        except asyncio.TimeoutError:
            elapsed = time.monotonic() - step_start
            node = step_data.get("node") if isinstance(step_data, dict) else None
            expected = step_data.get("state") or "timeout"
            if step_type == "wait_run_state":
                observed = bus.get_run_state(run_id) if run_id else None
            else:
                observed = bus.get_node_state(node) if node else None
            return ScenarioResult(
                name=name,
                passed=False,
                failure=StepFailure(
                    step_type=step_type,
                    node=node,
                    expected=expected,
                    observed=observed,
                    elapsed_s=elapsed,
                    detail=f"timed out after {elapsed:.1f}s",
                ),
                duration_s=time.monotonic() - start_time,
            )

        except AssertionError as exc:
            elapsed = time.monotonic() - step_start
            node = step_data.get("node") if isinstance(step_data, dict) else None
            expected = step_data.get("state") or step_data.get("contains") or "assertion"
            observed = bus.get_node_state(node) if node else None
            return ScenarioResult(
                name=name,
                passed=False,
                failure=StepFailure(
                    step_type=step_type,
                    node=node,
                    expected=expected,
                    observed=observed,
                    elapsed_s=elapsed,
                    detail=str(exc),
                ),
                duration_s=time.monotonic() - start_time,
            )

        except RuntimeError as exc:
            elapsed = time.monotonic() - step_start
            node = step_data.get("node") if isinstance(step_data, dict) else None
            return ScenarioResult(
                name=name,
                passed=False,
                failure=StepFailure(
                    step_type=step_type,
                    node=node,
                    expected="n/a",
                    observed=None,
                    elapsed_s=elapsed,
                    detail=str(exc),
                ),
                duration_s=time.monotonic() - start_time,
            )

    return ScenarioResult(
        name=name,
        passed=True,
        duration_s=time.monotonic() - start_time,
    )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


async def _main(args: argparse.Namespace) -> int:
    try:
        import websockets
        import websockets.exceptions
    except ImportError:
        print(
            "ERROR: websockets package not installed. "
            "Run from server/ directory: uv run python ../demo/run_tests.py",
            file=sys.stderr,
        )
        return 1

    repo_root = Path(__file__).resolve().parent.parent

    server_url, workspace_path, state_db = _resolve_server_config(repo_root)
    if args.url:
        server_url = args.url
    if args.state_db:
        state_db = Path(args.state_db)
    if args.workspace:
        workspace_path = args.workspace

    token = args.token or _resolve_token_from_keyring()
    if not token and not args.no_auth:
        print(
            "ERROR: No session token found.\n"
            "Log in via the Flutter UI, or pass --token <token> "
            "(or run against a --no-auth server with --no-auth).",
            file=sys.stderr,
        )
        return 1

    try:
        scenarios = _discover_scenarios(repo_root, args.scenario)
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    if not scenarios:
        filter_note = f" matching --scenario {args.scenario!r}" if args.scenario else ""
        print(f"No test scenarios found{filter_note}.", file=sys.stderr)
        return 1

    print(f"Running {len(scenarios)} scenario(s) against {server_url}")
    print()

    results: list[ScenarioResult] = []

    try:
        for scenario in scenarios:
            print(f"  Running: {scenario.path.stem} ({scenario.label})")
            # Fresh connection + bus per scenario. The server keeps run and
            # pipeline subscriptions per connection and the HitlPoller fans
            # pending items out to every open connection each cycle; a single
            # long-lived connection therefore accumulates other scenarios'
            # subscriptions and in-flight broadcasts. Isolating each scenario
            # on its own connection keeps event state clean across the suite.
            async with websockets.connect(server_url) as ws:
                await _authenticate(ws, token)

                bus = EventBus()
                recv_task = asyncio.create_task(receive_loop(ws, bus))

                try:
                    result = await run_scenario(
                        ws=ws,
                        bus=bus,
                        scenario_path=scenario.path,
                        pipeline_config=scenario.pipeline_config,
                        workspace_path=workspace_path,
                        state_db=state_db,
                    )
                finally:
                    recv_task.cancel()
                    try:
                        await recv_task
                    except asyncio.CancelledError:
                        pass

            results.append(result)

    except (OSError, websockets.exceptions.WebSocketException) as exc:
        print(f"ERROR: Cannot connect to {server_url}: {exc}", file=sys.stderr)
        return 1
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    # Print summary report
    passed = sum(1 for r in results if r.passed)
    total = len(results)
    print()
    print("Results:")
    for r in results:
        print(r.format_line())
    print()
    if passed == total:
        print(f"{passed}/{total} scenarios passed.")
        return 0
    else:
        print(f"{passed}/{total} scenarios passed. {total - passed} failed.")
        return 1


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Autonomous e2e test runner for Artalized demo scenarios",
    )
    parser.add_argument(
        "--url",
        default=None,
        metavar="URL",
        help=f"WebSocket server URL (default: read from .artalized/dev.json or {_DEFAULT_WS_URL})",
    )
    parser.add_argument(
        "--token",
        default=None,
        metavar="TOKEN",
        help="Session token (default: read from system keyring)",
    )
    parser.add_argument(
        "--workspace",
        default=None,
        metavar="PATH",
        help="Demo workspace path (default: read from .artalized/dev.json)",
    )
    parser.add_argument(
        "--state-db",
        default=None,
        metavar="PATH",
        help=f"State DB path for assert_output (default: {_DEFAULT_STATE_DB})",
    )
    parser.add_argument(
        "--scenario",
        default=None,
        metavar="NAME",
        help="Run only the scenario whose filename stem matches NAME",
    )
    parser.add_argument(
        "--no-auth",
        action="store_true",
        help=(
            "No-auth mode: do not require a session token. The server must be started "
            "with --no-auth so it accepts the anonymous resume. Unblocks automated e2e "
            "runs with no prior UI login."
        ),
    )
    args = parser.parse_args()
    sys.exit(asyncio.run(_main(args)))


if __name__ == "__main__":
    main()
