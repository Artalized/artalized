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

"""Run-seeding WebSocket client: trigger a pipeline, watch it, react to HITL.

Connects to the Artalized server, authenticates, triggers a registered
pipeline, subscribes at **run scope** to the run it just started, and prints
every ``run_state_changed`` / ``node_run_state_changed`` transition scoped to
that run only.

Run-scoped watching is not optional. A pipeline-scope subscription replays
older runs' last-known state, which is easy to mistake for the live result
(see ``demo/run_tests.py``'s ``EventBus`` for the same trap). ``hitl.pending``
is worse: the server's HITL poller re-broadcasts every pending item, across
every run, to every connection on each cycle — so this client also filters
every incoming push to ``run_id`` before acting on it, not just at
subscribe time. That same re-broadcast is why a plain send-then-recv over the
raw connection is unsafe here: an unrelated push can land between a request
and its reply on the very same socket. ``Connection`` below demultiplexes the
stream so request/response calls and unsolicited pushes never collide — the
same problem ``demo/run_tests.py``'s ``EventBus`` solves, in miniature.

Reaching the pipeline's first HITL gate is handled per ``--on-hitl``:
  - ``cancel`` (default) — issue a clean ``runs.cancel`` and exit 0. Proves
    every automated node up to the gate actually ran, with no risk of
    tripping a side-effecting node beyond it.
  - ``accept`` — answer the gate via ``hitl.respond.accept`` (an empty
    dialogue response) and keep watching for further transitions.
  - ``stop`` — leave the gate open and exit without cancelling.

Usage:
    python demo/scripts/trigger_and_watch.py \\
        --pipeline-config development.yaml \\
        [--url ws://127.0.0.1:8765]          \\
        [--session-token <token>]            \\
        [--inputs '{"key": "value"}']        \\
        [--binding-profile mock]             \\
        [--timeout 120]                      \\
        [--on-hitl cancel|accept|stop]       \\
        [--json]

Authentication: --session-token defaults to "", which is what a server
started with --no-auth accepts (it binds an anonymous session). An
auth-required server rejects an empty token.

Also importable as a library — ``Connection``, ``resolve_pipeline_id``,
``trigger_run``, and ``watch_run`` are plain coroutines with no dependency on
argparse or stdout, so other verification tooling (e.g. the client
repository's MCP payload probe) can seed and observe a run without
opening a second WebSocket client:

    async with websockets.connect(url) as raw_ws, Connection(raw_ws) as ws:
        await authenticate(ws, "")
        pipeline_id = await resolve_pipeline_id(ws, pipeline_config="development.yaml")
        run_id = await trigger_run(ws, pipeline_id, inputs={...})
        summary = await watch_run(ws, run_id, pipeline_id=pipeline_id)
"""

import argparse
import asyncio
import json
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

_DEFAULT_URL = "ws://127.0.0.1:8765"
_DEFAULT_TIMEOUT = 120.0
_RESPONSE_TIMEOUT = 10.0
_TERMINAL_RUN_STATUSES = frozenset({"completed", "failed", "cancelled", "incomplete"})

# Event callback invoked with every scoped push as it arrives; used to stream
# `--json` output without coupling watch_run itself to stdout.
EventSink = Callable[[dict], None]


class Connection:
    """Demultiplexes one WebSocket connection's incoming frames.

    Request/response calls (``list_pipelines``, ``runs.cancel``, ...) and
    unsolicited scoped pushes (``run_state_changed``,
    ``node_run_state_changed``, ``hitl.pending``) share one ordered stream.
    A background reader task dispatches every incoming frame either to the
    FIFO queue registered for its ``type`` (see ``call()``) or, when nothing
    is waiting on that type, to ``events`` — so a push that lands between a
    request and its reply is never mistaken for that reply, and is never
    dropped either.
    """

    def __init__(self, ws: Any) -> None:
        self._ws = ws
        self._waiters: dict[str, list[asyncio.Queue]] = {}
        self._events: asyncio.Queue = asyncio.Queue()
        self._reader_task: asyncio.Task | None = None

    async def __aenter__(self) -> "Connection":
        self._reader_task = asyncio.create_task(self._read_loop())
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        if self._reader_task is None:
            return
        self._reader_task.cancel()
        try:
            await self._reader_task
        except (asyncio.CancelledError, Exception):
            pass

    async def _read_loop(self) -> None:
        async for raw in self._ws:
            msg = json.loads(raw)
            queues = self._waiters.get(msg.get("type"))
            if queues:
                queues.pop(0).put_nowait(msg)
                if not queues:
                    del self._waiters[msg["type"]]
                continue
            await self._events.put(msg)

    async def send(self, message: dict) -> None:
        await self._ws.send(json.dumps(message))

    async def call(self, message: dict, *ok_types: str, timeout: float = _RESPONSE_TIMEOUT) -> dict:
        """Send *message* and return the first reply matching one of *ok_types*.

        Always also matches ``"error"``, so a server rejection surfaces as
        the call's result (inspect ``resp["type"]``) rather than a timeout.
        """
        wait_types = (*ok_types, "error")
        q: asyncio.Queue = asyncio.Queue()
        for t in wait_types:
            self._waiters.setdefault(t, []).append(q)
        try:
            await self.send(message)
            try:
                return await asyncio.wait_for(q.get(), timeout=timeout)
            except asyncio.TimeoutError:
                # REQ-PIPELINE-107 bug-013: name the request that went
                # unanswered rather than surfacing a bare TimeoutError.
                raise TimeoutError(
                    f"server did not answer {message.get('type')!r} within {timeout:.0f}s"
                ) from None
        finally:
            for t in wait_types:
                queues = self._waiters.get(t, [])
                if q in queues:
                    queues.remove(q)
                if not queues:
                    self._waiters.pop(t, None)

    async def next_event(self, timeout: float) -> dict:
        """Return the next push not claimed by a pending call() — FIFO order."""
        return await asyncio.wait_for(self._events.get(), timeout=timeout)


async def authenticate(ws: Connection, session_token: str, timeout: float = _RESPONSE_TIMEOUT) -> None:
    """Authenticate the connection. An empty token is what --no-auth accepts."""
    resp = await ws.call({"type": "resume", "session_token": session_token}, "auth_ok", timeout=timeout)
    if resp.get("type") != "auth_ok":
        raise RuntimeError(f"Authentication failed: {resp}")


async def resolve_pipeline_id(
    ws: Connection,
    *,
    pipeline_id: str | None = None,
    pipeline_config: str | None = None,
    timeout: float = _RESPONSE_TIMEOUT,
) -> str:
    """Return a triggerable pipeline id.

    Pass ``pipeline_id`` straight through, or resolve ``pipeline_config``
    (e.g. ``"development.yaml"``) through ``list_pipelines`` — the same
    registered-config lookup ``demo/run_tests.py:_find_pipeline_id``
    performs, minus its ``workspace_path`` filter: this client has no fixed
    workspace of its own, so a config name that matches more than one
    registered pipeline is reported as ambiguous rather than guessed at.
    Matching is by basename: the server's ``pipeline_config`` field is a
    path relative to the registering pack/workspace (e.g.
    ``.artalized/pipelines/development.yaml``), which a caller of this
    client has no reason to know — only the file name it was told to
    register.
    """
    if pipeline_id:
        return pipeline_id
    if not pipeline_config:
        raise ValueError("either pipeline_id or pipeline_config must be provided")

    # REQ-PIPELINE-107 bug-013: ask only for pipelines of this name; listing
    # the whole registry outlived the response timeout under load.
    resp = await ws.call(
        {"type": "list_pipelines", "name": Path(pipeline_config).stem},
        "pipelines_list",
        timeout=timeout,
    )
    if resp.get("type") != "pipelines_list":
        raise RuntimeError(f"list_pipelines failed: {resp}")

    matches = [
        p
        for p in resp.get("pipelines", [])
        if Path(p.get("pipeline_config", "")).name == pipeline_config
    ]
    if not matches:
        raise RuntimeError(
            f"Pipeline not registered: pipeline_config={pipeline_config!r}. "
            "Run demo/register.sh first."
        )
    if len(matches) > 1:
        raise RuntimeError(
            f"Ambiguous pipeline_config={pipeline_config!r}: matched "
            f"{len(matches)} registered pipelines across workspaces; pass "
            "--pipeline-id instead."
        )
    return matches[0]["id"]


async def trigger_run(
    ws: Connection,
    pipeline_id: str,
    inputs: dict | None = None,
    binding_profile: str | None = None,
    *,
    timeout: float = _RESPONSE_TIMEOUT,
) -> str:
    """Trigger *pipeline_id* and subscribe at run scope to the run it starts.

    Returns the run id. Subscribing here, immediately after
    ``pipeline_triggered``, mirrors ``demo/run_tests.py:step_trigger`` — the
    server replays the run's current run-level and node-level state on
    subscribe, so a caller of ``watch_run`` never misses a transition that
    landed in the brief window between trigger and subscribe.
    """
    msg: dict[str, Any] = {
        "type": "trigger_pipeline",
        "pipeline_id": pipeline_id,
        "inputs": inputs or {},
    }
    if binding_profile:
        msg["binding_profile"] = binding_profile
    resp = await ws.call(msg, "pipeline_triggered", timeout=timeout)
    if resp.get("type") != "pipeline_triggered":
        raise RuntimeError(f"trigger_pipeline failed: {resp}")
    run_id: str = resp["run_id"]

    resp = await ws.call(
        {"type": "runs.subscribe", "scope": "run", "scope_id": run_id},
        "runs_subscribed",
        timeout=timeout,
    )
    if resp.get("type") != "runs_subscribed":
        raise RuntimeError(f"runs.subscribe failed: {resp}")

    return run_id


async def _resolve_project_id_for_pipeline(
    ws: Connection,
    pipeline_id: str,
    timeout: float = _RESPONSE_TIMEOUT,
    *,
    pipeline_config: str | None = None,
) -> str:
    """Resolve the project id owning *pipeline_id*'s workspace.

    ``runs.cancel`` requires ``project_id`` (it uses the same project-scope
    guard as ``runs.get``/``runs.dag``), but nothing else this client does
    needs it, so it is resolved lazily — only when an ``--on-hitl cancel``
    actually fires — via the same workspace_path join
    ``demo/scripts/addon_capability_demo.py:_resolve_workspace_path`` uses in
    the other direction. A known ``pipeline_config`` narrows that lookup to
    pipelines of its name (REQ-PIPELINE-107 bug-013).
    """
    lookup: dict[str, Any] = {"type": "list_pipelines"}
    if pipeline_config:
        lookup["name"] = Path(pipeline_config).stem
    resp = await ws.call(lookup, "pipelines_list", timeout=timeout)
    workspace_path = next(
        (p.get("workspace_path") for p in resp.get("pipelines", []) if p.get("id") == pipeline_id),
        None,
    )
    if workspace_path is None:
        raise RuntimeError(f"Cannot resolve workspace for pipeline_id={pipeline_id!r}")

    resp = await ws.call({"type": "list_projects"}, "projects_list", timeout=timeout)
    project_id = next(
        (p.get("id") for p in resp.get("projects", []) if p.get("workspace_path") == workspace_path),
        None,
    )
    if project_id is None:
        raise RuntimeError(f"Cannot resolve project for workspace_path={workspace_path!r}")
    return project_id


async def _cancel_run(
    ws: Connection, run_id: str, project_id: str, timeout: float = _RESPONSE_TIMEOUT
) -> None:
    resp = await ws.call(
        {"type": "runs.cancel", "run_id": run_id, "project_id": project_id},
        "runs.cancel_ok",
        timeout=timeout,
    )
    if resp.get("type") != "runs.cancel_ok":
        raise RuntimeError(f"runs.cancel failed: {resp}")


async def _accept_hitl_gate(ws: Connection, gate: dict, timeout: float = _RESPONSE_TIMEOUT) -> None:
    resp = await ws.call(
        {
            "type": "hitl.respond.accept",
            "run_id": gate["run_id"],
            "node_run_id": gate["node_run_id"],
            "turn_index": gate.get("turn_index", 0),
        },
        "hitl.respond.accept_ok",
        timeout=timeout,
    )
    if resp.get("type") != "hitl.respond.accept_ok":
        raise RuntimeError(f"hitl.respond.accept failed: {resp}")


async def watch_run(
    ws: Connection,
    run_id: str,
    *,
    pipeline_id: str | None = None,
    pipeline_config: str | None = None,
    on_hitl: str = "cancel",
    timeout: float = _DEFAULT_TIMEOUT,
    emit: EventSink | None = None,
) -> dict[str, Any]:
    """Collect ``run_id``'s scoped state changes until a terminal outcome.

    Consumes ``run_state_changed`` / ``node_run_state_changed`` pushes and
    ``hitl.pending`` broadcasts, filtering every one of them to ``run_id``
    (see module docstring — the HITL poller re-broadcast is not scoped
    server-side). Every scoped event is appended to the returned summary's
    ``events`` list and, if *emit* is given, passed to it as it arrives.

    Each ``hitl.pending`` gate is handled once (by ``node_run_id``) per
    ``on_hitl``:
      - ``"cancel"`` — cancel the run and return immediately.
      - ``"accept"`` — answer the gate and keep watching.
      - ``"stop"`` — return immediately, leaving the gate open.
    ``on_hitl="cancel"`` requires *pipeline_id* (to resolve the project id
    ``runs.cancel`` needs).

    Returns ``{"run_id", "final_status", "events", "hitl_gate"}`` —
    ``final_status`` is the terminal run status when the run finished on its
    own, ``"cancelled"``/``"stopped"`` when this call ended the watch at a
    gate, or ``None`` if the timeout elapsed with the run still in progress
    (this function never raises on timeout — it hands the ambiguity back to
    the caller instead).
    """
    if on_hitl not in ("cancel", "accept", "stop"):
        raise ValueError(f"on_hitl must be 'cancel', 'accept', or 'stop', got {on_hitl!r}")
    if on_hitl == "cancel" and pipeline_id is None:
        raise ValueError("on_hitl='cancel' requires pipeline_id to resolve the owning project")

    deadline = asyncio.get_event_loop().time() + timeout
    events: list[dict] = []
    handled_gates: set[str] = set()
    hitl_gate: dict | None = None
    final_status: str | None = None

    while True:
        remaining = deadline - asyncio.get_event_loop().time()
        if remaining <= 0:
            break
        try:
            msg = await ws.next_event(remaining)
        except asyncio.TimeoutError:
            break
        if msg.get("run_id") != run_id:
            continue
        msg_type = msg.get("type")

        if msg_type in ("run_state_changed", "node_run_state_changed"):
            events.append(msg)
            if emit:
                emit(msg)
            if msg_type == "run_state_changed" and msg.get("status") in _TERMINAL_RUN_STATUSES:
                final_status = msg["status"]
                break
        elif msg_type == "hitl.pending":
            node_run_id = msg.get("node_run_id")
            if node_run_id in handled_gates:
                continue  # Poller re-broadcast of an already-actioned gate.
            handled_gates.add(node_run_id)
            hitl_gate = msg
            events.append(msg)
            if emit:
                emit(msg)

            if on_hitl == "stop":
                final_status = "stopped"
                break
            if on_hitl == "cancel":
                assert pipeline_id is not None  # enforced above
                project_id = await _resolve_project_id_for_pipeline(
                    ws, pipeline_id, pipeline_config=pipeline_config
                )
                await _cancel_run(ws, run_id, project_id)
                final_status = "cancelled"
                break
            await _accept_hitl_gate(ws, msg)
            # on_hitl == "accept": keep watching.

    return {
        "run_id": run_id,
        "final_status": final_status,
        "events": events,
        "hitl_gate": hitl_gate,
    }


def _format_usage_suffix(msg: dict) -> str:
    """Format the REQ-PIPELINE-076 usage fields carried on a
    ``node_run_state_changed`` frame, or "" when there is nothing to add.

    Mirrors the run monitor's absent-vs-zero rule (AC-005): an unreported
    figure prints as ``none`` rather than being silently dropped or shown
    as ``0`` -- a headless caller must be able to see "this tool reported
    nothing" as clearly as the UI does. The whole suffix is omitted only
    when the frame carries no `usage` object at all (a server build that
    predates the field), which is different from every figure inside it
    being explicitly null.
    """
    usage = msg.get("usage")
    if not isinstance(usage, dict):
        return ""

    def fig(key: str) -> str:
        value = usage.get(key)
        return "none" if value is None else str(value)

    cost = usage.get("reported_cost")
    cost_str = "none" if cost is None else f"${cost:.4f}"
    served_model = msg.get("served_model")
    served_model_str = served_model if served_model is not None else "none"
    return (
        f" usage[in={fig('input_tokens')} out={fig('output_tokens')} "
        f"cache_creation={fig('cache_creation_tokens')} "
        f"cache_read={fig('cache_read_tokens')} "
        f"thinking={fig('thinking_tokens')} cost={cost_str} "
        f"model={served_model_str}]"
    )


def _format_invocation(invocation: dict) -> str:
    """Format one REQ-PIPELINE-082 `node_run_usage` ledger row.

    Mirrors `_format_usage_suffix`'s absent-vs-zero rule (AC-002): an
    invocation whose AI tool reported no usage at all (`usage_reported:
    false`) prints "not reported" for every figure, distinct from a
    measured zero, exactly as the run monitor's Invocations sub-section
    renders it (REQ-PIPELINE-082 AC-004).
    """
    usage = invocation.get("usage") if invocation.get("usage_reported") else None

    def fig(key: str) -> str:
        if usage is None:
            return "not reported"
        value = usage.get(key)
        return "none" if value is None else str(value)

    if usage is None:
        cost_str = "not reported"
    else:
        cost = usage.get("reported_cost")
        cost_str = "none" if cost is None else f"${cost:.4f}"
    served_model = invocation.get("served_model")
    served_model_str = served_model if served_model is not None else "none"
    return (
        f"  attempt={invocation.get('attempt_number')} "
        f"kind={invocation.get('invocation_kind')} "
        f"outcome={invocation.get('outcome_status')} "
        f"in={fig('input_tokens')} out={fig('output_tokens')} "
        f"cost={cost_str} model={served_model_str}"
    )


def _format_event(msg: dict) -> str:
    msg_type = msg.get("type")
    if msg_type == "run_state_changed":
        return f"[run]  status={msg.get('status')}"
    if msg_type == "node_run_state_changed":
        node = msg.get("short_id") or msg.get("node_id")
        # REQ-PIPELINE-076 AC-005: printed verbatim, headless-parity with the
        # UI's per-node Usage section -- an absent figure reads "none", never
        # a false "0".
        usage_suffix = _format_usage_suffix(msg)
        lines = [
            f"[node] {node}={msg.get('status')} ({msg.get('node_name')}){usage_suffix}"
        ]
        # REQ-PIPELINE-082 AC-004: this node run's own ledger rows, one per
        # AI-tool invocation attempt -- printed so a headless caller sees the
        # same per-attempt breakdown the run monitor's Invocations
        # sub-section renders, without a second `runs.get` round trip.
        invocations = msg.get("invocations")
        if isinstance(invocations, list) and len(invocations) > 1:
            invocation_count = msg.get("invocation_count", len(invocations))
            lines.append(f"  invocations: {invocation_count}")
            lines.extend(_format_invocation(inv) for inv in invocations)
        return "\n".join(lines)
    if msg_type == "hitl.pending":
        node = msg.get("short_id") or msg.get("node_id")
        return f"[hitl] gate open at node {node!r} ({msg.get('node_label')})"
    return f"[{msg_type}] {msg}"


async def _run(args: argparse.Namespace) -> int:
    try:
        import websockets
    except ImportError:
        print("ERROR: websockets package not installed. Run: pip install websockets", file=sys.stderr)
        sys.exit(1)

    inputs: dict = json.loads(args.inputs) if args.inputs else {}

    async with websockets.connect(args.url) as raw_ws, Connection(raw_ws) as ws:
        await authenticate(ws, args.session_token)

        pipeline_id = await resolve_pipeline_id(
            ws, pipeline_id=args.pipeline_id, pipeline_config=args.pipeline_config
        )
        run_id = await trigger_run(
            ws, pipeline_id, inputs=inputs, binding_profile=args.binding_profile
        )
        if not args.json:
            print(f"Triggered pipeline {pipeline_id} -> run {run_id}")

        def emit(msg: dict) -> None:
            if args.json:
                print(json.dumps(msg))
            else:
                print(_format_event(msg))

        summary = await watch_run(
            ws,
            run_id,
            pipeline_id=pipeline_id,
            pipeline_config=args.pipeline_config,
            on_hitl=args.on_hitl,
            timeout=args.timeout,
            emit=emit,
        )

    if args.json:
        print(json.dumps({"type": "summary", **summary}))
    else:
        print(f"Final status: {summary['final_status']}")

    if summary["final_status"] == "failed":
        return 1
    if summary["final_status"] is None:
        print(f"ERROR: timed out after {args.timeout}s waiting on run {run_id}", file=sys.stderr)
        return 1
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Trigger a pipeline and watch its run, run-scoped")
    parser.add_argument("--url", default=_DEFAULT_URL, help="Server WebSocket URL")
    parser.add_argument("--session-token", default="", help="Session token (\"\" for --no-auth)")

    pipeline_group = parser.add_mutually_exclusive_group(required=True)
    pipeline_group.add_argument("--pipeline-id", default=None, help="Registered pipeline UUID")
    pipeline_group.add_argument(
        "--pipeline-config", default=None, help="Registered pipeline config name, e.g. development.yaml"
    )

    parser.add_argument("--inputs", default=None, help="JSON object of trigger inputs")
    parser.add_argument("--binding-profile", default=None, help="Binding profile override for this run")
    parser.add_argument("--timeout", type=float, default=_DEFAULT_TIMEOUT, help="Max seconds to watch")
    parser.add_argument(
        "--on-hitl",
        choices=("cancel", "accept", "stop"),
        default="cancel",
        help=(
            "Action on reaching a HITL gate: cancel the run (default), accept it and keep "
            "watching, or stop and leave it open."
        ),
    )
    parser.add_argument(
        "--json", action="store_true", help="Emit one JSON object per event plus a final summary"
    )
    args = parser.parse_args()

    try:
        exit_code = asyncio.run(_run(args))
    except TimeoutError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        exit_code = 1
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
