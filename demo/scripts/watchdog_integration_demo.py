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

"""Show the watchdog integration hand-off end to end (REQ-PIPELINE-123).

Triggers the demo ``agent-watchdog-integration`` pipeline on a running demo server, waits for the
run, reads ``runs.get`` and prints the recovered node's integration line:

    started run <id> (<final status>)   the server started the integration pipeline
    not started: <reason>               it did not, and why

The integration pipeline starts only when the operator setting ``watchdog_integration`` is on, so
"not started" is a valid answer and the script exits 0 for both. Set
``"watchdog_integration": true`` in ``.artalized/server.json`` and restart the server to see the
started case. Trusted development only: the production integration merges into real remotes.

Usage:
    python demo/scripts/watchdog_integration_demo.py \\
        [--url ws://127.0.0.1:8765] [--session-token <token>] [--timeout 120]

The trigger, watch and ``runs.get`` calls reuse ``demo/scripts/trigger_and_watch.py``.
"""

import argparse
import asyncio
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import trigger_and_watch as watcher  # noqa: E402

_PIPELINE_CONFIG = "agent-watchdog-integration.yaml"
_POLL_SECONDS = 0.5
_ENABLE_HINT = (
    'Set "watchdog_integration": true in .artalized/server.json and restart the server to start it.'
)
_DECIDED_STATUSES = frozenset({"started", "not_started"})


def find_integration(run: dict[str, Any]) -> dict | None:
    """Return the integration object of the run's recovered node run, or None when none has one.

    Only a node run recovered by a proven repair carries an integration object, so no node id is
    needed (and a node's id in ``runs.get`` is its UUID storage key, not its YAML name).
    """
    found = None
    for node_run in run.get("node_runs", []):
        if node_run.get("integration"):
            found = node_run["integration"]
    return found


def format_integration_line(integration: dict | None, integration_status: str | None) -> list[str]:
    """Render the recovered node's integration as the demo's output lines.

    *integration_status* is the final status of the started integration run, when one started.
    """
    if integration is None:
        return ["not started: the recovered node run carries no integration"]
    if integration.get("status") == "started":
        status = integration_status or "running"
        return [f"started run {integration.get('integration_run_id')} ({status})"]
    reason = integration.get("reason") or "no reason recorded"
    lines = [f"not started: {reason}"]
    if "watchdog_integration" in reason:
        lines.append(_ENABLE_HINT)
    return lines


async def _get_run(ws: Any, run_id: str, project_id: str) -> dict:
    resp = await ws.call({"type": "runs.get", "run_id": run_id, "project_id": project_id}, "run")
    if resp.get("type") != "run":
        raise RuntimeError(f"runs.get failed: {resp}")
    return resp["run"]


async def wait_for_decision(ws: Any, run_id: str, project_id: str, timeout: float) -> dict | None:
    """Poll the run until its recovered node's integration is decided; return the object.

    The decision is made after the run's terminal transition, so it is not part of the run's
    pushes. Returns the last object read (possibly ``starting`` or None) when *timeout* elapses.
    """
    loop = asyncio.get_event_loop()
    deadline = loop.time() + timeout
    integration = None
    while True:
        integration = find_integration(await _get_run(ws, run_id, project_id))
        if (integration is not None and integration.get("status") in _DECIDED_STATUSES) or (
            loop.time() >= deadline
        ):
            return integration
        await asyncio.sleep(_POLL_SECONDS)


async def wait_for_final_status(
    ws: Any, run_id: str, project_id: str, timeout: float
) -> str | None:
    """Poll the integration run until it reaches a terminal status; return the last status."""
    loop = asyncio.get_event_loop()
    deadline = loop.time() + timeout
    status = None
    while True:
        status = (await _get_run(ws, run_id, project_id)).get("status")
        if status in watcher._TERMINAL_RUN_STATUSES or loop.time() >= deadline:
            return status
        await asyncio.sleep(_POLL_SECONDS)


async def run_demo(args: argparse.Namespace) -> int:
    try:
        import websockets
    except ImportError:
        print(
            "ERROR: websockets package not installed. Run: pip install websockets", file=sys.stderr
        )
        return 1

    async with websockets.connect(args.url) as raw_ws, watcher.Connection(raw_ws) as ws:
        await watcher.authenticate(ws, args.session_token)
        pipeline_id = await watcher.resolve_pipeline_id(ws, pipeline_config=_PIPELINE_CONFIG)
        run_id = await watcher.trigger_run(ws, pipeline_id)
        print(f"Triggered {_PIPELINE_CONFIG} -> run {run_id}")
        summary = await watcher.watch_run(
            ws,
            run_id,
            pipeline_id=pipeline_id,
            pipeline_config=_PIPELINE_CONFIG,
            timeout=args.timeout,
        )
        print(f"Final status: {summary['final_status']}")
        if summary["final_status"] != "completed":
            print(
                f"ERROR: expected the repaired run to complete, got {summary['final_status']}",
                file=sys.stderr,
            )
            return 1

        project_id = await watcher._resolve_project_id_for_pipeline(
            ws, pipeline_id, pipeline_config=_PIPELINE_CONFIG
        )
        integration = await wait_for_decision(ws, run_id, project_id, args.timeout)
        integration_status = None
        if integration is not None and integration.get("status") == "started":
            integration_status = await wait_for_final_status(
                ws, integration["integration_run_id"], project_id, args.timeout
            )
        print(
            f"Recovered node integration ({integration.get('pipeline') if integration else 'none'}):"
        )
        print(
            "\n".join(
                f"  {line}" for line in format_integration_line(integration, integration_status)
            )
        )
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Show the watchdog integration hand-off end to end"
    )
    parser.add_argument(
        "--url", help="WebSocket address the demo server listens on", default="ws://127.0.0.1:8765"
    )
    parser.add_argument("--session-token", default="", help='Session token ("" for --no-auth)')
    parser.add_argument("--timeout", type=float, default=120.0, help="Max seconds per wait")
    args = parser.parse_args()
    try:
        exit_code = asyncio.run(run_demo(args))
    except TimeoutError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        exit_code = 1
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
