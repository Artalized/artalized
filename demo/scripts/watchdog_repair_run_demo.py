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

"""Demo client for opening an Agent Watchdog repair run from its failed node (REQ-UI-116).

Drives the same public verbs the run monitor uses against a running demo server:

  1. Trigger `example-watchdog-repair` (the reference pipeline whose `deploy` node always fails and
     whose watchdog is bound to a repair pipeline) and wait for the run to finish.
  2. Read `runs.dag` and list the `deploy` node's `repair_runs`: one entry per recovery attempt,
     kept apart from `sub_run_scopes`.
  3. Open the repair run with a scoped `runs.dag` and print the repair pipeline's nodes.

The same walk from a terminal, given the printed run id:

    artalized runs repair <run_id> deploy

Usage:
    python demo/scripts/watchdog_repair_run_demo.py --no-auth
    python demo/scripts/watchdog_repair_run_demo.py --session-token <token> [--url ws://127.0.0.1:8765]
"""

import argparse
import asyncio
import sys
from typing import Any

import trigger_and_watch as tw

_PIPELINE_CONFIG = "example-watchdog-repair.yaml"
_FAILED_NODE = "deploy"
_REPAIR_KIND = "agent_watchdog_repair"


class DemoMismatch(RuntimeError):
    """An observation did not match what the repair-run contract promises."""


async def read_dag(
    ws: tw.Connection, project_id: str, run_id: str, scope: str | None = None
) -> dict[str, Any]:
    request: dict[str, Any] = {"type": "runs.dag", "project_id": project_id, "run_id": run_id}
    if scope is not None:
        request["variable_scope"] = scope
    reply = await ws.call(request, "run_dag")
    if reply.get("type") != "run_dag":
        raise DemoMismatch(f"runs.dag failed: {reply}")
    return reply["dag"]


def failed_node_repair_runs(dag: dict[str, Any]) -> list[dict[str, Any]]:
    nodes = [node for node in dag["nodes"] if node["id"] == _FAILED_NODE]
    if not nodes:
        raise DemoMismatch(f"the run has no {_FAILED_NODE!r} node: {dag['nodes']}")
    node = nodes[0]
    repairs = node.get("repair_runs") or []
    if not repairs:
        raise DemoMismatch(f"node {_FAILED_NODE!r} reports no repair run: {node}")
    if node.get("sub_run_scopes"):
        raise DemoMismatch("a repair run must never be counted in sub_run_scopes")
    return repairs


async def _run(args: argparse.Namespace) -> int:
    try:
        import websockets
    except ImportError:
        print(
            "ERROR: websockets package not installed. Run: pip install websockets", file=sys.stderr
        )
        return 1

    async with websockets.connect(args.url) as raw_ws, tw.Connection(raw_ws) as ws:
        await tw.authenticate(ws, "" if args.no_auth else args.session_token)
        pipeline_id = await tw.resolve_pipeline_id(ws, pipeline_config=_PIPELINE_CONFIG)
        project_id = await tw._resolve_project_id_for_pipeline(
            ws, pipeline_id, pipeline_config=_PIPELINE_CONFIG
        )
        run_id = await tw.trigger_run(ws, pipeline_id)
        summary = await tw.watch_run(ws, run_id, on_hitl="stop", timeout=args.timeout)
        print(f"{_PIPELINE_CONFIG}: run {run_id} ended {summary['final_status']}")

        repairs = failed_node_repair_runs(await read_dag(ws, project_id, run_id))
        for repair in repairs:
            if repair["kind"] != _REPAIR_KIND:
                raise DemoMismatch(f"unexpected repair run kind: {repair}")
            print(
                f"{_FAILED_NODE}: Agent Watchdog repair, attempt {repair['attempt']} "
                f"(scope {repair['scope']})"
            )
            repair_dag = await read_dag(ws, project_id, run_id, repair["scope"])
            for node in repair_dag["nodes"]:
                print(f"  repair node {node['id']}: {node.get('run_state')}")
            if not repair_dag["nodes"]:
                raise DemoMismatch("the repair run's DAG has no nodes")
    print("watchdog repair run demo finished")
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Open the Agent Watchdog repair run of a failed node against the demo server"
    )
    parser.add_argument(
        "--url", help="WebSocket address the demo server listens on", default="ws://127.0.0.1:8765"
    )
    parser.add_argument("--session-token", default="", help="Session token (empty for --no-auth)")
    parser.add_argument("--no-auth", action="store_true", help="Connect to a --no-auth server")
    parser.add_argument(
        "--timeout", type=float, default=120.0, help="Max seconds to wait for the run"
    )
    args = parser.parse_args()
    try:
        exit_code = asyncio.run(_run(args))
    except (DemoMismatch, TimeoutError, RuntimeError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        exit_code = 1
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
