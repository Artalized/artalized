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

"""Demo client for the pipeline supervisor (REQ-CLI-035).

Runs the mock-bound `reference:example-interactive-agent` under `artalized:pipeline-supervisor`
against a running demo server, with no model and no spend:

  1. Trigger the supervisor with `target=reference:example-interactive-agent`, a short
     `dialog_threshold_seconds` and a short polling interval, on the mock binding profile.
  2. The target pauses at its first dialog ("Hello! What is your name?") and nobody answers it,
     so the supervisor's `watch` node reports an `unanswered_dialog` stall once the dialog has
     waited the threshold.
  3. Wait for the supervision run to end, then print the single report it assembles: the stall
     record, the classification, the per-node tokens and the residue check.

The trigger is sent over the WebSocket with no invocation context, the way the Flutter client
sends it. `artalized run artalized:pipeline-supervisor` from the project's own git worktree works
as well: the supervisor declares `worktree_lock: false`, so it does not hold the worktree its
`launch` stage starts the target in.

A server running from an editable development install (the demo's `.venv`) needs
`ARTALIZED_SANDBOX=disabled` in its environment, because the supervision stages call the
`artalized` command as a sandboxed executable and a sandbox refuses an editable install.

Usage:
    python demo/scripts/supervise_demo.py --no-auth
    python demo/scripts/supervise_demo.py --session-token <token> [--url ws://127.0.0.1:8765]
        [--dialog-threshold 60] [--poll-interval 5]
"""

import argparse
import asyncio
import json
import sys
from typing import Any

import trigger_and_watch as tw

_SUPERVISOR_CONFIG = "pipeline-supervisor.yaml"
_TARGET = "reference:example-interactive-agent"
_EXPECTED_STALL_KIND = "unanswered_dialog"
_EXPECTED_PROMPT = "Hello! What is your name?"
_REPORT_NODE_OUTPUT_KEY = "report"


class DemoMismatch(RuntimeError):
    """An observation did not match what the supervision contract promises."""


def supervisor_inputs(dialog_threshold: int, poll_interval: int) -> dict[str, str]:
    return {
        "target": _TARGET,
        "dialog_threshold_seconds": str(dialog_threshold),
        "poll_interval_seconds": str(poll_interval),
    }


def parse_report(result: Any) -> dict[str, Any]:
    """The supervision report document, from the run's `result` (JSON text holding `report`)."""
    if not isinstance(result, str) or not result.strip():
        raise DemoMismatch("the supervision run recorded no result")
    outer = json.loads(result)
    return json.loads(outer[_REPORT_NODE_OUTPUT_KEY])


def check_stall(report: dict[str, Any]) -> None:
    stall = report.get("stall") or {}
    if report.get("outcome") != "stall" or stall.get("kind") != _EXPECTED_STALL_KIND:
        raise DemoMismatch(f"expected an {_EXPECTED_STALL_KIND} stall, the report says: {report}")
    if stall.get("prompt") != _EXPECTED_PROMPT:
        raise DemoMismatch(f"the stall names the prompt {stall.get('prompt')!r}")
    if not report.get("clean"):
        raise DemoMismatch(f"the supervision left residue: {report.get('residue')}")


def print_report(report: dict[str, Any]) -> None:
    stall = report["stall"]
    print(f"target {report['target']} (run {report['target_run_id']}): {report['outcome']}")
    print(
        f"stall: {stall['kind']} on node {stall['node_name']!r}, prompt {stall['prompt']!r} "
        f"({stall['detail']})"
    )
    classification = report.get("classification") or {}
    print(
        f"classification: {classification.get('classification')} -- {classification.get('reason')}"
    )
    print(f"preflight:\n{report['preflight']}")
    print(f"usage (total {report['usage']['total_tokens']} tokens):\n{report['usage']['text']}")
    print(f"residue clean: {report['clean']}")
    for action in (report.get("residue") or {}).get("actions", []):
        print(f"  action: {action}")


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
        pipeline_id = await tw.resolve_pipeline_id(
            ws, pipeline_config=_SUPERVISOR_CONFIG, timeout=args.request_timeout
        )
        project_id = await tw._resolve_project_id_for_pipeline(
            ws, pipeline_id, pipeline_config=_SUPERVISOR_CONFIG, timeout=args.request_timeout
        )
        run_id = await tw.trigger_run(
            ws,
            pipeline_id,
            inputs=supervisor_inputs(args.dialog_threshold, args.poll_interval),
            binding_profile="mock",
            timeout=args.request_timeout,
        )
        print(f"supervising {_TARGET}: supervision run {run_id}")
        summary = await tw.watch_run(
            ws,
            run_id,
            on_hitl="stop",
            timeout=args.timeout,
            emit=lambda event: print(tw._format_event(event)),
        )
        if summary["final_status"] != "completed":
            raise DemoMismatch(f"supervision run {run_id} ended {summary['final_status']!r}")
        reply = await ws.call(
            {"type": "runs.get", "run_id": run_id, "project_id": project_id},
            "run",
            timeout=args.request_timeout,
        )
        if reply.get("type") != "run":
            raise DemoMismatch(f"runs.get failed: {reply}")
        report = parse_report(reply["run"].get("result"))

    check_stall(report)
    print_report(report)
    print("supervise demo finished")
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Supervise the interactive reference pipeline to a reported stall"
    )
    parser.add_argument(
        "--url", help="WebSocket address the demo server listens on", default="ws://127.0.0.1:8765"
    )
    parser.add_argument("--session-token", default="", help="Session token (empty for --no-auth)")
    parser.add_argument("--no-auth", action="store_true", help="Connect to a --no-auth server")
    parser.add_argument(
        "--dialog-threshold",
        type=int,
        default=60,
        help="Seconds the target's dialog may wait before it is a stall (default 60)",
    )
    parser.add_argument(
        "--poll-interval", type=int, default=5, help="Polling interval in seconds (at most 30)"
    )
    parser.add_argument(
        "--timeout", type=float, default=600.0, help="Max seconds to wait for the supervision run"
    )
    parser.add_argument(
        "--request-timeout",
        type=float,
        default=60.0,
        help="Max seconds to wait for one server reply (a large registry answers slowly)",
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
