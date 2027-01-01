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

"""Show a failed script node's reference document reach the watchdog's repair (REQ-PIPELINE-125).

Triggers the demo ``script-reference`` pipeline on a running demo server, waits for the run and
prints the reference text the engine recorded in the failed node's repair evidence file
(``<workspace>/.artalized/runs/<run id>/repair-evidence/deploy.json``, key ``reference_text``):
the same text the repair pipeline received as its ``node_reference`` input.

Usage:
    python demo/scripts/script_reference_demo.py --workspace <demo workspace> \\
        [--url ws://127.0.0.1:8765] [--session-token <token>] [--timeout 120]

The trigger and watch calls reuse ``demo/scripts/trigger_and_watch.py``.
"""

import argparse
import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import trigger_and_watch as watcher  # noqa: E402

_PIPELINE_CONFIG = "script-reference.yaml"
_FAILED_NODE_ID = "deploy"


def evidence_path(workspace: Path, run_id: str) -> Path:
    """Return the repair evidence file of the failed node of *run_id* in *workspace*."""
    return (
        workspace / ".artalized" / "runs" / run_id / "repair-evidence" / f"{_FAILED_NODE_ID}.json"
    )


def read_reference_text(workspace: Path, run_id: str) -> str | None:
    """Return the reference text the repair was handed, or None when no evidence file exists."""
    path = evidence_path(workspace, run_id)
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8")).get("reference_text", "")


def format_reference_lines(reference_text: str | None) -> list[str]:
    """Render the demo's output lines for the reference text the repair received."""
    if reference_text is None:
        return ["no repair evidence found: the deploy node did not fail, or --workspace is wrong"]
    if not reference_text.strip():
        return ["the repair received no reference text"]
    return ["the repair received this reference text:", *reference_text.rstrip().splitlines()]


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
    print("\n".join(format_reference_lines(read_reference_text(args.workspace, run_id))))
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Show a script node's reference document reach the watchdog's repair"
    )
    parser.add_argument("--workspace", type=Path, required=True, help="The demo workspace path")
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
