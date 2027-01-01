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

"""Lines-of-work demo and scripted check (REQ-PLATFORM-059).

Triggers the two reference stage pipelines for one ``item`` and shows the server
grouping their runs into a single line of work:

1. ``example-line-of-work-plan`` runs for the item ``alpha``.
2. ``example-line-of-work-build`` runs for ``alpha``.
3. A second item, ``beta``, runs the build stage with ``depends_on=alpha``.
4. ``lines.list`` returns one two-stage line for ``alpha`` whose current stage is
   ``build``, and a ``beta`` line with an edge to ``reference:alpha``.
5. A ``line_of_work_changed`` frame observed on a project ``runs.subscribe`` is
   printed.

Both pipelines are no-LLM script pipelines from the ``reference`` pack. The
script exits non-zero on any mismatch, so it doubles as a scripted check. Item
names carry a per-invocation suffix so reruns do not merge with earlier lines.

Usage:
    python demo/scripts/lines_of_work_demo.py --project-id <id> \\
        [--url ws://127.0.0.1:8765] [--session-token <token>] [--timeout 60]
"""

import argparse
import asyncio
import json
import sys
import time
from pathlib import Path

import websockets

sys.path.insert(0, str(Path(__file__).resolve().parent))

from trigger_and_watch import (  # noqa: E402
    Connection,
    authenticate,
    resolve_pipeline_id,
)

_DEFAULT_URL = "ws://127.0.0.1:8765"
_PLAN_CONFIG = "example-line-of-work-plan.yaml"
_BUILD_CONFIG = "example-line-of-work-build.yaml"
_TERMINAL_STATUSES = {"completed", "failed", "cancelled", "incomplete"}


class DemoMismatch(RuntimeError):
    """An observation did not match what the lines-of-work contract promises."""


def expect(condition: bool, message: str) -> None:
    if not condition:
        raise DemoMismatch(message)
    print(f"ok: {message}")


async def trigger(ws: Connection, pipeline_id: str, inputs: dict) -> str:
    reply = await ws.call(
        {"type": "trigger_pipeline", "pipeline_id": pipeline_id, "inputs": inputs},
        "pipeline_triggered",
    )
    if reply.get("type") != "pipeline_triggered":
        raise DemoMismatch(f"trigger_pipeline failed: {reply}")
    return reply["run_id"]


async def list_lines(ws: Connection, project_id: str) -> list[dict]:
    reply = await ws.call({"type": "lines.list", "project_id": project_id}, "lines_list")
    if reply.get("type") != "lines_list":
        raise DemoMismatch(f"lines.list failed: {reply}")
    return reply["lines"]


async def wait_for_line(ws: Connection, project_id: str, line_id: str, predicate, timeout: float) -> dict:
    """Poll ``lines.list`` until the named line satisfies *predicate*."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for line in await list_lines(ws, project_id):
            if line["line_id"] == line_id and predicate(line):
                return line
        await asyncio.sleep(0.5)
    raise DemoMismatch(f"timed out waiting for line {line_id}")


async def drain_changed_frames(ws: Connection) -> list[dict]:
    frames = []
    while True:
        try:
            frame = await ws.next_event(0.2)
        except asyncio.TimeoutError:
            return frames
        if frame.get("type") == "line_of_work_changed":
            frames.append(frame)


async def run_demo(ws: Connection, project_id: str, timeout: float) -> None:
    suffix = str(int(time.time()))
    alpha, beta = f"alpha-{suffix}", f"beta-{suffix}"
    plan_id = await resolve_pipeline_id(ws, pipeline_config=_PLAN_CONFIG)
    build_id = await resolve_pipeline_id(ws, pipeline_config=_BUILD_CONFIG)

    subscribed = await ws.call(
        {"type": "runs.subscribe", "scope": "project", "scope_id": project_id},
        "runs_subscribed",
    )
    expect(subscribed.get("type") == "runs_subscribed", "subscribed to the project")

    await trigger(ws, plan_id, {"item": alpha})
    await trigger(ws, build_id, {"item": alpha})
    await trigger(ws, build_id, {"item": beta, "depends_on": alpha})
    print(f"triggered plan and build for {alpha}, and build for {beta} depending on it")

    line = await wait_for_line(
        ws,
        project_id,
        f"reference:{alpha}",
        lambda candidate: len(candidate["runs"]) == 2
        and all(run["status"] in _TERMINAL_STATUSES for run in candidate["runs"]),
        timeout,
    )
    print(json.dumps(line, indent=2, sort_keys=True))
    expect(line["stages"] == ["plan", "build"], "the line declares the stages plan, build")
    expect(line["current_stage"] == "build", "the line's current stage is build")
    expect(
        sorted(run["stage"] for run in line["runs"]) == ["build", "plan"],
        "both runs are members of the one line",
    )

    dependent = await wait_for_line(
        ws, project_id, f"reference:{beta}", lambda candidate: bool(candidate["edges"]), timeout
    )
    expect(
        dependent["edges"] == [{"to": f"reference:{alpha}", "key": alpha, "has_runs": True}],
        "the dependent line has an edge to the first line",
    )

    frames = await drain_changed_frames(ws)
    expect(bool(frames), "a line_of_work_changed frame arrived on the project subscription")
    print(f"line_of_work_changed: {json.dumps(frames[-1], sort_keys=True)}")


async def main_async(arguments: argparse.Namespace) -> int:
    async with websockets.connect(arguments.url) as raw_ws, Connection(raw_ws) as ws:
        await authenticate(ws, arguments.session_token)
        try:
            await run_demo(ws, arguments.project_id, arguments.timeout)
        except DemoMismatch as mismatch:
            print(f"FAIL: {mismatch}", file=sys.stderr)
            return 1
    print("lines of work demo passed")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default=_DEFAULT_URL)
    parser.add_argument("--session-token", default="")
    parser.add_argument("--project-id", required=True)
    parser.add_argument("--timeout", type=float, default=60.0)
    return asyncio.run(main_async(parser.parse_args()))


if __name__ == "__main__":
    sys.exit(main())
