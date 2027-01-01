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

"""Worktree occupancy demo and scripted check (REQ-PLATFORM-058).

Runs the ``review-gate`` pipeline inside a linked git worktree of the demo
workspace and shows the server reporting which run holds that worktree:

1. ``worktrees.list`` is empty before the run.
2. The run is triggered with invocation facts naming the linked worktree; the
   project-scoped subscription receives a ``worktree_lock_changed`` frame with
   ``change: acquired`` and the review gate opens.
3. ``worktrees.list`` names the worktree, the run id and ``review-gate``.
4. The run is cancelled at the gate; a ``released`` frame arrives.
5. ``worktrees.list`` is empty again.

``review-gate`` is a pure script plus a review gate (no LLM), and it holds the
worktree for as long as the gate stays open. The script exits non-zero on any
mismatch, so it doubles as a scripted check.

Usage:
    python demo/scripts/worktree_occupancy_demo.py --project-id <id> \\
        [--url ws://127.0.0.1:8765] [--session-token <token>] [--timeout 60]
"""

import argparse
import asyncio
import subprocess
import sys
from pathlib import Path

import websockets

sys.path.insert(0, str(Path(__file__).resolve().parent))

from trigger_and_watch import (  # noqa: E402
    Connection,
    authenticate,
    resolve_pipeline_id,
)

_DEFAULT_URL = "ws://127.0.0.1:8765"
_PIPELINE_CONFIG = "review-gate.yaml"
_WORKTREE_RELATIVE = Path(".worktrees") / "occupancy-demo"
_AUTHOR_ENV = ("-c", "user.name=Demo Bot", "-c", "user.email=demo@artalized.local")


class DemoMismatch(RuntimeError):
    """An observation did not match what the occupancy contract promises."""


def _git(*arguments: str, cwd: Path) -> str:
    completed = subprocess.run(
        ["git", *_AUTHOR_ENV, *arguments],
        cwd=cwd, capture_output=True, text=True, check=True,
    )
    return completed.stdout.strip()


def ensure_linked_worktree(workspace: Path) -> Path:
    """Create (or reuse) the linked worktree the demo run executes in."""
    worktree = workspace / _WORKTREE_RELATIVE
    if worktree.exists():
        return worktree.resolve()
    if subprocess.run(
        ["git", "rev-parse", "--git-dir"], cwd=workspace, capture_output=True
    ).returncode != 0:
        _git("init", "-q", cwd=workspace)
    if subprocess.run(
        ["git", "rev-parse", "--verify", "-q", "HEAD"], cwd=workspace, capture_output=True
    ).returncode != 0:
        _git("commit", "-q", "--allow-empty", "-m", "demo: initial commit", cwd=workspace)
    worktree.parent.mkdir(parents=True, exist_ok=True)
    _git("worktree", "add", "-q", "--detach", str(worktree), cwd=workspace)
    return worktree.resolve()


async def list_worktrees(ws: Connection, project_id: str) -> list[dict]:
    reply = await ws.call(
        {"type": "worktrees.list", "project_id": project_id}, "worktrees_list"
    )
    if reply.get("type") != "worktrees_list":
        raise DemoMismatch(f"worktrees.list failed: {reply}")
    return reply["worktrees"]


async def wait_for_frame(ws: Connection, predicate, description: str, timeout: float) -> dict:
    """Return the first pushed frame satisfying *predicate*, or fail after *timeout*."""
    deadline = asyncio.get_event_loop().time() + timeout
    while True:
        remaining = deadline - asyncio.get_event_loop().time()
        if remaining <= 0:
            raise DemoMismatch(f"timed out waiting for {description}")
        try:
            frame = await ws.next_event(remaining)
        except asyncio.TimeoutError:
            raise DemoMismatch(f"timed out waiting for {description}") from None
        if predicate(frame):
            return frame


def expect(condition: bool, message: str) -> None:
    if not condition:
        raise DemoMismatch(message)
    print(f"ok: {message}")


async def run_demo(ws: Connection, project_id: str, timeout: float) -> None:
    projects = await ws.call({"type": "list_projects"}, "projects_list")
    workspace_path = next(
        (p["workspace_path"] for p in projects.get("projects", []) if p["id"] == project_id),
        None,
    )
    if workspace_path is None:
        raise DemoMismatch(f"unknown project id {project_id!r}")
    worktree = ensure_linked_worktree(Path(workspace_path))
    print(f"linked worktree: {worktree}")

    pipeline_id = await resolve_pipeline_id(ws, pipeline_config=_PIPELINE_CONFIG)
    subscribed = await ws.call(
        {"type": "runs.subscribe", "scope": "project", "scope_id": project_id},
        "runs_subscribed",
    )
    expect(subscribed.get("type") == "runs_subscribed", "subscribed to the project")

    before = await list_worktrees(ws, project_id)
    print(f"worktrees.list before the run: {before}")
    expect(before == [], "no worktree is held before the run")

    triggered = await ws.call(
        {
            "type": "trigger_pipeline",
            "pipeline_id": pipeline_id,
            "inputs": {},
            "invocation_context": {"cwd": str(worktree), "worktree": str(worktree)},
        },
        "pipeline_triggered",
    )
    if triggered.get("type") != "pipeline_triggered":
        raise DemoMismatch(f"trigger_pipeline failed: {triggered}")
    run_id = triggered["run_id"]
    print(f"triggered review-gate (run {run_id})")

    acquired = await wait_for_frame(
        ws,
        lambda f: f.get("type") == "worktree_lock_changed" and f.get("run_id") == run_id,
        "the acquired worktree_lock_changed frame",
        timeout,
    )
    expect(acquired["change"] == "acquired", "worktree_lock_changed reported acquired")
    await wait_for_frame(
        ws,
        lambda f: f.get("type") == "hitl.pending" and f.get("run_id") == run_id,
        "the review gate to open",
        timeout,
    )

    held = await list_worktrees(ws, project_id)
    print(f"worktrees.list while the gate is open: {held}")
    expect(len(held) == 1, "exactly one worktree is held")
    expect(held[0]["worktree_path"] == str(worktree), "the linked worktree is the one held")
    expect(held[0]["run_id"] == run_id, "the holding run is the triggered run")
    expect(held[0]["pipeline_name"] == "review-gate", "the holding pipeline is review-gate")

    cancelled = await ws.call(
        {"type": "runs.cancel", "run_id": run_id, "project_id": project_id},
        "runs.cancel_ok",
    )
    expect(cancelled.get("type") == "runs.cancel_ok", "the run was cancelled at the gate")
    released = await wait_for_frame(
        ws,
        lambda f: f.get("type") == "worktree_lock_changed"
        and f.get("run_id") == run_id
        and f.get("change") == "released",
        "the released worktree_lock_changed frame",
        timeout,
    )
    expect(released["worktree_path"] == str(worktree), "worktree_lock_changed reported released")

    after = await list_worktrees(ws, project_id)
    print(f"worktrees.list after the run: {after}")
    expect(after == [], "no worktree is held after the run")


async def main_async(arguments: argparse.Namespace) -> int:
    async with websockets.connect(arguments.url) as raw_ws, Connection(raw_ws) as ws:
        await authenticate(ws, arguments.session_token)
        try:
            await run_demo(ws, arguments.project_id, arguments.timeout)
        except DemoMismatch as mismatch:
            print(f"FAIL: {mismatch}", file=sys.stderr)
            return 1
    print("worktree occupancy demo passed")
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
