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

"""Demo client for node replay (REQ-PIPELINE-108).

Drives the public replay verbs against a running demo server:

  1. Trigger `example-replay` and wait for the run to complete.
  2. Pick the `draft` execution from `node_history.list`.
  3. Launch `node_history.replay` with 3 samples per side and a patched prompt.
  4. Wait for the replay run, then print the stored comparison.
  5. Trigger `replay-target`, then try to replay its `external` node `publish` and
     print the refusal reason: an external node with no recorded tool results is never
     replayed live.

The `draft` node runs on the scripted mock workflow, whose agent echoes the inline
prompt verbatim ahead of a fixed body. The two sides therefore differ only by the
echoed prompt text, and the comparison shows the replay mechanics (N samples per side,
a stored comparison with both definition hashes and a fidelity report), not an
improvement.

The same replay from a terminal, given the printed `draft` node run id:

    artalized replay <node_run_id> --samples 3 --patch-prompt patch.txt --wait

Usage:
    python demo/scripts/replay_demo.py --no-auth
    python demo/scripts/replay_demo.py --session-token <token> [--url ws://127.0.0.1:8765]
"""

import argparse
import asyncio
import sys
from typing import Any

import trigger_and_watch as tw

_REPLAY_PIPELINE_CONFIG = "example-replay.yaml"
_REFUSAL_PIPELINE_CONFIG = "replay-target.yaml"
_SAMPLES = 3
_PATCHED_PROMPT = "Draft a one-sentence summary of the request, in plain words."


class DemoMismatch(RuntimeError):
    """An observation did not match what the replay contract promises."""


async def run_pipeline_to_completion(
    ws: tw.Connection, pipeline_config: str, timeout: float
) -> tuple[str, str, str]:
    """Trigger a registered pipeline and return (pipeline_id, project_id, run_id) once it completes."""
    pipeline_id = await tw.resolve_pipeline_id(ws, pipeline_config=pipeline_config)
    project_id = await tw._resolve_project_id_for_pipeline(
        ws, pipeline_id, pipeline_config=pipeline_config
    )
    run_id = await tw.trigger_run(ws, pipeline_id)
    summary = await tw.watch_run(ws, run_id, on_hitl="stop", timeout=timeout)
    if summary["final_status"] != "completed":
        raise DemoMismatch(f"{pipeline_config} run {run_id} ended {summary['final_status']!r}")
    print(f"{pipeline_config}: run {run_id} completed")
    return pipeline_id, project_id, run_id


async def node_identity_of(ws: tw.Connection, project_id: str, run_id: str, node_name: str) -> str:
    """The `<pack>:<pipeline>/<node_name>` identity `runs.get` reports for one node of the run.

    A node run's `node_id` is the node's uuid, so the node is found by the name its identity ends in.
    """
    reply = await ws.call({"type": "runs.get", "run_id": run_id, "project_id": project_id}, "run")
    if reply.get("type") != "run":
        raise DemoMismatch(f"runs.get failed: {reply}")
    identities = [
        node_run["node_identity"]
        for node_run in reply["run"]["node_runs"]
        if (node_run.get("node_identity") or "").endswith(f"/{node_name}")
    ]
    if not identities:
        raise DemoMismatch(f"run {run_id} reports no node identity for node {node_name!r}")
    return identities[0]


async def pick_execution(
    ws: tw.Connection, project_id: str, identity: str, run_id: str
) -> dict[str, Any]:
    """The newest execution of *identity* in *run_id*, from `node_history.list`."""
    reply = await ws.call(
        {
            "type": "node_history.list",
            "project_id": project_id,
            "identity": identity,
            "filters": {"run_id": run_id},
        },
        "node_history",
    )
    if reply.get("type") != "node_history" or not reply["executions"]:
        raise DemoMismatch(
            f"node_history.list found no execution of {identity} in {run_id}: {reply}"
        )
    execution = reply["executions"][0]
    print(
        f"picked {identity}: node run {execution['node_run_id']} "
        f"(definition {str(execution['definition_hash'])[:12]}, {execution['status']})"
    )
    return execution


async def launch_replay(
    ws: tw.Connection, project_id: str, node_run_id: str, patch: dict | None, samples: int | None
) -> dict[str, Any]:
    """Send `node_history.replay`; the reply is the launch message or an `error`."""
    request: dict[str, Any] = {
        "type": "node_history.replay",
        "project_id": project_id,
        "node_run_id": node_run_id,
    }
    if samples is not None:
        request["samples"] = samples
    if patch:
        request["patch"] = patch
    return await ws.call(request, "node_history_replay")


async def wait_for_replay_run(ws: tw.Connection, replay_run_id: str, timeout: float) -> None:
    subscribed = await ws.call(
        {"type": "runs.subscribe", "scope": "run", "scope_id": replay_run_id}, "runs_subscribed"
    )
    if subscribed.get("type") != "runs_subscribed":
        raise DemoMismatch(f"runs.subscribe failed: {subscribed}")
    summary = await tw.watch_run(ws, replay_run_id, on_hitl="stop", timeout=timeout)
    if summary["final_status"] != "completed":
        raise DemoMismatch(f"replay run {replay_run_id} ended {summary['final_status']!r}")


def format_side(label: str, side: dict[str, Any]) -> str:
    tokens = side.get("total_tokens") or {}
    seconds = side.get("duration_seconds") or {}
    return (
        f"  side {label}: samples={side.get('sample_count')} outcomes={side.get('outcomes')} "
        f"tokens(min/median/max)={tokens.get('min')}/{tokens.get('median')}/{tokens.get('max')} "
        f"seconds(median)={seconds.get('median')}"
    )


def print_comparison(comparison: dict[str, Any]) -> None:
    print(
        f"comparison {comparison['id']}: status={comparison['status']} "
        f"dispatch={comparison['dispatch_class']} samples_per_side={comparison['samples_per_side']}"
    )
    print(f"  definition A: {comparison['definition_hash_a']}")
    print(f"  definition B: {comparison['definition_hash_b']}")
    distribution = comparison.get("distribution")
    if distribution:
        print(format_side("A", distribution["a"]))
        print(format_side("B", distribution["b"]))
    if comparison.get("output_diff") is not None:
        print("  output diff (A against B):", comparison["output_diff"] or "(identical)")
    for part, verdict in sorted((comparison.get("fidelity") or {}).items()):
        print(f"  fidelity {part}: {verdict.get('status')} -- {verdict.get('detail')}")


async def demo_sampled_replay(ws: tw.Connection, timeout: float) -> None:
    print("== Replay of a sampled node (example-replay / draft) ==")
    _, project_id, run_id = await run_pipeline_to_completion(ws, _REPLAY_PIPELINE_CONFIG, timeout)
    identity = await node_identity_of(ws, project_id, run_id, "draft")
    execution = await pick_execution(ws, project_id, identity, run_id)

    launched = await launch_replay(
        ws, project_id, execution["node_run_id"], {"prompt": _PATCHED_PROMPT}, _SAMPLES
    )
    if launched.get("type") != "node_history_replay":
        raise DemoMismatch(f"node_history.replay was refused: {launched}")
    print(
        f"replay run {launched['replay_run_id']} started: {launched['samples_per_side']} samples "
        f"per side, dispatch class {launched['dispatch_class']}"
    )
    await wait_for_replay_run(ws, launched["replay_run_id"], timeout)

    reply = await ws.call(
        {
            "type": "node_history.replay_comparison.get",
            "project_id": project_id,
            "comparison_id": launched["comparison_id"],
        },
        "node_history_replay_comparison",
    )
    if reply.get("type") != "node_history_replay_comparison":
        raise DemoMismatch(f"node_history.replay_comparison.get failed: {reply}")
    print_comparison(reply)
    if reply["definition_hash_a"] == reply["definition_hash_b"]:
        raise DemoMismatch("a patched replay must give side B its own definition hash")


async def demo_refused_replay(ws: tw.Connection, timeout: float) -> None:
    print("== Replay of an external node (replay-target / publish) ==")
    _, project_id, run_id = await run_pipeline_to_completion(ws, _REFUSAL_PIPELINE_CONFIG, timeout)
    identity = await node_identity_of(ws, project_id, run_id, "publish")
    execution = await pick_execution(ws, project_id, identity, run_id)

    reply = await launch_replay(ws, project_id, execution["node_run_id"], None, None)
    if reply.get("type") != "error":
        raise DemoMismatch(f"an external node without recorded responses was replayed: {reply}")
    print(f"refused: code={reply.get('code')}")
    print(f"  reason: {reply.get('message')}")
    if reply.get("code") != "external_without_recorded_responses":
        raise DemoMismatch(f"unexpected refusal code {reply.get('code')!r}")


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
        await demo_sampled_replay(ws, args.timeout)
        await demo_refused_replay(ws, args.timeout)
    print("replay demo finished")
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Replay a recorded node execution against the demo server"
    )
    parser.add_argument(
        "--url", help="WebSocket address the demo server listens on", default="ws://127.0.0.1:8765"
    )
    parser.add_argument("--session-token", default="", help="Session token (empty for --no-auth)")
    parser.add_argument("--no-auth", action="store_true", help="Connect to a --no-auth server")
    parser.add_argument("--timeout", type=float, default=120.0, help="Max seconds per run to wait")
    args = parser.parse_args()
    try:
        exit_code = asyncio.run(_run(args))
    except (DemoMismatch, TimeoutError, RuntimeError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        exit_code = 1
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
