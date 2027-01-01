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

"""Demo client for the Pipeline Improver (REQ-PLATFORM-052).

Triggers `pipeline-improver` over the server's real
WebSocket API against the demo target `improver-target-example` (mock
binding profile, one deliberate rulebook violation: `target_node` has no
`label`), waits for the closing review gate, prints the rendered report,
then resolves it with `--approve` or `--reject` -- reusing the same
`hitl.review.decide` wire call `demo/scripts/review_client.py` drives.
A rejection re-opens the gate with a re-rendered "Rejected: the target is
unchanged" report, and the session closes only on an approval of that
second turn, so `--reject` answers both turns (reject, then approve) in one
invocation and then checks the target is byte-identical and the findings
file records `review: rejected` (non-zero exit otherwise). Finally prints
the findings file path and the session's recorded review so the outcome is
visible without opening a UI.

The demo target carries its own named exercise
(`improver-target-example.exercises.json`, REQ-PLATFORM-060), whose snapshot
recipe the engine materializes into a fresh git sandbox for every measured
run, so the script seeds nothing itself.

A pack-qualified `--target <pack>:<pipeline-id>` (for example
`--target reference:example-exercises`, a reference-pack pipeline that ships an
exercises file) is measured under the pack's identity outside the installed
copy. Its findings file lives under `.artalized/improver/findings/<pack>/` in
the workspace, and approval never rewrites the installed pipeline.

Usage:
    python demo/scripts/pipeline_improver_demo.py --no-auth --approve
    python demo/scripts/pipeline_improver_demo.py --no-auth --approve --target reference:example-exercises
    python demo/scripts/pipeline_improver_demo.py --no-auth --reject --feedback "not yet"
"""

import argparse
import asyncio
import json
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import run_tests as rt  # see sys.path.insert above

_DEFAULT_TARGET = "improver-target-example"
_GATE_NODE_SHORT_ID = "gate"
_RUN_TIMEOUT_S = 300.0
_HITL_TIMEOUT_S = 300.0


async def _fetch_review_content(ws, bus, run_id: str, node_run_id: str, timeout: float) -> dict:
    """Fetch the open turn and return its `review` content block.

    `EventBus.drain_hitl_chunks` (used by scenario `wait_state`/`hitl_*`
    steps) concatenates only the chunks' plain-text `content` and discards
    `content_blocks`, so a review node's structured payload is read here
    directly off the buffered chunk messages instead -- the same field
    `demo/scripts/review_client.py` reads for the same reason.
    """
    await ws.send(json.dumps({"type": "hitl.get", "run_id": run_id, "node_run_id": node_run_id}))
    deadline = asyncio.get_event_loop().time() + timeout
    while True:
        while bus._hitl_chunks:  # private buffer -- see docstring
            chunk = bus._hitl_chunks.pop(0)
            if chunk.get("final"):
                for block in chunk.get("content_blocks") or []:
                    if isinstance(block, dict) and block.get("type") == "review":
                        return block
                return {"in_band_output": chunk.get("content", "")}
        if asyncio.get_event_loop().time() > deadline:
            raise asyncio.TimeoutError("Timed out waiting for the review turn's final chunk")
        await asyncio.sleep(0.1)


async def _answer_gate(
    ws, bus, run_id: str, pending: dict, decision: str, feedback: str | None,
) -> None:
    """Print the open gate turn's rendered report, then send `decision` and await its ack."""
    node_run_id = pending["node_run_id"]
    bus.clear_hitl_chunks()
    review = await _fetch_review_content(ws, bus, run_id, node_run_id, timeout=10.0)
    print()
    print(f"--- Report (turn {pending.get('turn_index', 0)}) ---")
    print(review.get("in_band_output") or "(no in-band output)")
    print("--------------")
    print()
    print(f"=== Sending decision: {decision!r} ===")
    await ws.send(json.dumps({
        "type": "hitl.review.decide", "run_id": run_id,
        "node_run_id": node_run_id, "decision": decision,
        **({"feedback": feedback} if feedback is not None else {}),
    }))
    # 30s, not the original 10s: on approval, `apply` re-validates
    # the target via a real `artalized-engine review` subprocess
    # before this ack arrives (REQ-PLATFORM-052 DEV-001/DEV-002
    # follow-up -- the capability grant that makes that subprocess
    # actually run added real, if modest, latency here).
    await bus.wait_response("hitl.review.decide_ok", timeout=30.0)


async def _wait_next_gate_turn(bus, answered: dict, timeout: float) -> dict:
    """Wait for the gate's next open turn after `answered`.

    The server's HITL poller re-broadcasts every pending item each cycle, so
    a `hitl.pending` for the turn just answered can still arrive after its
    decide ack. The re-opened turn keeps the same node run and is told apart
    by its higher `turn_index`.
    """
    answered_turn = int(answered.get("turn_index") or 0)

    def reopened() -> bool:
        current = bus._hitl_pending.get(_GATE_NODE_SHORT_ID)  # run-scoped cache
        return current is not None and int(current.get("turn_index") or 0) > answered_turn

    await bus._wait_condition(reopened, timeout)  # no public predicate wait
    return bus._hitl_pending[_GATE_NODE_SHORT_ID]


def _split_pack_target(target: str) -> tuple[str, str] | None:
    """`(pack, pipeline id)` for a `<pack>:<id>` target, None for a bare id."""
    pack, separator, pipeline_id = target.partition(":")
    return (pack, pipeline_id) if separator and pack and pipeline_id else None


def _findings_path_for(target: str, workspace_path: str) -> Path:
    """Where the improver records findings: beside a bare target, under the workspace for a pack target."""
    pack_target = _split_pack_target(target)
    if pack_target is None:
        target_path = Path(workspace_path) / ".artalized/pipelines" / f"{target}.yaml"
        return target_path.with_name(target_path.stem + ".findings.yaml")
    pack, pipeline_id = pack_target
    return (
        Path(workspace_path) / ".artalized/improver/findings" / pack / f"{pipeline_id}.findings.yaml"
    )


def _read_bytes(path: Path) -> bytes | None:
    return path.read_bytes() if path.is_file() else None


def _session_review(findings_path: Path, session: str) -> str | None:
    """The `review` value the findings file records for `session`, if any."""
    if not findings_path.is_file():
        return None
    doc = yaml.safe_load(findings_path.read_text(encoding="utf-8")) or {}
    review = None
    for target in (doc.get("targets") or {}).values():
        for record in target.get("sessions") or []:
            if record.get("session") == session:
                review = record.get("review")
    return review


def _behaviour_gate_lines(findings_path: Path) -> list[str]:
    """Inventory size and each hypothesis's evaluation verdict and overlap, from the findings file."""
    if not findings_path.is_file():
        return []
    doc = yaml.safe_load(findings_path.read_text(encoding="utf-8")) or {}
    lines = []
    for target in (doc.get("targets") or {}).values():
        effects = (target.get("inventory") or {}).get("effects") or []
        confirmed = sum(1 for effect in effects if effect.get("confirmed"))
        lines.append(f"Behaviour inventory: {len(effects)} effects ({confirmed} confirmed)")
        for hypothesis in target.get("hypotheses") or []:
            evaluation = hypothesis.get("evaluation") or {}
            overlap = (evaluation.get("overlap") or {}).get("mean")
            overlap_text = "n/a" if overlap is None else f"{overlap:.2f}"
            lines.append(
                f"  {hypothesis.get('id')}: evaluation {evaluation.get('overall', 'n/a')} / "
                f"{evaluation.get('high_level', 'n/a')}, overlap {overlap_text}, "
                f"verdict {hypothesis.get('verdict')}"
            )
    return lines


async def _run(args: argparse.Namespace) -> int:
    import websockets

    repo_root = Path(__file__).resolve().parent.parent.parent
    server_url, workspace_path, _state_db = rt._resolve_server_config(repo_root)
    token = args.token or rt._resolve_token_from_keyring()
    if not token and not args.no_auth:
        print("ERROR: no session token; pass --token or run against --no-auth", file=sys.stderr)
        return 1

    pack_target = _split_pack_target(args.target)
    target_path = Path(workspace_path) / f".artalized/pipelines/{args.target}.yaml"
    target_before = _read_bytes(target_path)

    async with websockets.connect(server_url) as ws:
        await rt._authenticate(ws, token)
        bus = rt.EventBus()
        recv_task = asyncio.create_task(rt.receive_loop(ws, bus))
        try:
            pipeline_id = await rt._find_pipeline_id(
                ws, bus, workspace_path, "artalized:pipelines/pipeline-improver.yaml"
            )

            print()
            print(f"=== Triggering pipeline-improver against {args.target} ===")
            inputs = {
                "target_pipeline": args.target,
                "iteration_cap": "2",
                "runs_per_variant": "2",
            }
            run_id = await rt.step_trigger(ws, bus, {"inputs": inputs}, pipeline_id, "mock")
            print(f"  run_id: {run_id}")

            print()
            print("=== Waiting for the review gate ===")
            pending = await bus.wait_hitl_pending(_GATE_NODE_SHORT_ID, _HITL_TIMEOUT_S)

            decision = "approved" if args.approve else "rejected"
            feedback = args.feedback if decision == "rejected" else None
            await _answer_gate(ws, bus, run_id, pending, decision, feedback)

            if decision == "rejected":
                # The reject loop-back re-runs `report`, which re-opens the
                # gate as a new turn on the same node run ("Rejected: the
                # target is unchanged. Approve to close the session."). The
                # session only closes on an approval of that re-rendered
                # report -- see doc/pipeline-improver.md.
                print()
                print("=== Waiting for the re-opened review gate ===")
                reopened = await _wait_next_gate_turn(bus, pending, _HITL_TIMEOUT_S)
                await _answer_gate(ws, bus, run_id, reopened, "approved", None)

            await bus.wait_run_state(run_id, "completed", _RUN_TIMEOUT_S)
            print("  run completed")
        finally:
            recv_task.cancel()
            try:
                await recv_task
            except asyncio.CancelledError:
                pass

    findings_path = _findings_path_for(args.target, workspace_path)
    review = _session_review(findings_path, run_id)
    print()
    print(f"Target pipeline : {args.target if pack_target else target_path}")
    print(f"Findings file   : {findings_path} (exists: {findings_path.is_file()})")
    print(f"Session review  : {review}")
    for line in _behaviour_gate_lines(findings_path):
        print(line)

    exit_code = 0
    if pack_target and not findings_path.is_file():
        # The installed pack copy is never expected to change; the session is
        # recorded only under the workspace's pack findings directory.
        print("ERROR: a pack target must record its session under "
              ".artalized/improver/findings/<pack>/", file=sys.stderr)
        exit_code = 1
    if decision == "rejected":
        unchanged = _read_bytes(target_path) == target_before
        print(f"Target unchanged: {unchanged}")
        if not unchanged or review != "rejected":
            print("ERROR: a rejected session must leave the target byte-identical and "
                  "record `review: rejected`", file=sys.stderr)
            exit_code = 1
    print()
    print("Done." if exit_code == 0 else "Done (with errors).")
    return exit_code


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=None)
    parser.add_argument("--token", default=None)
    parser.add_argument("--no-auth", action="store_true", help="No-auth mode.")
    decision = parser.add_mutually_exclusive_group(required=True)
    decision.add_argument("--approve", action="store_true", help="Approve: apply the diff.")
    decision.add_argument("--reject", action="store_true", help="Reject: leave the target unchanged.")
    parser.add_argument(
        "--target", default=_DEFAULT_TARGET,
        help="Target pipeline: a bare id or <pack>:<id> (default: %(default)s).",
    )
    parser.add_argument("--feedback", default="not what I expected", help="Rejection feedback.")
    args = parser.parse_args()
    args.approve = args.approve or not args.reject
    sys.exit(asyncio.run(_run(args)))


if __name__ == "__main__":
    main()
