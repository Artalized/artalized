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

"""Demo client for the Editor Fix Helper (REQ-UI-104).

Plays the part of an add-on client: it hands one surfaced editor error to the
first-party `artalized:pipelines/editor-fix-helper.yaml` pipeline over the
server's public WebSocket API, prints the proposed fix as a diff from the
`review` gate, resolves the gate, and then re-runs the check that raised the
error -- the same flow the Flutter editor drives, with no client-local fix path.

The error class picks the broken file and the originating check:

    schema     fix-helper-schema-example.yaml, re-checked with `pipeline.validate`
    edge       fix-helper-edge-example.yaml, re-checked with `review_pipeline`
    mapping    a temporarily corrupted demo.mapping.json, re-checked by parsing it
    read-only  a workspace copy of a first-party pack pipeline (the REQ-UI-079
               copy step runs first), re-checked with `pipeline.validate`

`--non-clearing` (schema class only) targets
fix-helper-nonclearing-example.yaml, whose approved fix applies cleanly but
leaves the error in place, so the re-check prints "not resolved".

The decision is one of `--approve`, `--edit FILE` (submit FILE's text as the
edited fix through the gate, then approve the re-opened proposal) or
`--reject` (cancel the run and assert the target is byte-identical; exits
non-zero otherwise).

Seeded files are rewritten on every run, and the mapping and read-only files
are removed afterwards, so the script is repeatable.

Usage:
    python demo/scripts/editor_fix_helper_demo.py --no-auth --class schema --approve
    python demo/scripts/editor_fix_helper_demo.py --no-auth --class edge --edit fixed.yaml
    python demo/scripts/editor_fix_helper_demo.py --no-auth --class mapping --reject
    python demo/scripts/editor_fix_helper_demo.py --no-auth --class schema --non-clearing --approve
"""

import argparse
import asyncio
import json
import shutil
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Awaitable, Callable

import websockets

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import run_tests as rt  # see sys.path.insert above

_HELPER_PIPELINE_CONFIG = "artalized:pipelines/editor-fix-helper.yaml"
_GATE_NODE_SHORT_ID = "gate"
_PIPELINES_DIR = ".artalized/pipelines"
_RUN_TIMEOUT_S = 300.0
_HITL_TIMEOUT_S = 300.0
_CALL_TIMEOUT_S = 60.0

_SCHEMA_MESSAGE = "Schema validation failed: None is not of type 'array'"
_NON_CLEARING_MESSAGE = f"{_SCHEMA_MESSAGE} DEMO-NONCLEARING"
_MAPPING_PATH = f"{_PIPELINES_DIR}/demo.mapping.json"
# A trailing comma: the one defect the helper's mock propose step knows how to repair.
_MAPPING_MESSAGE = "Malformed demo.mapping.json: Expecting property name enclosed in double quotes"
_MAPPING_BROKEN = '{\n  "opus": "model-a",\n  "haiku": "model-b",\n}\n'
_READ_ONLY_SOURCE = "reference:pipelines/example-command-node.yaml"
_READ_ONLY_COPY = f"{_PIPELINES_DIR}/fix-helper-readonly-copy.yaml"
_READ_ONLY_MESSAGE = (
    f"Pipeline '{_READ_ONLY_SOURCE}' belongs to pack 'reference', which ships with the "
    "platform and is not editable in this project. Copy the pipeline into "
    ".artalized/pipelines/ and edit that copy instead."
)


@dataclass
class Scenario:
    """One error class: the file it breaks and how its originating check is re-run."""

    error_class: str
    target_path: str
    error_message: str
    recheck: Callable[..., Awaitable[str | None]]  # (ws, bus, workspace_path, scenario)
    remove_after: bool = False


def _workspace_file(workspace_path: str, relative: str) -> Path:
    return Path(workspace_path) / relative


def _seed_from_demo_pipeline(workspace_path: str, file_name: str) -> str:
    """Copy a demo pipeline over its workspace twin and return its workspace-relative path."""
    source = Path(__file__).resolve().parent.parent / "pipelines" / file_name
    target = _workspace_file(workspace_path, f"{_PIPELINES_DIR}/{file_name}")
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)
    return f"{_PIPELINES_DIR}/{file_name}"


async def _call(ws, bus, request: dict, reply_type: str) -> dict:
    """Send `request` and return the first `reply_type` frame (or raise on a server error)."""
    await ws.send(json.dumps(request))
    return await bus.wait_response(reply_type, timeout=_CALL_TIMEOUT_S)


async def _recheck_with_validate(ws, bus, workspace_path: str, scenario: Scenario) -> str | None:
    """`pipeline.validate` on the file as it is on disk; the message it still reports, or None."""
    text = _workspace_file(workspace_path, scenario.target_path).read_text(encoding="utf-8")
    request = {
        "type": "pipeline.validate", "workspace": workspace_path,
        "pipeline_config": scenario.target_path, "yaml": text,
    }
    await ws.send(json.dumps(request))
    reply = await _wait_either(bus, "pipeline.validate_ok", "pipeline.validate_error")
    return None if reply["type"] == "pipeline.validate_ok" else reply.get("message", "validation failed")


async def _wait_either(bus, first_type: str, second_type: str) -> dict:
    """Return whichever of two reply types arrives first."""
    first = asyncio.ensure_future(bus.wait_response(first_type, timeout=_CALL_TIMEOUT_S))
    second = asyncio.ensure_future(bus.wait_response(second_type, timeout=_CALL_TIMEOUT_S))
    done, pending = await asyncio.wait({first, second}, return_when=asyncio.FIRST_COMPLETED)
    for task in pending:
        task.cancel()
    return next(iter(done)).result()


def _fatal_findings(report: dict) -> list[dict]:
    return [f for f in report.get("findings", []) if f.get("severity") == "fatal"]


async def _review(ws, bus, workspace_path: str, config: str) -> dict:
    reply = await _call(
        ws, bus,
        {"type": "review_pipeline", "workspace": workspace_path, "pipeline_config": config},
        "review_pipeline",
    )
    return reply["report"]


async def _recheck_with_review(ws, bus, workspace_path: str, scenario: Scenario) -> str | None:
    """`review_pipeline` on the target; the first fatal finding that remains, or None."""
    fatals = _fatal_findings(await _review(ws, bus, workspace_path, scenario.target_path))
    return fatals[0]["message"] if fatals else None


async def _recheck_by_parsing(ws, bus, workspace_path: str, scenario: Scenario) -> str | None:
    """The mapping file is plain JSON, so its originating check is simply parsing it."""
    try:
        json.loads(_workspace_file(workspace_path, scenario.target_path).read_text(encoding="utf-8"))
    except ValueError as error:
        return f"{scenario.target_path} is still not valid JSON: {error}"
    return None


async def _build_scenario(ws, bus, args: argparse.Namespace, workspace_path: str) -> Scenario:
    """Seed the broken file for the chosen class and return how to hand it to the helper."""
    if args.error_class == "schema":
        file_name = "fix-helper-nonclearing-example.yaml" if args.non_clearing else "fix-helper-schema-example.yaml"
        message = _NON_CLEARING_MESSAGE if args.non_clearing else _SCHEMA_MESSAGE
        return Scenario(
            "schema_validation", _seed_from_demo_pipeline(workspace_path, file_name),
            message, _recheck_with_validate,
        )
    if args.error_class == "edge":
        target = _seed_from_demo_pipeline(workspace_path, "fix-helper-edge-example.yaml")
        fatals = _fatal_findings(await _review(ws, bus, workspace_path, target))
        if not fatals:
            raise RuntimeError(f"{target} produced no fatal review finding to hand to the helper")
        return Scenario("invalid_edge_target", target, fatals[0]["message"], _recheck_with_review)
    if args.error_class == "mapping":
        target = _workspace_file(workspace_path, _MAPPING_PATH)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(_MAPPING_BROKEN, encoding="utf-8")
        return Scenario(
            "malformed_mapping_json", _MAPPING_PATH, _MAPPING_MESSAGE, _recheck_by_parsing, remove_after=True,
        )
    return await _seed_read_only_copy(ws, bus, workspace_path)


async def _seed_read_only_copy(ws, bus, workspace_path: str) -> Scenario:
    """The REQ-UI-079 copy step: the pack baseline is written to the editable workspace copy first."""
    baseline = await _call(
        ws, bus,
        {"type": "pipeline.read", "workspace": workspace_path, "pipeline_config": _READ_ONLY_SOURCE},
        "pipeline.read_ok",
    )
    await _call(
        ws, bus,
        {"type": "pipeline.write", "workspace": workspace_path,
         "pipeline_config": _READ_ONLY_COPY, "yaml": baseline["yaml"]},
        "pipeline.write_ok",
    )
    return Scenario("read_only_pack", _READ_ONLY_COPY, _READ_ONLY_MESSAGE, _recheck_with_validate, remove_after=True)


async def _fetch_proposal(ws, bus, run_id: str, pending: dict) -> dict:
    """Fetch the open gate turn and return the helper's proposal object."""
    bus.clear_hitl_chunks()
    await ws.send(json.dumps({"type": "hitl.get", "run_id": run_id, "node_run_id": pending["node_run_id"]}))
    deadline = asyncio.get_event_loop().time() + 10.0
    while asyncio.get_event_loop().time() < deadline:
        while bus._hitl_chunks:  # private buffer, see pipeline_improver_demo.py
            chunk = bus._hitl_chunks.pop(0)
            if chunk.get("final"):
                return _proposal_of(chunk)
        await asyncio.sleep(0.1)
    raise asyncio.TimeoutError("Timed out waiting for the proposal's final chunk")


def _proposal_of(chunk: dict) -> dict:
    """The review block's in-band output is the render node's output: `{"proposal": "<json>"}`."""
    for block in chunk.get("content_blocks") or []:
        if isinstance(block, dict) and block.get("type") == "review":
            return json.loads(json.loads(block["in_band_output"])["proposal"])
    raise RuntimeError("The review gate carried no proposal")


def _print_proposal(proposal: dict, turn: int) -> None:
    print()
    print(f"--- Proposal (turn {turn}{', edited' if proposal.get('edited') else ''}) ---")
    print(f"Error : {proposal['error_message']}")
    print(f"File  : {proposal['file']}")
    print(f"Field : {proposal['field']}")
    print(f"Fix   : {proposal['summary']}")
    print(proposal["diff"] or "(no content change)")
    print("--------------")


async def _decide(ws, bus, run_id: str, pending: dict, decision: str, feedback: str | None) -> None:
    print(f"=== Sending decision: {decision!r} ===")
    await ws.send(json.dumps({
        "type": "hitl.review.decide", "run_id": run_id, "node_run_id": pending["node_run_id"],
        "decision": decision, **({"feedback": feedback} if feedback is not None else {}),
    }))
    await bus.wait_response("hitl.review.decide_ok", timeout=60.0)


async def _wait_next_gate_turn(bus, answered: dict) -> dict:
    """The edit loop re-opens the gate on the same node run with a higher `turn_index`."""
    answered_turn = int(answered.get("turn_index") or 0)

    def reopened() -> bool:
        current = bus._hitl_pending.get(_GATE_NODE_SHORT_ID)
        return current is not None and int(current.get("turn_index") or 0) > answered_turn

    await bus._wait_condition(reopened, _HITL_TIMEOUT_S)
    return bus._hitl_pending[_GATE_NODE_SHORT_ID]


async def _project_id_for(ws, bus, workspace_path: str) -> str:
    reply = await _call(ws, bus, {"type": "list_projects"}, "projects_list")
    for project in reply.get("projects", []):
        if project.get("workspace_path") == workspace_path:
            return project["id"]
    raise RuntimeError(f"No project registered for workspace {workspace_path!r}")


async def _cancel_run(ws, bus, run_id: str, project_id: str) -> None:
    await _call(ws, bus, {"type": "runs.cancel", "run_id": run_id, "project_id": project_id}, "runs.cancel_ok")
    await bus.wait_run_state(run_id, "cancelled", 60.0)


async def _drive_helper(ws, bus, args: argparse.Namespace, workspace_path: str, scenario: Scenario) -> str:
    """Trigger the helper, resolve its gate per the chosen decision, and return the final verdict line."""
    target = _workspace_file(workspace_path, scenario.target_path)
    bytes_before = target.read_bytes()
    pipeline_id = await rt._find_pipeline_id(ws, bus, workspace_path, _HELPER_PIPELINE_CONFIG)
    inputs = {
        "error_class": scenario.error_class, "error_message": scenario.error_message,
        "target_path": scenario.target_path, "document": "", "field_hint": "",
    }
    print(f"=== Triggering editor-fix-helper ({scenario.error_class}) on {scenario.target_path} ===")
    run_id = await rt.step_trigger(ws, bus, {"inputs": inputs}, pipeline_id, "mock")
    print(f"  run_id: {run_id}")
    pending = await bus.wait_hitl_pending(_GATE_NODE_SHORT_ID, _HITL_TIMEOUT_S)
    _print_proposal(await _fetch_proposal(ws, bus, run_id, pending), pending.get("turn_index", 0))
    print(f"  workspace file unchanged before a decision: {target.read_bytes() == bytes_before}")

    if args.reject:
        await _cancel_run(ws, bus, run_id, await _project_id_for(ws, bus, workspace_path))
        identical = target.read_bytes() == bytes_before
        print(f"Target byte-identical after reject: {identical}")
        return "rejected" if identical else "ERROR: a rejected proposal changed the workspace"

    if args.edit:
        edited = Path(args.edit).read_text(encoding="utf-8")
        await _decide(ws, bus, run_id, pending, "rejected", json.dumps({"edited_content": edited}))
        pending = await _wait_next_gate_turn(bus, pending)
        _print_proposal(await _fetch_proposal(ws, bus, run_id, pending), pending.get("turn_index", 0))
    await _decide(ws, bus, run_id, pending, "approved", None)
    await bus.wait_run_state(run_id, "completed", _RUN_TIMEOUT_S)
    print("  run completed")
    remaining = await scenario.recheck(ws, bus, workspace_path, scenario)
    return "resolved" if remaining is None else f"not resolved: still reported: {remaining}"


async def _run(args: argparse.Namespace) -> int:
    repo_root = Path(__file__).resolve().parent.parent.parent
    server_url, workspace_path, _state_db = rt._resolve_server_config(repo_root)
    token = args.token or rt._resolve_token_from_keyring()
    if not token and not args.no_auth:
        print("ERROR: no session token; pass --token or run against --no-auth", file=sys.stderr)
        return 1

    verdict = "ERROR: the helper did not run"
    scenario = None
    async with websockets.connect(args.url or server_url) as ws:
        await rt._authenticate(ws, token)
        bus = rt.EventBus()
        recv_task = asyncio.create_task(rt.receive_loop(ws, bus))
        try:
            scenario = await _build_scenario(ws, bus, args, workspace_path)
            verdict = await _drive_helper(ws, bus, args, workspace_path, scenario)
        finally:
            recv_task.cancel()
            try:
                await recv_task
            except asyncio.CancelledError:
                pass
            if scenario is not None and scenario.remove_after:
                _workspace_file(workspace_path, scenario.target_path).unlink(missing_ok=True)

    print()
    print(f"Outcome: {verdict}")
    failed = verdict.startswith("ERROR")
    print("Done (with errors)." if failed else "Done.")
    return 1 if failed else 0


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--url", default=None)
    parser.add_argument("--token", default=None)
    parser.add_argument("--no-auth", action="store_true", help="No-auth mode.")
    parser.add_argument(
        "--class", dest="error_class", required=True,
        choices=["schema", "mapping", "edge", "read-only"], help="The editor error class to hand over.",
    )
    parser.add_argument("--non-clearing", action="store_true", help="Schema class: a fix that leaves the error.")
    decision = parser.add_mutually_exclusive_group(required=True)
    decision.add_argument("--approve", action="store_true", help="Approve the proposal and re-check.")
    decision.add_argument("--edit", metavar="FILE", help="Submit FILE's text as the edited fix, then approve.")
    decision.add_argument("--reject", action="store_true", help="Reject: cancel the run, leave the target unchanged.")
    args = parser.parse_args()
    if args.non_clearing and args.error_class != "schema":
        parser.error("--non-clearing applies to --class schema only")
    sys.exit(asyncio.run(_run(args)))


if __name__ == "__main__":
    main()
