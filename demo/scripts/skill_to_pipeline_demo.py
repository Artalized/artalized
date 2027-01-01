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


"""Demo client for skill-to-pipeline (REQ-PLATFORM-053).

Stages a small demo skill (`demo-skill/SKILL.md`) and a pipeline-agnostic exercises file
(`demo-skill.exercises.json`) into the demo workspace, triggers `skill-to-pipeline-example` over the
server's WebSocket API on the mock binding, approves the improver's closing review gate (the one
interaction point), then prints the comparison report skill-to-pipeline rendered from the improver's
findings file: the vetted pipeline's figures beside the skill baseline's.

The server of a source checkout must run with `ARTALIZED_SANDBOX=disabled`: the improver's scripts
call `artalized-engine`, which the extension sandbox refuses to expose from an editable install.

Usage:
    python demo/scripts/skill_to_pipeline_demo.py --no-auth
"""

import argparse
import asyncio
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import pipeline_improver_demo as improver_demo  # noqa: E402 - see sys.path.insert above
import run_tests as rt  # noqa: E402 - see sys.path.insert above

_SKILL_DIRECTORY = "demo-skill"
_EXERCISES_FILE = "demo-skill.exercises.json"
_REPORT_FILE = ".artalized/pipelines/demo-skill.skill-vetting-report.md"
_SKILL_TEXT = "---\nname: demo-skill\ndescription: Demo skill that prints a greeting.\n---\n\nPrint a short greeting and stop.\n"
_EXERCISES = {
    "schema_version": 1,
    "exercises": {
        "completes": {
            "description": "The pipeline runs to completion in a one-commit sandbox.",
            "trigger_inputs": {},
            "workspace_snapshot": {"recipe": {"commits": [{"message": "seed", "files": {"README.md": "demo\n"}}]}},
            "checks": [{"type": "run_status", "equals": "completed"}],
        }
    },
}


def _stage_fixtures(workspace_path: str) -> None:
    root = Path(workspace_path)
    (root / _SKILL_DIRECTORY).mkdir(parents=True, exist_ok=True)
    (root / _SKILL_DIRECTORY / "SKILL.md").write_text(_SKILL_TEXT, encoding="utf-8")
    (root / _EXERCISES_FILE).write_text(json.dumps(_EXERCISES, indent=2), encoding="utf-8")


async def _wait_review_gate(bus: rt.EventBus, run_id: str) -> dict:
    """The pending review gate, or an immediate error when the run ends before it opens."""
    gate = asyncio.create_task(bus.wait_hitl_pending(improver_demo._GATE_NODE_SHORT_ID, improver_demo._HITL_TIMEOUT_S))
    run_end = asyncio.create_task(bus.wait_run_state(run_id, "completed", improver_demo._RUN_TIMEOUT_S))
    try:
        await asyncio.wait({gate, run_end}, return_when=asyncio.FIRST_COMPLETED)
        if not gate.done():
            await run_end
            raise RuntimeError(f"run {run_id!r} completed without opening the review gate")
        return gate.result()
    finally:
        gate.cancel()
        run_end.cancel()
        await asyncio.gather(gate, run_end, return_exceptions=True)


async def _run(args: argparse.Namespace) -> int:
    import websockets

    repo_root = Path(__file__).resolve().parent.parent.parent
    server_url, workspace_path, _state_db = rt._resolve_server_config(repo_root)
    server_url = args.url or server_url
    token = args.token or rt._resolve_token_from_keyring()
    if not token and not args.no_auth:
        print("ERROR: no session token; pass --token or run against --no-auth", file=sys.stderr)
        return 1
    _stage_fixtures(workspace_path)

    async with websockets.connect(server_url) as ws:
        await rt._authenticate(ws, token)
        bus = rt.EventBus()
        receive_task = asyncio.create_task(rt.receive_loop(ws, bus))
        try:
            pipeline_id = await rt._find_pipeline_id(ws, bus, workspace_path, ".artalized/pipelines/skill-to-pipeline-example.yaml")
            print("\n=== Triggering skill-to-pipeline-example ===")
            run_id = await rt.step_trigger(ws, bus, {"inputs": {}}, pipeline_id, "mock")
            print(f"  run_id: {run_id}")
            print("\n=== Waiting for the improver's review gate ===")
            pending = await _wait_review_gate(bus, run_id)
            await improver_demo._answer_gate(ws, bus, run_id, pending, "approved", None)
            await bus.wait_run_state(run_id, "completed", improver_demo._RUN_TIMEOUT_S)
            print("  run completed")
        finally:
            receive_task.cancel()
            try:
                await receive_task
            except asyncio.CancelledError:
                pass

    report_path = Path(workspace_path) / _REPORT_FILE
    print(f"\nReport file: {report_path} (exists: {report_path.is_file()})")
    if not report_path.is_file():
        print("ERROR: skill-to-pipeline wrote no report", file=sys.stderr)
        return 1
    print(report_path.read_text(encoding="utf-8"))
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=None)
    parser.add_argument("--token", default=None)
    parser.add_argument("--no-auth", action="store_true", help="No-auth mode.")
    sys.exit(asyncio.run(_run(parser.parse_args())))


if __name__ == "__main__":
    main()
