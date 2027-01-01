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

"""Demo client for the Autonomous Pipeline Monitor (REQ-PLATFORM-030).

Triggers `monitor-target-example` as a live TARGET run, then drives the
monitor's own two MCP tools directly against it -- the same tool calls the
`autonomous-pipeline-monitor` pipeline's own agent node makes -- to show the
full mechanism end to end against a real, concurrently-running pipeline:

  1. Trigger the target pipeline and wait for it to complete.
  2. Read its completed node outputs via `list_target_run_node_outputs`
     (AC-002: the state-store read path, never the target's own process/API).
  3. Propose a low-confidence amendment (below the target's declared
     `confidence_threshold: "0.5"`) -- queued for human review, not applied
     (AC-004). Prints the resulting `monitor_amendments` row.
  4. Trigger a second target run and, without waiting for it to finish,
     immediately propose a high-confidence amendment (at/above threshold) --
     applied autonomously (AC-005): to the queued config of a not-yet-started
     node, or via pause/patch/resume if the race lands on a running node.
     Whichever outcome the real timing produces is printed and explained --
     this genuinely races against the target's own execution, so the result
     is not scripted to a fixed branch.

Does not trigger `autonomous-pipeline-monitor` itself: that pipeline's own
mock workflow (packs/artalized/mock-workflows/monitor-observe.yaml) only
proves its pipeline wiring in isolation (see packs/artalized/tests/monitor.yaml)
-- it cannot thread a dynamically-triggered target's real run_id into a
scripted mock scenario. This script instead drives the exact same MCP tools
the monitor's real agent node would call, directly, against genuine target-run
data -- the honest way to demonstrate the mechanism without a live LLM.

Usage:
    python demo/scripts/monitor-demo.py --no-auth
"""

import argparse
import asyncio
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import run_tests as rt  # see sys.path.insert above

_TARGET_PIPELINE_CONFIG = ".artalized/pipelines/monitor-target-example.yaml"
_MCP_TOOL_TIMEOUT_S = 10.0


class _McpClientError(Exception):
    pass


class _McpClient:
    """Minimal MCP JSON-RPC-over-stdio client (mirrors mock/artalized_mock/mcp_client.py).

    Self-contained rather than imported from the `mock` package: this script
    lives in `demo/`, a separate Python project from `mock/`, and the two
    packages are not installed into a common environment by default.
    """

    def __init__(self, command: str, env: dict[str, str]) -> None:
        self._command = command
        self._env = env
        self._process: subprocess.Popen | None = None
        self._request_id = 0

    def start(self) -> None:
        full_env = {**os.environ, **self._env}
        self._process = subprocess.Popen(
            [self._command], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, env=full_env, text=True,
        )
        self._send_request("initialize", {
            "protocolVersion": "2024-11-05", "capabilities": {},
            "clientInfo": {"name": "monitor-demo", "version": "0.1.0"},
        })
        self._send_notification("notifications/initialized", {})

    def stop(self) -> None:
        if self._process:
            self._process.terminate()
            try:
                self._process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._process.kill()
            self._process = None

    def call_tool(self, tool_name: str, arguments: dict) -> dict:
        response = self._send_request("tools/call", {"name": tool_name, "arguments": arguments})
        if "error" in response:
            raise _McpClientError(f"{tool_name}: {response['error']}")
        return response.get("result", {})

    def _send_request(self, method: str, params: dict) -> dict:
        self._request_id += 1
        message = {"jsonrpc": "2.0", "id": self._request_id, "method": method, "params": params}
        self._write(message)
        return self._read_response(self._request_id)

    def _send_notification(self, method: str, params: dict) -> None:
        self._write({"jsonrpc": "2.0", "method": method, "params": params})

    def _write(self, message: dict) -> None:
        assert self._process is not None and self._process.stdin is not None
        self._process.stdin.write(json.dumps(message) + "\n")
        self._process.stdin.flush()

    def _read_response(self, expected_id: int) -> dict:
        assert self._process is not None and self._process.stdout is not None
        while True:
            line = self._process.stdout.readline()
            if not line:
                stderr = self._process.stderr.read() if self._process.stderr else ""
                raise _McpClientError(f"MCP server closed stdout unexpectedly. stderr: {stderr}")
            message = json.loads(line)
            if message.get("id") == expected_id:
                return message


def _mcp_server_exe(repo_root: Path) -> str:
    candidate = repo_root / ".venv" / "bin" / "artalized-mcp-server"
    return str(candidate) if candidate.is_file() else "artalized-mcp-server"


def _call_tool(client: _McpClient, name: str, arguments: dict) -> dict:
    result = client.call_tool(name, arguments)
    content = result.get("content", [])
    joined = "\n".join(block.get("text", "") for block in content if isinstance(block, dict))
    if result.get("isError"):
        print(f"    [tool error] {name}: {joined}")
        return {}
    try:
        return json.loads(joined)
    except json.JSONDecodeError:
        print(f"    [tool result, non-JSON] {name}: {joined}")
        return {}


def _print_amendment_row(db_path: Path, target_run_id: str) -> None:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            "SELECT * FROM monitor_amendments WHERE target_run_id = ? ORDER BY id DESC LIMIT 1",
            (target_run_id,),
        ).fetchone()
    finally:
        conn.close()
    if row is None:
        print("    (no monitor_amendments row found)")
        return
    print(
        f"    monitor_amendments row: id={row['id']} status={row['status']} "
        f"confidence={row['confidence']} patch={row['patch']}"
    )


def _print_pending_patch_row(db_path: Path, run_id: str, node_id: str) -> None:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            "SELECT * FROM pending_node_patches WHERE run_id = ? AND node_id = ?",
            (run_id, node_id),
        ).fetchone()
    finally:
        conn.close()
    if row is None:
        print("    (no pending_node_patches row -- the race did not land here; see result above)")
        return
    print(f"    pending_node_patches row: patch={row['patch']} confidence={row['confidence']}")


async def _run(args: argparse.Namespace) -> int:
    import websockets

    repo_root = Path(__file__).resolve().parent.parent.parent
    server_url, workspace_path, state_db = rt._resolve_server_config(repo_root)
    token = args.token or rt._resolve_token_from_keyring()
    if not token and not args.no_auth:
        print("ERROR: no session token; pass --token or run against --no-auth", file=sys.stderr)
        return 1

    mcp_exe = _mcp_server_exe(repo_root)
    client = _McpClient(mcp_exe, {
        "ARTALIZED_RUN_ID": "demo-monitor",
        "ARTALIZED_NODE_ID": "observe",
        "ARTALIZED_DB_PATH": str(state_db),
    })

    async with websockets.connect(server_url) as ws:
        await rt._authenticate(ws, token)
        bus = rt.EventBus()
        recv_task = asyncio.create_task(rt.receive_loop(ws, bus))
        client.start()
        try:
            pipeline_id = await rt._find_pipeline_id(ws, bus, workspace_path, _TARGET_PIPELINE_CONFIG)

            print("=== Step 1: trigger target run A, wait for completion ===")
            run_a = await rt.step_trigger(ws, bus, {}, pipeline_id, None)
            print(f"  target run A: {run_a}")
            await bus.wait_run_state(run_a, "completed", 30.0)
            print("  run A completed")

            print()
            print("=== Step 2: read target A's outputs via list_target_run_node_outputs ===")
            outputs = _call_tool(client, "list_target_run_node_outputs", {"target_run_id": run_a})
            for entry in outputs.get("new_outputs", []):
                print(f"    node={entry['node_id']} status={entry['status']} output={entry['output']!r}")
            print(f"    target_run_status={outputs.get('target_run_status')}")

            print()
            print("=== Step 3: propose a LOW-confidence amendment (below threshold 0.5) ===")
            result = _call_tool(client, "propose_or_apply_node_amendment", {
                "target_run_id": run_a, "target_node_id": "draft",
                "patch": {"model": "opus"}, "confidence": 0.3,
                "rationale": "demo: illustrative low-confidence proposal",
            })
            print(f"    result: {result}")
            _print_amendment_row(state_db, run_a)

            print()
            print("=== Step 4: trigger target run B, race a HIGH-confidence amendment ===")
            run_b = await rt.step_trigger(ws, bus, {}, pipeline_id, None)
            print(f"  target run B: {run_b}")
            result = _call_tool(client, "propose_or_apply_node_amendment", {
                "target_run_id": run_b, "target_node_id": "finalize",
                "patch": {"model": "opus"}, "confidence": 0.9,
                "rationale": "demo: illustrative high-confidence proposal",
            })
            print(f"    result: {result}")
            applied = result.get("applied")
            if applied == "pending_dispatch":
                print("    (won the race: 'finalize' had not started yet)")
                _print_pending_patch_row(state_db, run_b, "finalize")
            elif applied == "patched_running":
                print("    (raced into 'finalize' while it was already running -- patched via pause/resume)")
            elif applied == "too_late":
                print("    (lost the race: 'finalize' had already finished)")
            else:
                print(f"    (unexpected result -- inspect above: {result})")

            await bus.wait_run_state(run_b, "completed", 30.0)
            print("  run B completed")
        finally:
            client.stop()
            recv_task.cancel()
            try:
                await recv_task
            except asyncio.CancelledError:
                pass

    print()
    print("Done.")
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=None)
    parser.add_argument("--token", default=None)
    parser.add_argument(
        "--no-auth", action="store_true",
        help="No-auth mode: the server must be started with --no-auth.",
    )
    args = parser.parse_args()
    sys.exit(asyncio.run(_run(args)))


if __name__ == "__main__":
    main()
