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

"""Demo client for mode-gated multi-user write access.

Exercises the server contract introduced for multi-user write enforcement
against a running Artalized server:

* the server-instance-wide multi-user-write toggle
  (workspace_multi_user_write_set / _status), and
* the per-project allowlist access level
  (allowlist_set_access), surfaced in list_allowlist.

The script connects, authenticates, then runs a scripted sequence that prints
the server's responses so an operator can observe the mode gate. The exact
write-enforcement outcome (a non-owner authoring a prompt) is observed in the
UI / via hitl_client.py; this script drives the control surface (toggle +
set-access) and reports the effective state the clients use to render.

Usage:
    python demo/scripts/multi_user_write_demo.py \\
        [--url ws://127.0.0.1:8765] \\
        [--session-token <token> | --id-token <token>] \\
        --project <project-id> \\
        --participant <email>

In oauth-personal mode the toggle calls succeed but the set response carries a
warning, and the status reports effective=false (the mode overrides the toggle).
In api-key mode the toggle becomes effective and a read-write participant may
author prompts.
"""

import argparse
import asyncio
import json
import sys

import websockets


async def _send(ws, message: dict) -> None:
    await ws.send(json.dumps(message))


async def _recv(ws, timeout: float) -> dict:
    return json.loads(await asyncio.wait_for(ws.recv(), timeout=timeout))


async def _request(ws, message: dict, timeout: float) -> dict:
    await _send(ws, message)
    return await _recv(ws, timeout)


async def _authenticate(ws, args, timeout: float) -> None:
    if args.session_token:
        await _send(ws, {"type": "resume", "session_token": args.session_token})
    elif args.id_token:
        await _send(ws, {"type": "auth", "id_token": args.id_token})
    else:
        print("ERROR: provide --id-token or --session-token", file=sys.stderr)
        sys.exit(1)
    resp = await _recv(ws, timeout)
    if resp.get("type") != "auth_ok":
        print(f"Authentication failed: {resp}", file=sys.stderr)
        sys.exit(1)
    print(f"Authenticated as {resp.get('user_id', 'unknown')}")


async def _run_flow(args) -> None:
    timeout = float(args.timeout)
    async with websockets.connect(args.url) as ws:
        await _authenticate(ws, args, timeout)

        print("\n== Allowlist the participant (defaults to read-only) ==")
        print(await _request(
            ws,
            {"type": "allowlist_add", "project_id": args.project, "email": args.participant},
            timeout,
        ))

        print("\n== Enable the multi-user-write toggle ==")
        set_resp = await _request(
            ws, {"type": "workspace_multi_user_write_set", "enabled": True}, timeout
        )
        print(set_resp)
        if set_resp.get("warning"):
            print(f"  warning: {set_resp['warning']}")

        print("\n== Toggle status (effective == enabled and api-key mode) ==")
        print(await _request(ws, {"type": "workspace_multi_user_write_status"}, timeout))

        print("\n== Promote the participant to read-write ==")
        print(await _request(
            ws,
            {
                "type": "allowlist_set_access",
                "project_id": args.project,
                "email": args.participant,
                "access": "read-write",
            },
            timeout,
        ))

        print("\n== Allowlist now shows the access level ==")
        print(await _request(
            ws, {"type": "list_allowlist", "project_id": args.project}, timeout
        ))

        print(
            "\nA read-write participant may now author prompts in api-key mode. "
            "Drive the actual write with demo/scripts/hitl_client.py as the "
            "participant and observe acceptance; then disable the toggle below "
            "and observe rejection."
        )

        print("\n== Disable the multi-user-write toggle ==")
        print(await _request(
            ws, {"type": "workspace_multi_user_write_set", "enabled": False}, timeout
        ))
        print(await _request(ws, {"type": "workspace_multi_user_write_status"}, timeout))


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Multi-user write access demo client")
    parser.add_argument("--url", default="ws://127.0.0.1:8765")
    parser.add_argument("--id-token", dest="id_token", default=None)
    parser.add_argument("--session-token", dest="session_token", default=None)
    parser.add_argument("--project", required=True, help="Project id whose allowlist is edited")
    parser.add_argument("--participant", required=True, help="Participant email to allowlist")
    parser.add_argument("--timeout", default=10.0, type=float)
    return parser.parse_args(argv)


def main() -> None:
    args = _parse_args()
    asyncio.run(_run_flow(args))


if __name__ == "__main__":
    main()
