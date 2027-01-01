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

"""Demo run-control WebSocket client (REQ-SERVER-037).

Connects to the Artalized server, authenticates, sends one of
`runs.pause` / `runs.resume` / `runs.cancel` for a given run, and prints the
reply. Modelled on `demo/scripts/hitl_client.py`'s connect/authenticate
shape, but with `--session-token`'s no-auth default (an empty string is what
a server started with `--no-auth` accepts, mirroring
`demo/scripts/trigger_and_watch.py`) so the live-server walkthrough in
doc/demo.md needs no separate auth step.

Usage:
    python demo/scripts/run_control_client.py pause \\
        --run-id <uuid> --project-id <uuid> [--url ws://127.0.0.1:8765]

    python demo/scripts/run_control_client.py resume \\
        --run-id <uuid> --project-id <uuid>

    python demo/scripts/run_control_client.py cancel \\
        --run-id <uuid> --project-id <uuid>

Authentication: provide either --id-token (fresh Google OAuth token) or
--session-token (default "", which a --no-auth server accepts as an
anonymous session).
"""

import argparse
import asyncio
import json
import sys

_VERB_TO_REQUEST_TYPE = {
    "pause": "runs.pause",
    "resume": "runs.resume",
    "cancel": "runs.cancel",
}


async def _send(ws, message: dict) -> None:
    await ws.send(json.dumps(message))


async def _recv(ws, timeout: float) -> dict:
    return json.loads(await asyncio.wait_for(ws.recv(), timeout=timeout))


async def _authenticate(ws, args, timeout: float) -> None:
    if args.id_token:
        await _send(ws, {"type": "auth", "id_token": args.id_token})
    else:
        # Empty by default -- what a --no-auth server accepts as an
        # anonymous session (mirrors trigger_and_watch.py's authenticate()).
        await _send(ws, {"type": "resume", "session_token": args.session_token})

    resp = await _recv(ws, timeout)
    if resp.get("type") != "auth_ok":
        print(f"Authentication failed: {resp}", file=sys.stderr)
        sys.exit(1)
    print(f"Authenticated as {resp.get('user_id', 'unknown')}")


async def _run_control(args) -> None:
    try:
        import websockets
    except ImportError:
        print("ERROR: websockets package not installed. Run: pip install websockets", file=sys.stderr)
        sys.exit(1)

    request_type = _VERB_TO_REQUEST_TYPE[args.verb]
    async with websockets.connect(args.url) as ws:
        await _authenticate(ws, args, args.timeout)

        request = {
            "type": request_type,
            "run_id": args.run_id,
            "project_id": args.project_id,
        }
        print(f"Sending {request}")
        await _send(ws, request)
        resp = await _recv(ws, args.timeout)
        print(json.dumps(resp, indent=2))
        if resp.get("type") == "error":
            sys.exit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "verb", choices=sorted(_VERB_TO_REQUEST_TYPE), help="Which run-control verb to send"
    )
    parser.add_argument("--url", default="ws://127.0.0.1:8765", help="Server WebSocket URL")
    parser.add_argument("--run-id", required=True, help="Target run id")
    parser.add_argument("--project-id", required=True, help="Owning project id")
    parser.add_argument("--id-token", default=None, help="Google ID token for authentication")
    parser.add_argument(
        "--session-token",
        default="",
        help='Session token from a prior auth ("" for --no-auth, the default)',
    )
    parser.add_argument("--timeout", type=int, default=30, help="Max seconds to wait for a reply")
    args = parser.parse_args()

    asyncio.run(_run_control(args))


if __name__ == "__main__":
    main()
