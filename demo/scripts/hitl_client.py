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

"""Demo HITL WebSocket client.

Connects to the Artalized server, authenticates, waits for a pending HITL
item, fetches the full prompt via hitl.get (streaming chunks), and either
sends a mid-dialogue message (hitl.respond.message) or a finalising accept
(hitl.respond.accept) per REQ-SERVER-021.

Usage:
    python demo/scripts/hitl_client.py \\
        [--url ws://127.0.0.1:8765]   \\
        [--id-token <google-id-token>] \\
        [--session-token <token>]      \\
        [--message <text>]             \\
        [--choice <value>]             \\
        [--timeout <seconds>]

Authentication: provide either --id-token (fresh Google OAuth token) or
--session-token (from a previous auth). At least one must be given.

If --message is provided the client sends a mid-dialogue hitl.respond.message
and exits without unblocking the node (the pipeline stays paused). Omit
--message to send a finalising hitl.respond.accept that unblocks the node
and resumes the pipeline.

If the fetched turn carries a `choice` content block (REQ-SERVER-009), its
options are printed; pass --choice <value> to answer it via the
`selected_choice` field on whichever hitl.respond.* call --message selects.
A --choice value that does not match an offered option is rejected by the
server (`invalid_choice`) and printed as returned.
"""

import argparse
import asyncio
import json
import sys


async def _send(ws, message: dict) -> None:
    await ws.send(json.dumps(message))


async def _recv(ws, timeout: float) -> dict:
    return json.loads(await asyncio.wait_for(ws.recv(), timeout=timeout))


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


async def _wait_for_hitl_pending(ws, timeout: float) -> dict:
    print("Waiting for hitl.pending push notification...")
    deadline = asyncio.get_event_loop().time() + timeout
    while True:
        remaining = deadline - asyncio.get_event_loop().time()
        if remaining <= 0:
            print("ERROR: Timed out waiting for hitl.pending.", file=sys.stderr)
            sys.exit(1)
        msg = await _recv(ws, min(remaining, 5.0))
        if msg.get("type") == "hitl.pending":
            return msg


async def _fetch_prompt(
    ws, run_id: str, node_run_id: str, timeout: float
) -> tuple[str, int, list[dict] | None]:
    """Fetch the full prompt for the currently-open HITL turn.

    Returns a (prompt_text, turn_index, content_blocks) tuple. turn_index is
    zero-based within the node-run and must be echoed back in the subsequent
    hitl.respond.* call. content_blocks (REQ-SERVER-009) is the structured
    content attached to the turn's final chunk, or None for a plain
    text-only turn.
    """
    await _send(ws, {"type": "hitl.get", "run_id": run_id, "node_run_id": node_run_id})
    chunks: list[str] = []
    turn_index: int = 0
    content_blocks: list[dict] | None = None
    while True:
        msg = await _recv(ws, timeout)
        if msg.get("type") == "error":
            print(f"hitl.get refused: {msg}", file=sys.stderr)
            sys.exit(1)
        if msg.get("type") != "hitl.get_chunk":
            print(f"Unexpected message while fetching prompt: {msg}", file=sys.stderr)
            sys.exit(1)
        chunks.append(msg.get("content", ""))
        turn_index = msg.get("turn_index", 0)
        if msg.get("final"):
            content_blocks = msg.get("content_blocks")
            break
    return "".join(chunks), turn_index, content_blocks


def _print_choice_options(content_blocks: list[dict] | None) -> None:
    """Print the labeled options of the turn's `choice` content block, if any."""
    for block in content_blocks or []:
        if block.get("type") != "choice":
            continue
        print("--- Choices ---")
        for option in block.get("options", []):
            if isinstance(option, dict):
                print(f"  {option.get('value')}  ({option.get('label')})")
            else:
                print(f"  {option}")
        print("---------------\n")
        return


async def _send_message(
    ws, run_id: str, node_run_id: str, turn_index: int, text: str, choice: str | None, timeout: float
) -> None:
    """Send a mid-dialogue hitl.respond.message; node stays paused."""
    request: dict = {
        "type": "hitl.respond.message",
        "run_id": run_id,
        "node_run_id": node_run_id,
        "turn_index": turn_index,
        "response": text,
    }
    if choice is not None:
        request["selected_choice"] = choice
    await _send(ws, request)
    result = await _recv(ws, timeout=timeout)
    if result.get("type") == "hitl.respond.message_ok":
        print("Message sent. Node remains paused — pipeline did not resume.")
    else:
        print(f"Unexpected reply: {result}", file=sys.stderr)
        sys.exit(1)


async def _send_accept(
    ws, run_id: str, node_run_id: str, turn_index: int, choice: str | None, timeout: float
) -> None:
    """Send a finalising hitl.respond.accept; node unblocks and pipeline resumes."""
    request: dict = {
        "type": "hitl.respond.accept",
        "run_id": run_id,
        "node_run_id": node_run_id,
        "turn_index": turn_index,
    }
    if choice is not None:
        request["selected_choice"] = choice
    await _send(ws, request)
    result = await _recv(ws, timeout=timeout)
    if result.get("type") == "hitl.respond.accept_ok":
        print("Accept submitted. Pipeline will resume.")
    else:
        print(f"Unexpected reply: {result}", file=sys.stderr)
        sys.exit(1)


async def _run(args: argparse.Namespace) -> None:
    try:
        import websockets
    except ImportError:
        print("ERROR: websockets package not installed. Run: pip install websockets", file=sys.stderr)
        sys.exit(1)

    async with websockets.connect(args.url) as ws:
        await _authenticate(ws, args, timeout=10.0)

        pending = await _wait_for_hitl_pending(ws, timeout=float(args.timeout))
        run_id = pending["run_id"]
        node_run_id = pending["node_run_id"]
        node_label = pending.get("node_label") or "unknown"

        print(f"\nHITL item received:")
        print(f"  Node label : {node_label}")
        print(f"  Run ID     : {run_id}")
        print(f"  Node run ID: {node_run_id}")

        print("\nFetching full prompt context...")
        prompt, turn_index, content_blocks = await _fetch_prompt(ws, run_id, node_run_id, timeout=10.0)
        print("\n--- Prompt ---")
        print(prompt)
        print("--------------\n")
        _print_choice_options(content_blocks)

        if args.message:
            print(f"Sending mid-dialogue message: {args.message!r}")
            if args.choice:
                print(f"  with selected_choice: {args.choice!r}")
            await _send_message(
                ws, run_id, node_run_id, turn_index, args.message, args.choice, timeout=10.0
            )
        else:
            print("Sending finalising accept...")
            if args.choice:
                print(f"  with selected_choice: {args.choice!r}")
            await _send_accept(ws, run_id, node_run_id, turn_index, args.choice, timeout=10.0)


def main() -> None:
    parser = argparse.ArgumentParser(description="Demo HITL WebSocket client")
    parser.add_argument("--url", default="ws://127.0.0.1:8765", help="Server WebSocket URL")
    parser.add_argument("--id-token", default=None, help="Google ID token for authentication")
    parser.add_argument("--session-token", default=None, help="Session token from a prior auth")
    parser.add_argument(
        "--message",
        default=None,
        help=(
            "Send a mid-dialogue hitl.respond.message with this text; node stays paused. "
            "Omit to send a finalising hitl.respond.accept instead."
        ),
    )
    parser.add_argument(
        "--choice",
        default=None,
        help=(
            "Answer the turn's choice content block by sending this value as "
            "selected_choice alongside whichever hitl.respond.* call --message selects."
        ),
    )
    parser.add_argument("--timeout", type=int, default=300, help="Max seconds to wait for push")
    args = parser.parse_args()

    asyncio.run(_run(args))


if __name__ == "__main__":
    main()
