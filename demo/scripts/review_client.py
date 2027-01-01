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

"""Demo review-decision WebSocket client (REQ-PIPELINE-051).

Connects to the Artalized server, authenticates, waits for a pending review
node's HITL item (a `hitl_items` row carrying a `review` content block),
prints the reviewed producer node's in-band output and declared out-of-band
paths, then sends the human's decision via `hitl.review.decide` — headlessly,
with no UI session attached (AC-005).

Distinct from `demo/scripts/hitl_client.py`: that client drives an
interactive agent's `human_input` dialogue (`hitl.respond.message` /
`hitl.respond.accept`); this one drives a `type: review` node's closed
approve/reject decision (`hitl.review.decide`) — the two are never the same
wire call, matching their distinct UI surfaces (AC-006).

Usage:
    python demo/scripts/review_client.py \\
        [--url ws://127.0.0.1:8765]      \\
        [--id-token <google-id-token>]   \\
        [--session-token <token>]        \\
        --decision approved|rejected     \\
        [--feedback <text>]              \\
        [--edited-output <json-or-text>] \\
        [--row INDEX:KEY=VALUE ...]      \\
        [--timeout <seconds>]

Authentication: provide either --id-token (fresh Google OAuth token) or
--session-token (from a previous auth). At least one must be given.

--feedback is required when --decision is 'rejected' — it becomes the input
the engine injects into the reviewed producer node's re-run. To exercise the
full loop-back demonstrated by demo/pipelines/review-gate.yaml, run this
script twice: once with --decision rejected --feedback "<text>" (the
producer re-runs and a fresh review turn opens), then again with
--decision approved (the run proceeds downstream).

--edited-output (REQ-SERVER-041) approves in one step with the reviewer's own
edit: the edited output passes downstream at once and the producer is not run
again. It is valid only with --decision approved. When the review block
carries a typed `output_schema` (as `draft_patch` in review-gate does, its
`outputs: {output: stdout}`), the value is a JSON object such as
'{"output": "patch v3 -- hand-edited"}'; otherwise it is sent as plain text.

--row (REQ-PIPELINE-129) edits one field of one row of a producer that
declares a `produces.decision_form` (as `check_recipe` in
demo/pipelines/decision-form.yaml does). It is repeatable, valid only with
--decision approved, and mutually exclusive with --edited-output. INDEX is the
zero-based row, KEY is the form's choice key or one of its text fields, and
VALUE is the new value; a choice must be one of the form's choices. The client
applies every --row edit to the producer's typed output and sends the whole
typed output as `edited_output`, for example
`--row 0:decision=swap --row 2:comment="no eggs left"`. Invalid edits are
refused locally, before the decision is sent.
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


async def _fetch_review_content(ws, run_id: str, node_run_id: str, timeout: float) -> dict | None:
    """Fetch the open turn and return its `review` content block, if any.

    Returns None when the turn carries no review content block — the caller
    treats that as "not a review node" and refuses to proceed, the same
    discriminator the server's `hitl.review.decide` handler enforces
    server-side (`not_a_review_item`).
    """
    await _send(ws, {"type": "hitl.get", "run_id": run_id, "node_run_id": node_run_id})
    content_blocks: list[dict] | None = None
    while True:
        msg = await _recv(ws, timeout)
        if msg.get("type") == "error":
            print(f"hitl.get refused: {msg}", file=sys.stderr)
            sys.exit(1)
        if msg.get("type") != "hitl.get_chunk":
            print(f"Unexpected message while fetching prompt: {msg}", file=sys.stderr)
            sys.exit(1)
        if msg.get("final"):
            content_blocks = msg.get("content_blocks")
            break
    for block in content_blocks or []:
        if block.get("type") == "review":
            return block
    return None


def _build_edited_output(review: dict, raw_value: str) -> object:
    """Shape `--edited-output` for the producer: a JSON object when it declares a typed schema.

    Exits with an error when a typed producer is given something that is not a
    JSON object, since the server would refuse it as `invalid_edited_output`.
    """
    if not review.get("output_schema"):
        return raw_value
    try:
        edited = json.loads(raw_value)
    except json.JSONDecodeError:
        edited = None
    if not isinstance(edited, dict):
        print(
            "ERROR: the producer declares a typed output schema "
            f"({sorted(review['output_schema'])}); --edited-output must be a JSON object.",
            file=sys.stderr,
        )
        sys.exit(1)
    return edited


def parse_row_spec(spec: str) -> tuple[int, str, str]:
    """Split a ``--row INDEX:KEY=VALUE`` spec into its row index, key and value.

    Raises ValueError when the spec is not of that shape or INDEX is not a
    non-negative integer. VALUE may be empty and may itself contain ``=``.
    """
    index_text, colon, remainder = spec.partition(":")
    key, equals, value = remainder.partition("=")
    if not colon or not equals or not key:
        raise ValueError(f"--row {spec!r} must look like INDEX:KEY=VALUE")
    if not index_text.isdigit():
        raise ValueError(f"--row {spec!r}: INDEX must be a non-negative integer")
    return int(index_text), key, value


def _decode_form_rows(review: dict) -> tuple[dict, list]:
    """Return the producer's typed output and its decision rows from a review block."""
    form = review["decision_form"]
    typed_output = json.loads(review["in_band_output"])
    rows = typed_output[form["rows"]]
    if isinstance(rows, str):
        rows = json.loads(rows)
    return typed_output, rows


def apply_row_edits(review: dict, row_specs: list[str]) -> dict:
    """Apply ``--row`` edits to a review block and return the full typed output.

    Only the edited fields of the rows change; every other row and field is
    sent back as the producer emitted it. Raises ValueError for a block with no
    decision form, a malformed spec, an unknown row index, a key that is not
    the form's choice key or one of its text fields, or a choice outside the
    form's choice set.
    """
    form = review.get("decision_form")
    if not form:
        raise ValueError("--row needs a producer that declares a decision form; this one has none")
    typed_output, rows = _decode_form_rows(review)
    choice_key = form["choice"]["key"]
    editable_keys = [choice_key, *form.get("text_fields", [])]
    for spec in row_specs:
        index, key, value = parse_row_spec(spec)
        if index >= len(rows):
            raise ValueError(f"--row {spec!r}: there is no row {index} ({len(rows)} rows)")
        if key not in editable_keys:
            raise ValueError(f"--row {spec!r}: {key!r} is not editable; use one of {editable_keys}")
        if key == choice_key and value not in form["choice"]["choices"]:
            raise ValueError(f"--row {spec!r}: {value!r} is not one of {form['choice']['choices']}")
        rows[index][key] = value
    typed_output[form["rows"]] = rows
    return typed_output


def _build_row_edited_output(review: dict, row_specs: list[str]) -> dict:
    """Shape the ``--row`` edits for the server, exiting with an error when one is invalid."""
    try:
        return apply_row_edits(review, row_specs)
    except ValueError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        sys.exit(1)


async def _send_decision(
    ws,
    run_id: str,
    node_run_id: str,
    decision: str,
    feedback: str | None,
    timeout: float,
    edited_output: object = None,
) -> None:
    request: dict = {
        "type": "hitl.review.decide",
        "run_id": run_id,
        "node_run_id": node_run_id,
        "decision": decision,
    }
    if feedback is not None:
        request["feedback"] = feedback
    if edited_output is not None:
        request["edited_output"] = edited_output
    await _send(ws, request)
    result = await _recv(ws, timeout=timeout)
    if result.get("type") == "hitl.review.decide_ok":
        if decision == "approved" and edited_output is not None:
            print("Approved with your edit. The edited output routes downstream.")
        elif decision == "approved":
            print("Approved. The reviewed output routes downstream.")
        else:
            print(
                "Rejected. The producer node re-runs with this feedback and "
                "opens a fresh review turn on the revised output."
            )
    elif result.get("type") == "error":
        print(
            f"Decision refused: {result.get('code')} "
            f"(field {result.get('field')!r}): {result.get('message')}",
            file=sys.stderr,
        )
        sys.exit(1)
    else:
        print(f"Unexpected reply: {result}", file=sys.stderr)
        sys.exit(1)


async def _run(args: argparse.Namespace) -> None:
    try:
        import websockets
    except ImportError:
        print(
            "ERROR: websockets package not installed. Run: pip install websockets", file=sys.stderr
        )
        sys.exit(1)

    async with websockets.connect(args.url) as ws:
        await _authenticate(ws, args, timeout=10.0)

        pending = await _wait_for_hitl_pending(ws, timeout=float(args.timeout))
        run_id = pending["run_id"]
        node_run_id = pending["node_run_id"]
        node_label = pending.get("node_label") or "unknown"

        print("\nHITL item received:")
        print(f"  Node label : {node_label}")
        print(f"  Run ID     : {run_id}")
        print(f"  Node run ID: {node_run_id}")

        print("\nFetching the open turn's review content...")
        review = await _fetch_review_content(ws, run_id, node_run_id, timeout=10.0)
        if review is None:
            print(
                "ERROR: the open turn carries no 'review' content block -- "
                "this is not a review node's decision (use hitl_client.py instead).",
                file=sys.stderr,
            )
            sys.exit(1)

        print("\n--- Review ---")
        print(f"  Producer node    : {review.get('producer_node_id')}")
        print(f"  In-band output   : {review.get('in_band_output')!r}")
        out_of_band = review.get("out_of_band_paths") or []
        if out_of_band:
            print("  Out-of-band paths:")
            for path in out_of_band:
                print(f"    - {path}")
        print("--------------\n")

        print(f"Sending decision: {args.decision!r}")
        if args.feedback:
            print(f"  with feedback: {args.feedback!r}")
        edited_output = None
        if args.edited_output is not None:
            edited_output = _build_edited_output(review, args.edited_output)
            print(f"  with edited output: {edited_output!r}")
        if args.row:
            edited_output = _build_row_edited_output(review, args.row)
            print(f"  with row edits {args.row}: {edited_output!r}")
        await _send_decision(
            ws,
            run_id,
            node_run_id,
            args.decision,
            args.feedback,
            timeout=10.0,
            edited_output=edited_output,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Demo review-decision WebSocket client")
    parser.add_argument("--url", default="ws://127.0.0.1:8765", help="Server WebSocket URL")
    parser.add_argument("--id-token", default=None, help="Google ID token for authentication")
    parser.add_argument("--session-token", default=None, help="Session token from a prior auth")
    parser.add_argument(
        "--decision",
        required=True,
        choices=["approved", "rejected"],
        help="The review decision to submit.",
    )
    parser.add_argument(
        "--feedback",
        default=None,
        help="Rejection feedback, injected into the producer node's re-run. Required when --decision is 'rejected'.",
    )
    parser.add_argument(
        "--edited-output",
        default=None,
        help=(
            "Approve with the reviewer's own edited output in one decision (only with "
            "--decision approved). A JSON object when the producer declares a typed output "
            "schema, plain text otherwise."
        ),
    )
    parser.add_argument(
        "--row",
        action="append",
        default=[],
        metavar="INDEX:KEY=VALUE",
        help=(
            "Edit one field of one row of a producer's decision form (repeatable; only with "
            "--decision approved, not with --edited-output). KEY is the form's choice key or "
            "one of its text fields, e.g. --row 0:decision=swap --row 2:comment='no eggs left'."
        ),
    )
    parser.add_argument("--timeout", type=int, default=300, help="Max seconds to wait for push")
    args = parser.parse_args()

    if args.decision == "rejected" and not args.feedback:
        print("ERROR: --feedback is required when --decision is 'rejected'", file=sys.stderr)
        sys.exit(1)

    if args.edited_output is not None and args.decision != "approved":
        print("ERROR: --edited-output is only valid with --decision approved", file=sys.stderr)
        sys.exit(1)

    if args.row and args.decision != "approved":
        print("ERROR: --row is only valid with --decision approved", file=sys.stderr)
        sys.exit(1)

    if args.row and args.edited_output is not None:
        print("ERROR: --row and --edited-output are mutually exclusive", file=sys.stderr)
        sys.exit(1)

    for spec in args.row:
        try:
            parse_row_spec(spec)
        except ValueError as error:
            print(f"ERROR: {error}", file=sys.stderr)
            sys.exit(1)

    asyncio.run(_run(args))


if __name__ == "__main__":
    main()
