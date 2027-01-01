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

"""``artalized runs fix <run-id> [--node <node-id>]`` (REQ-PLATFORM-083).

Hands a failed run to the ``artalized/run-fix-helper`` pipeline through ``runs.fix``, follows
the helper run to its review gate, prints the label, the cause and the remedy, asks whether to
approve, edit or reject, and decides the gate through ``hitl.review.decide``. A reject cancels
the helper run, so nothing is written. After an applied remedy the helper's result names the
follow-up (continue the failed run, or a new trigger) and this command offers it.

With ``--json`` the proposal is printed, the gate is left undecided and the helper run is
cancelled, so nothing is applied.

The helper's result is one JSON document::

    {"label": "fix_proposed" | "explanation_only", "cause": str,
     "remedy": {"kind": "diff" | "inputs" | "grant", ...} | null,
     "applied": bool, "file": str | null,
     "followup": {"kind": "continue" | "new_trigger", ...} | null}
"""

import asyncio
import json
from argparse import Namespace
from typing import TextIO

from artalized_cli.client import RequestCapableClient
from artalized_cli.commands import (
    EXIT_INPUT,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
    runs_continue,
)
from artalized_cli.commands.runs_supervision import (
    GATE_REVIEW,
    WAITING_NODE_STATUS,
    _fetch_run,
    _open_gate,
    gate_kind,
    report_server_error,
)
from artalized_cli.review_gate import (
    DECISION_APPROVED,
    DECISION_REJECTED,
    review_block,
    send_review_decision,
)
from artalized_cli.run_attach import (
    REQUEST_TIMEOUT_SECONDS,
    TERMINAL_STATUSES,
    SignalInstaller,
    StdinReader,
    request_cancel,
)

_RESPONSE_TYPES: tuple[str, ...] = ("runs.fix_ok", "error")

#: Refusals that blame the request rather than the server.
_CALLER_ERROR_CODES: frozenset[str] = frozenset(
    {
        "not_found",
        "invalid_status",
        "invalid_input",
        "missing_field",
        "node_not_failed",
        "node_required",
        "helper_not_offered",
        "helper_unavailable",
    }
)

LABEL_FIX_PROPOSED = "fix_proposed"
LABEL_EXPLANATION_ONLY = "explanation_only"

DECISION_APPROVE = "approve"
DECISION_EDIT = "edit"
DECISION_REJECT = "reject"
_DECISION_LETTERS: dict[str, str] = {
    "a": DECISION_APPROVE,
    "approve": DECISION_APPROVE,
    "e": DECISION_EDIT,
    "edit": DECISION_EDIT,
    "r": DECISION_REJECT,
    "reject": DECISION_REJECT,
}

#: Seconds between two reads of the helper run while it is working.
POLL_INTERVAL_SECONDS = 0.5

#: Line that ends an edited remedy typed at the terminal.
EDIT_TERMINATOR = "."


def _print_refusal(response: dict, stderr: TextIO) -> int:
    code = response.get("code", "") or "fix_failed"
    print(f"error[{code}]: {response.get('message', 'request failed')}", file=stderr)
    if code == "node_required":
        failed_nodes = response.get("failed_nodes") or []
        if failed_nodes:
            print(f"failed nodes: {', '.join(str(node) for node in failed_nodes)}", file=stderr)
        print("name one with --node", file=stderr)
    return EXIT_INPUT if code in _CALLER_ERROR_CODES else EXIT_OTHER_SERVER


def _parse_document(text: object) -> dict | None:
    """The JSON object ``text`` holds, or ``None`` when it is not one."""
    if isinstance(text, dict):
        return text
    if not isinstance(text, str) or not text.strip():
        return None
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


def _node_document(text: object, output: str) -> dict | None:
    """The document a helper node publishes as the JSON text of its ``output``.

    A gate and a run result carry the producing node's outputs object, so the document is one
    level down: ``{"<output>": "<document as JSON text>"}``.
    """
    outputs = _parse_document(text)
    if outputs is None or output not in outputs:
        return outputs
    return _parse_document(outputs[output])


def _describe_remedy(remedy: dict) -> list[str]:
    kind = remedy.get("kind")
    lines = [f"remedy: {kind}"]
    if kind == "diff":
        if remedy.get("file"):
            lines.append(f"  file: {remedy['file']}")
        if remedy.get("diff"):
            lines.extend(f"  {line}" for line in str(remedy["diff"]).splitlines())
    elif kind == "inputs":
        for name, value in (remedy.get("inputs") or {}).items():
            lines.append(f"  {name} = {value}")
    elif kind == "grant":
        if remedy.get("command"):
            lines.append(f"  run as the owner: {remedy['command']}")
    if remedy.get("summary"):
        lines.append(f"  {remedy['summary']}")
    return lines


def _proposal_lines(document: dict) -> list[str]:
    lines = [f"label: {document.get('label', '')}", f"cause: {document.get('cause', '')}"]
    remedy = document.get("remedy")
    if isinstance(remedy, dict):
        lines.extend(_describe_remedy(remedy))
    elif document.get("label") == LABEL_EXPLANATION_ONLY:
        lines.append("no safe automatic fix exists")
    return lines


def _followup_lines(document: dict, failed_run_id: str) -> list[str]:
    """What the person can do next once the remedy is applied."""
    followup = document.get("followup")
    if not isinstance(followup, dict):
        return []
    if followup.get("kind") == "continue":
        return [
            f"the failed run can continue: artalized runs continue {failed_run_id} "
            "--accept-workspace-changes"
        ]
    lines = ["a continuation inherits the failed run's inputs and pipeline; start a new run:"]
    pipeline = followup.get("pipeline") or "<pipeline>"
    inputs = followup.get("inputs") or {}
    command = f"  artalized run {pipeline}"
    for name, value in inputs.items():
        command += f" --input {name}={value}"
    lines.append(command)
    return lines


async def _fetch_helper_state(
    client: RequestCapableClient,
    helper_run_id: str,
    project_id: str,
    stderr: TextIO,
) -> tuple[dict | None, int]:
    return await _fetch_run(client, helper_run_id, project_id, stderr)


def _waiting_review_node(run: dict) -> dict | None:
    for node_run in run.get("node_runs", []):
        if node_run.get("status") == WAITING_NODE_STATUS:
            return node_run
    return None


async def _await_gate_or_end(
    client: RequestCapableClient,
    helper_run_id: str,
    project_id: str,
    stderr: TextIO,
) -> tuple[dict | None, dict | None, int]:
    """Poll the helper run until it waits on a gate or ends: ``(run, gate_node_run, exit)``."""
    while True:
        run, exit_code = await _fetch_helper_state(client, helper_run_id, project_id, stderr)
        if run is None:
            return None, None, exit_code
        waiting = _waiting_review_node(run)
        if waiting is not None or run.get("status") in TERMINAL_STATUSES:
            return run, waiting, EXIT_OK
        await asyncio.sleep(POLL_INTERVAL_SECONDS)


def _ask_decision(stdin_reader: StdinReader, stdout: TextIO) -> str:
    """Ask until the person answers approve, edit or reject; end of input rejects."""
    while True:
        print("approve, edit or reject? [a/e/r] ", end="", file=stdout, flush=True)
        answer = stdin_reader().strip().lower()
        if answer in _DECISION_LETTERS:
            return _DECISION_LETTERS[answer]
        if answer == "":
            # An empty line is also what a closed stdin yields, and nothing was approved.
            return DECISION_REJECT


def _read_edited_content(stdin_reader: StdinReader, stdout: TextIO) -> str:
    print(
        f"enter the edited remedy, end with a line holding only {EDIT_TERMINATOR!r}:",
        file=stdout,
    )
    lines: list[str] = []
    while True:
        line = stdin_reader()
        if line == EDIT_TERMINATOR or line == "":
            break
        lines.append(line)
    return "\n".join(lines) + "\n"


def _confirm(question: str, stdin_reader: StdinReader, stdout: TextIO) -> bool:
    print(f"{question} [y/N] ", end="", file=stdout, flush=True)
    return stdin_reader().strip().lower() in ("y", "yes")


async def _cancel_helper(
    client: RequestCapableClient, helper_run_id: str, project_id: str, stderr: TextIO
) -> int:
    response = await request_cancel(client, helper_run_id, project_id)
    if response.get("type") == "error":
        return report_server_error(response, "cancel_failed", stderr)
    return EXIT_OK


async def _offer_followup(
    client: RequestCapableClient,
    document: dict,
    failed_run_id: str,
    project_id: str,
    *,
    stdout: TextIO,
    stderr: TextIO,
    stdin_reader: StdinReader,
    signal_installer: SignalInstaller,
) -> int:
    """Print the follow-up; continue the failed run when the person confirms it."""
    followup = document.get("followup")
    if not isinstance(followup, dict):
        return EXIT_OK
    for line in _followup_lines(document, failed_run_id):
        print(line, file=stdout)
    if followup.get("kind") != "continue":
        return EXIT_OK
    expected = followup.get("expected_difference") or document.get("file")
    question = f"continue run {failed_run_id} now"
    if expected:
        question += f", accepting the change to {expected}"
    if not _confirm(f"{question}?", stdin_reader, stdout):
        return EXIT_OK
    continue_args = Namespace(
        rerun=[],
        dry_run=False,
        accept_workspace_changes=True,
        detach=False,
        json=False,
    )
    return await runs_continue.continue_run(
        client,
        failed_run_id,
        project_id,
        continue_args,
        stdout=stdout,
        stderr=stderr,
        stdin_reader=stdin_reader,
        signal_installer=signal_installer,
    )


async def _finish(
    client: RequestCapableClient,
    run: dict,
    failed_run_id: str,
    project_id: str,
    *,
    stdout: TextIO,
    stderr: TextIO,
    stdin_reader: StdinReader,
    signal_installer: SignalInstaller,
) -> int:
    """Report how the helper run ended and offer the follow-up of an applied remedy."""
    status = run.get("status")
    if status != "completed":
        print(f"error[helper_run_{status}]: the helper run ended {status}", file=stderr)
        return EXIT_RUNTIME
    document = _node_document(run.get("result"), "result")
    if document is None:
        print("the helper run completed without a result", file=stdout)
        return EXIT_OK
    if document.get("applied"):
        print(f"applied: {document.get('file') or 'remedy'}", file=stdout)
        return await _offer_followup(
            client,
            document,
            failed_run_id,
            project_id,
            stdout=stdout,
            stderr=stderr,
            stdin_reader=stdin_reader,
            signal_installer=signal_installer,
        )
    print("nothing was applied", file=stdout)
    return EXIT_OK


async def fix_run(
    client: RequestCapableClient,
    run_id: str,
    project_id: str,
    args: Namespace,
    *,
    stdout: TextIO,
    stderr: TextIO,
    stdin_reader: StdinReader,
    signal_installer: SignalInstaller,
) -> int:
    """Send ``runs.fix``, follow the helper run and decide its review gate with the person."""
    request: dict = {"type": "runs.fix", "project_id": project_id, "run_id": run_id}
    node_id = getattr(args, "node", None)
    if node_id:
        request["node_id"] = node_id
    response = await client.request(
        request, expected_types=_RESPONSE_TYPES, timeout=REQUEST_TIMEOUT_SECONDS
    )
    if response.get("type") == "error":
        return _print_refusal(response, stderr)
    helper_run_id = response.get("helper_run_id") or response.get("run_id")
    if not helper_run_id:
        print("error[fix_failed]: the server named no helper run", file=stderr)
        return EXIT_OTHER_SERVER
    print(f"helper run {helper_run_id} started for {run_id}", file=stdout)
    as_json = bool(getattr(args, "json", False))

    while True:
        run, waiting, exit_code = await _await_gate_or_end(
            client, helper_run_id, project_id, stderr
        )
        if run is None:
            return exit_code
        if waiting is None:
            return await _finish(
                client,
                run,
                run_id,
                project_id,
                stdout=stdout,
                stderr=stderr,
                stdin_reader=stdin_reader,
                signal_installer=signal_installer,
            )
        opened, exit_code = await _open_gate(
            client, helper_run_id, project_id, waiting["id"], stderr
        )
        if opened is None:
            return exit_code
        node_run, turn = opened
        if gate_kind(turn.content_blocks) != GATE_REVIEW:
            print(
                f"error[wrong_gate_kind]: node {waiting.get('node_id')!r} is not a review gate",
                file=stderr,
            )
            return EXIT_OTHER_SERVER
        review = review_block(turn.content_blocks) or {}
        proposal = _node_document(review.get("in_band_output"), "proposal") or _node_document(
            turn.prompt, "proposal"
        )
        if as_json:
            print(
                json.dumps(proposal if proposal is not None else {"prompt": turn.prompt}, indent=2),
                file=stdout,
            )
            return await _cancel_helper(client, helper_run_id, project_id, stderr)
        if proposal is None:
            print(turn.prompt, file=stdout)
        else:
            for line in _proposal_lines(proposal):
                print(line, file=stdout)
        if proposal is not None and proposal.get("label") == LABEL_EXPLANATION_ONLY:
            # Nothing is proposed, so there is nothing to approve: end the helper run.
            return await _cancel_helper(client, helper_run_id, project_id, stderr)

        decision = _ask_decision(stdin_reader, stdout)
        if decision == DECISION_REJECT:
            print("rejected; nothing was applied", file=stdout)
            return await _cancel_helper(client, helper_run_id, project_id, stderr)
        if decision == DECISION_EDIT:
            edited = _read_edited_content(stdin_reader, stdout)
            verdict, feedback = DECISION_REJECTED, json.dumps({"edited_content": edited})
        else:
            verdict, feedback = DECISION_APPROVED, None
        reply = await send_review_decision(
            client,
            helper_run_id,
            node_run["id"],
            verdict,
            feedback,
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        if reply.get("type") == "error":
            return report_server_error(reply, "review_failed", stderr)
