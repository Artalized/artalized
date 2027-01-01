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

"""Supervising a run from a non-interactive shell (REQ-CLI-031).

``runs attach`` answers a waiting gate only through an attached terminal. The
verbs here give a script or an agent the same reach without one:

- ``runs list`` prints the project's runs.
- ``runs status <run-id> --json`` reports every waiting gate (see
  :func:`read_gates`), which is how a caller learns what a run is waiting on.
- ``runs answer <run-id> <node>`` answers a dialogue or choice gate and
  ``runs review <run-id> <node>`` approves or rejects a review gate.
- ``runs cancel <run-id>`` cancels a run; a run that is already terminal is a
  successful no-op.
- ``runs output <run-id>`` prints a finished run's final output.

Every verb sends only public server messages (``list_projects``,
``list_pipelines``, ``runs.list``, ``runs.get``, ``hitl.get``,
``hitl.respond.message``, ``hitl.respond.accept``, ``hitl.review.decide`` and
``runs.cancel``) and reuses the prompt and answer helpers ``run_attach`` already
uses for the blocking loop, so a gate looks and is answered the same way from a
terminal and from a script. A server refusal exits non-zero and prints the
server's own error code.
"""

import json
from argparse import Namespace
from pathlib import Path
from typing import TextIO

from artalized_cli.client import RequestCapableClient
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_OTHER_SERVER, EXIT_RUNTIME
from artalized_cli.commands.analytics_format import cell, format_table
from artalized_cli.invocation_context import gather_invocation_context
from artalized_cli.pipeline_reference import PipelineReferenceError, resolve_pipeline
from artalized_cli.project_scope import owning_workspace, project_pipelines
from artalized_cli.review_gate import (
    DECISION_APPROVED,
    DECISION_REJECTED,
    REVIEW_BLOCK_TYPE,
    readable_result,
    review_block,
    send_review_decision,
)
from artalized_cli.run_attach import (
    REQUEST_TIMEOUT_SECONDS,
    RUN_READ_TIMEOUT_SECONDS,
    TERMINAL_STATUSES,
    HitlPromptError,
    HitlTurn,
    fetch_hitl_turn,
    request_cancel,
    send_hitl_accept,
    send_hitl_message,
)

WAITING_NODE_STATUS = "hitl_needed"

GATE_DIALOGUE = "dialogue"
GATE_CHOICE = "choice"
GATE_REVIEW = REVIEW_BLOCK_TYPE

_RUN_RESPONSE_TYPES: tuple[str, ...] = ("run", "error")

# Server codes that blame the request (an unknown run, a stale or already
# answered gate, a bad choice) rather than the server itself.
_CALLER_ERROR_CODES: frozenset[str] = frozenset(
    {
        "not_found",
        "invalid_choice",
        "already_resolved",
        "turn_index_mismatch",
        "not_a_review_item",
        "missing_field",
        "invalid_field",
    }
)

# A gate whose turn is no longer open (answered between the run read and the
# prompt fetch) is not waiting any more, so a status report leaves it out.
_GONE_GATE_CODES: frozenset[str] = frozenset({"already_resolved", "not_found"})


def report_server_error(response: dict, fallback_code: str, stderr: TextIO) -> int:
    """Print ``error[<code>]: <message>`` for a server refusal and return its exit code."""
    code = response.get("code", "") or fallback_code
    print(f"error[{code}]: {response.get('message', 'request failed')}", file=stderr)
    return EXIT_INPUT if code in _CALLER_ERROR_CODES else EXIT_OTHER_SERVER


def _choice_values(content_blocks: list[dict]) -> list[str] | None:
    """The option values of the turn's ``choice`` block, or ``None`` when it offers none."""
    for block in content_blocks:
        if not isinstance(block, dict) or block.get("type") != GATE_CHOICE:
            continue
        values: list[str] = []
        for option in block.get("options") or []:
            if isinstance(option, dict) and "value" in option:
                values.append(str(option["value"]))
            elif isinstance(option, str):
                values.append(option)
        return values
    return None


def gate_kind(content_blocks: list[dict]) -> str:
    """Classify a turn by the decision it asks for: review, choice or dialogue."""
    if review_block(content_blocks) is not None:
        return GATE_REVIEW
    if _choice_values(content_blocks) is not None:
        return GATE_CHOICE
    return GATE_DIALOGUE


def _describe_gate(node_run: dict, turn: HitlTurn) -> dict:
    """The machine-readable account of one waiting gate that ``runs status --json`` carries."""
    kind = gate_kind(turn.content_blocks)
    gate: dict = {
        "node_id": node_run.get("node_id"),
        "short_id": node_run.get("short_id"),
        "node_name": node_run.get("node_name") or node_run.get("node_id"),
        "node_run_id": node_run.get("id"),
        "kind": kind,
        "question": turn.prompt,
        "turn_index": turn.turn_index,
    }
    # Passed through only when the server sent them, so an older server is detectable.
    if turn.created_at is not None:
        gate["created_at"] = turn.created_at
    if turn.reprompt is not None:
        gate["reprompt"] = turn.reprompt
    if turn.recommended is not None:
        gate["recommended"] = turn.recommended
    choices = _choice_values(turn.content_blocks)
    if choices is not None:
        gate["choices"] = choices
    review = review_block(turn.content_blocks)
    if review is not None:
        gate["review"] = {
            key: review.get(key)
            for key in ("producer_node_id", "in_band_output", "out_of_band_paths")
        }
    return gate


def _waiting_node_runs(run: dict) -> list[dict]:
    return [nr for nr in run.get("node_runs", []) if nr.get("status") == WAITING_NODE_STATUS]


async def _fetch_turn_buffered(
    client: RequestCapableClient, run_id: str, node_run_id: str
) -> HitlTurn:
    # The trailing chunks of a long prompt are pushed frames, so they are
    # buffered for the duration of the fetch rather than dropped between waits.
    with client.buffer_events(("hitl.get_chunk",)):
        return await fetch_hitl_turn(client, run_id, node_run_id)


async def read_gates(client: RequestCapableClient, run: dict) -> list[dict]:
    """Describe every gate the run is waiting on, in the order the server lists its node runs."""
    gates: list[dict] = []
    for node_run in _waiting_node_runs(run):
        try:
            turn = await _fetch_turn_buffered(client, run["id"], node_run["id"])
        except HitlPromptError as exc:
            if exc.code in _GONE_GATE_CODES:
                continue
            gates.append(
                {
                    "node_id": node_run.get("node_id"),
                    "short_id": node_run.get("short_id"),
                    "node_name": node_run.get("node_name") or node_run.get("node_id"),
                    "node_run_id": node_run.get("id"),
                    "kind": None,
                    "question": None,
                    "error": str(exc),
                }
            )
            continue
        gates.append(_describe_gate(node_run, turn))
    return gates


async def _fetch_run(
    client: RequestCapableClient, run_id: str, project_id: str, stderr: TextIO
) -> tuple[dict | None, int]:
    """Read ``runs.get``; on a server refusal print it and return ``(None, exit_code)``."""
    response = await client.request(
        {"type": "runs.get", "run_id": run_id, "project_id": project_id},
        expected_types=_RUN_RESPONSE_TYPES,
        timeout=RUN_READ_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        return None, report_server_error(response, "run_failed", stderr)
    return response.get("run", {}), EXIT_OK


def _node_matches(node_run: dict, node: str) -> bool:
    return node in (
        node_run.get("id"),
        node_run.get("node_id"),
        node_run.get("short_id"),
        node_run.get("node_name"),
    )


def _resolve_node_run(run: dict, node: str, stderr: TextIO) -> tuple[dict | None, int]:
    """Pick the node run ``node`` names, by node run id, node id, short id or display name.

    A node that is waiting wins over one that is not. When no matching node run
    is waiting, the newest match is used, so answering an already-answered gate
    reaches the server and reports its ``already_resolved`` rather than a local
    guess. Two waiting node runs for one node (a fan-out) are ambiguous and the
    caller must name a node run id.
    """
    matches = [nr for nr in run.get("node_runs", []) if _node_matches(nr, node)]
    if not matches:
        print(f"error[not_found]: run {run.get('id')} has no node {node!r}", file=stderr)
        return None, EXIT_INPUT
    waiting = [nr for nr in matches if nr.get("status") == WAITING_NODE_STATUS]
    if len(waiting) > 1:
        ids = ", ".join(str(nr.get("id")) for nr in waiting)
        print(
            f"error[ambiguous_node]: node {node!r} has {len(waiting)} waiting gates "
            f"({ids}); name one by its node run id",
            file=stderr,
        )
        return None, EXIT_INPUT
    return (waiting[0] if waiting else matches[-1]), EXIT_OK


async def _open_gate(
    client: RequestCapableClient,
    run_id: str,
    project_id: str,
    node: str,
    stderr: TextIO,
) -> tuple[tuple[dict, HitlTurn] | None, int]:
    """Resolve ``node`` to a node run and fetch its open turn, or report why that failed."""
    run, exit_code = await _fetch_run(client, run_id, project_id, stderr)
    if run is None:
        return None, exit_code
    node_run, exit_code = _resolve_node_run(run, node, stderr)
    if node_run is None:
        return None, exit_code
    try:
        turn = await _fetch_turn_buffered(client, run_id, node_run["id"])
    except HitlPromptError as exc:
        code = exc.code or "hitl_prompt_failed"
        print(f"error[{code}]: {exc}", file=stderr)
        return None, EXIT_INPUT if code in _CALLER_ERROR_CODES else EXIT_OTHER_SERVER
    return (node_run, turn), EXIT_OK


async def answer_gate(
    client: RequestCapableClient,
    run_id: str,
    project_id: str,
    args: Namespace,
    *,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    """Answer a dialogue or choice gate: ``--message`` replies, ``--accept``/``--choice`` finalise.

    ``--recommended`` answers with the gate's recommended default: the choice
    option of a choice gate, the value verbatim as the message of a dialogue gate.
    ``--message`` alone is a conversational reply and leaves the gate open.
    ``--accept`` finalises it, and ``--choice`` finalises it carrying the chosen
    option, which the server validates against what the gate offers. The two
    combine in the order the blocking loop uses: the message first, then the
    finalising accept.
    """
    message = getattr(args, "message", None)
    choice = getattr(args, "choice", None)
    use_recommended = bool(getattr(args, "recommended", False))
    finalise = bool(getattr(args, "accept", False)) or choice is not None or use_recommended
    if message is None and not finalise:
        print(
            "error[missing_field]: give --message to reply, --accept to finalise, "
            "--choice to pick an option, or --recommended to take the recommended answer",
            file=stderr,
        )
        return EXIT_INPUT

    opened, exit_code = await _open_gate(client, run_id, project_id, args.node, stderr)
    if opened is None:
        return exit_code
    node_run, turn = opened
    if gate_kind(turn.content_blocks) == GATE_REVIEW:
        print(
            f"error[wrong_gate_kind]: node {args.node!r} is a review gate; "
            "decide it with `artalized runs review`",
            file=stderr,
        )
        return EXIT_INPUT

    node_run_id = node_run["id"]
    if use_recommended:
        if turn.recommended is None:
            print(
                f"error[no_recommended_default]: node {args.node!r} offers no recommended "
                "answer; answer it with --message, --accept or --choice",
                file=stderr,
            )
            return EXIT_INPUT
        recommended_value = str(turn.recommended.get("value"))
        if gate_kind(turn.content_blocks) == GATE_CHOICE:
            choice = recommended_value
        else:
            message = recommended_value
        print(f"recommended answer for {args.node}: {recommended_value}", file=stdout)
    if message is not None:
        ack = await send_hitl_message(client, run_id, node_run_id, turn.turn_index, message)
        if ack.get("type") == "error":
            return report_server_error(ack, "hitl_respond_failed", stderr)
    if finalise:
        ack = await send_hitl_accept(client, run_id, node_run_id, turn.turn_index, choice)
        if ack.get("type") == "error":
            return report_server_error(ack, "hitl_accept_failed", stderr)
        print(f"answered {args.node} (node run {node_run_id}); the run resumes", file=stdout)
    else:
        print(f"replied to {args.node} (node run {node_run_id}); the gate stays open", file=stdout)
    return EXIT_OK


async def review_gate(
    client: RequestCapableClient,
    run_id: str,
    project_id: str,
    args: Namespace,
    *,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    """Approve (``--approve``) or reject (``--reject --feedback TEXT``) a review gate."""
    approved = bool(getattr(args, "approve", False))
    feedback = getattr(args, "feedback", None)
    if not approved and not (feedback and feedback.strip()):
        print("error[missing_field]: --reject requires --feedback TEXT", file=stderr)
        return EXIT_INPUT

    opened, exit_code = await _open_gate(client, run_id, project_id, args.node, stderr)
    if opened is None:
        return exit_code
    node_run, _turn = opened

    decision = DECISION_APPROVED if approved else DECISION_REJECTED
    response = await send_review_decision(
        client, run_id, node_run["id"], decision, feedback, timeout=REQUEST_TIMEOUT_SECONDS
    )
    if response.get("type") == "error":
        return report_server_error(response, "review_failed", stderr)
    print(
        f"{decision} {args.node} (node run {node_run['id']}); the run resumes",
        file=stdout,
    )
    return EXIT_OK


async def cancel_run(
    client: RequestCapableClient,
    run_id: str,
    project_id: str,
    *,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    """Cancel the run; an already-terminal run is reported and left unchanged, exiting 0."""
    response = await request_cancel(client, run_id, project_id)
    if response.get("type") == "error":
        return report_server_error(response, "cancel_failed", stderr)
    status = response.get("status", "cancelled")
    if status == "cancelled":
        print(f"run {run_id} cancelled", file=stdout)
    else:
        print(f"run {run_id} already {status}; nothing changed", file=stdout)
    return EXIT_OK


async def print_output(
    client: RequestCapableClient,
    run_id: str,
    project_id: str,
    *,
    as_json: bool,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    """Print a finished run's final output (its ``result``), as text or as JSON.

    As text, a result with one named text prints as that text; ``--json`` keeps the result as it is.

    A run that has not reached a terminal state has no final output yet, so it
    exits non-zero naming its state. A terminal run prints its ``result``, empty
    when the engine resolved none.
    """
    run, exit_code = await _fetch_run(client, run_id, project_id, stderr)
    if run is None:
        return exit_code
    status = run.get("status", "unknown")
    if status not in TERMINAL_STATUSES:
        print(
            f"error[not_finished]: run {run_id} is {status}; its output is final only once "
            "it has completed, failed, been cancelled or ended incomplete",
            file=stderr,
        )
        return EXIT_RUNTIME
    result = run.get("result")
    if as_json:
        print(
            json.dumps({"run_id": run_id, "status": status, "result": result}, indent=2),
            file=stdout,
        )
    elif result:
        print(readable_result(result), file=stdout)
    return EXIT_OK


# The server's refusal of a `runs.list` that names no pipeline, from a server that
# predates the project-wide form: it answers with the missing field's name.
_PIPELINE_ID_FIELD = "pipeline_id"


async def list_project_runs(
    client: RequestCapableClient,
    workspace_root: Path,
    args: Namespace,
    project_id: str,
    *,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    """List the newest runs of every pipeline the project owns, newest first.

    One ``runs.list`` naming only the project lists its runs across all its
    pipelines. ``--pipeline`` narrows the listing to one pipeline, which needs
    the project's pipelines to resolve the name. A server that predates the
    project-wide form is asked per pipeline instead, so a new CLI still works
    against it.
    """
    limit = getattr(args, "limit", 20)
    wanted = getattr(args, "pipeline", None)
    if wanted:
        collected = await _collect_runs_per_pipeline(
            client, workspace_root, args, project_id, limit, stderr
        )
    else:
        collected = await _collect_project_runs(
            client, workspace_root, args, project_id, limit, stderr
        )
    if isinstance(collected, int):
        return collected

    runs = sorted(collected, key=lambda run: run.get("start_timestamp") or "", reverse=True)[:limit]

    if getattr(args, "json", False):
        print(json.dumps(runs, indent=2, sort_keys=True), file=stdout)
        return EXIT_OK
    if not runs:
        print("no runs", file=stdout)
        return EXIT_OK
    rows: list[tuple[str, ...]] = [
        (
            cell(run.get("id")),
            cell(run.get("pipeline")),
            cell(run.get("status")),
            cell(run.get("start_timestamp")),
        )
        for run in runs
    ]
    for line in format_table(("RUN", "PIPELINE", "STATE", "STARTED"), rows):
        print(line, file=stdout)
    return EXIT_OK


async def _collect_project_runs(
    client: RequestCapableClient,
    workspace_root: Path,
    args: Namespace,
    project_id: str,
    limit: int,
    stderr: TextIO,
) -> list[dict] | int:
    """The project's newest runs from one ``runs.list``, or an exit code when it fails.

    Each run gains a ``pipeline`` name from the server's ``pipeline_name``. A server
    that does not know the project-wide form is asked per pipeline instead.
    """
    request: dict = {"type": "runs.list", "project_id": project_id, "page_size": limit}
    if getattr(args, "status", None):
        request["status"] = args.status
    listed = await client.request(
        request,
        expected_types=("runs_list", "error"),
        timeout=RUN_READ_TIMEOUT_SECONDS,
    )
    if listed.get("type") != "error":
        return [_with_pipeline_name(run) for run in listed.get("runs", [])]
    if listed.get("field") == _PIPELINE_ID_FIELD:
        return await _collect_runs_per_pipeline(
            client, workspace_root, args, project_id, limit, stderr
        )
    return report_server_error(listed, "list_failed", stderr)


def _with_pipeline_name(run: dict) -> dict:
    """The run with the server's ``pipeline_name`` as the ``pipeline`` member the CLI prints."""
    named = {key: value for key, value in run.items() if key != "pipeline_name"}
    named["pipeline"] = run.get("pipeline_name")
    return named


async def _collect_runs_per_pipeline(
    client: RequestCapableClient,
    workspace_root: Path,
    args: Namespace,
    project_id: str,
    limit: int,
    stderr: TextIO,
) -> list[dict] | int:
    """The runs of each selected pipeline, one ``runs.list`` per pipeline, or an exit code.

    The project's pipelines are enumerated with ``list_pipelines``; the
    enumeration names the project, so the server reads only its pipelines rather
    than every registered one.
    """
    response = await client.request(
        {"type": "list_pipelines", "project_id": project_id},
        expected_types=("pipelines_list", "error"),
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        return report_server_error(response, "list_failed", stderr)
    all_pipelines = response.get("pipelines", [])
    owner = owning_workspace(
        [pipeline.get("workspace_path", "") for pipeline in all_pipelines],
        workspace_root,
        gather_invocation_context().get("repo_root"),
    )
    pipelines = project_pipelines(all_pipelines, owner)

    wanted = getattr(args, "pipeline", None)
    if wanted:
        try:
            resolved = resolve_pipeline(wanted, pipelines, {})
        except PipelineReferenceError as exc:
            print(f"error[{exc.code}]: {exc}", file=stderr)
            return EXIT_INPUT
        if resolved is None:
            print(
                f"error[pipeline_not_found]: pipeline {wanted!r} is not registered in this project",
                file=stderr,
            )
            return EXIT_INPUT
        pipelines = [p for p in pipelines if p.get("id") == resolved.pipeline_id]

    runs: list[dict] = []
    for pipeline in pipelines:
        request: dict = {
            "type": "runs.list",
            "pipeline_id": pipeline["id"],
            "project_id": project_id,
            "page_size": limit,
        }
        if getattr(args, "status", None):
            request["status"] = args.status
        listed = await client.request(
            request,
            expected_types=("runs_list", "error"),
            timeout=RUN_READ_TIMEOUT_SECONDS,
        )
        if listed.get("type") == "error":
            return report_server_error(listed, "list_failed", stderr)
        runs.extend({**run, "pipeline": pipeline.get("name")} for run in listed.get("runs", []))
    return runs
