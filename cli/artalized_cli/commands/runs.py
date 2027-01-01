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

"""One-shot handler for ``artalized runs <action> <run-id>``.

A detached run is only as safe as the surface that lets you come back to it, and
this verb is that surface:

- ``runs attach <run-id>`` re-attaches a terminal to a run that is already
  going and blocks until it reaches a terminal state, with the same progress
  output, the same inline human-input handling, and the same exit-code mapping
  as ``artalized run`` in attached mode. Both go through
  ``artalized_cli.run_attach``, so "the same" is shared code rather than a
  promise. ``--quiet`` suppresses the per-node progress lines while still
  blocking: it changes what is rendered, never whether the command waits.
- ``runs status <run-id>`` reports a run's current state and returns
  immediately.
- ``runs dag <run-id> [--scope <path>]`` lists a run's nodes with state, sub-run
  scope(s) and urgency; ``--scope`` steps into a sub-pipeline by the same scope
  path string ``runs.dag`` accepts (REQ-UI-113).
- ``runs repair <run-id> <node> [--attempt N]`` lists the Agent Watchdog repair runs of a
  failed node, one per attempt, and with ``--attempt`` shows that repair run's node states,
  output and usage (REQ-UI-116); ``runs dag`` also lists them in a ``REPAIR RUNS`` column.
- ``runs audit <run-id>`` lists the run's audit findings (REQ-PIPELINE-107) from the
  ``audit`` block ``runs.get`` already carries; the top-level ``audit`` command is the
  unrelated security audit trail.
- ``runs usage <run-id>`` and ``runs interactions <run-id> <node-id>`` print the
  token ledger and a node's per-turn timeline (REQ-PIPELINE-090). ``--json``
  prints the server message verbatim, so the CLI and the UI consume the
  identical export.

- ``runs continue <run-id>`` continues a run that ended ``failed``, ``cancelled`` or
  ``incomplete`` as a new run that reuses the recorded results of its still-valid nodes (REQ-PIPELINE-134); it lives in
  ``artalized_cli.commands.runs_continue``.

- ``runs fix <run-id>`` hands a failed run to the AI helper that explains the failure and
  proposes one fix the person approves before anything changes (REQ-PLATFORM-083); it lives in
  ``artalized_cli.commands.runs_fix``.

- ``runs list``, ``runs answer``, ``runs review``, ``runs cancel`` and
  ``runs output`` supervise a run from a non-interactive shell (REQ-CLI-031); they
  live in ``artalized_cli.commands.runs_supervision``.

The verb mirrors the server's ``runs.*`` message namespace, so further actions
need no further top-level verbs. Grouping
also costs exactly one reserved token: ``attach`` and ``status`` — the two short
names a user is most likely to want as pipeline aliases — stay available.
"""

import asyncio
import json
import sys
from argparse import Namespace
from collections.abc import Callable
from pathlib import Path
from typing import TextIO

from artalized_cli.client import (
    ConnectionStatus,
    NotConnectedError,
    RequestCapableClient,
    ServerClient,
)
from artalized_cli.commands import (
    EXIT_INPUT,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
    runs_continue,
    runs_fix,
    runs_supervision,
)
from artalized_cli.config import Config
from artalized_cli.failure_class import failure_class_line
from artalized_cli.invocation_context import gather_invocation_context
from artalized_cli.project_scope import default_workspace_root, resolve_project_id
from artalized_cli.run_attach import (
    RUN_READ_TIMEOUT_SECONDS,
    SignalInstaller,
    StdinReader,
    await_terminal_state,
    default_signal_installer,
    default_stdin_readline,
    waited_seconds,
)

_RUN_RESPONSE_TYPES: tuple[str, ...] = ("run", "error")
_TOKEN_KINDS: tuple[str, ...] = ("input", "output", "cache_creation", "cache_read", "thinking")

ClientFactory = Callable[[Config], RequestCapableClient]


def _default_client_factory(config: Config) -> RequestCapableClient:
    return ServerClient(url=config.server_url, session_token=config.session_token)


async def _attach(
    client: RequestCapableClient,
    run_id: str,
    project_id: str,
    *,
    quiet: bool,
    stdout: TextIO,
    stderr: TextIO,
    stdin_reader: StdinReader,
    signal_installer: SignalInstaller,
) -> int:
    """Block on an already-running run until it reaches a terminal state.

    Delegates wholesale to the shared attachment so the output and exit-code
    semantics are identical to attached mode by construction.
    """
    return await await_terminal_state(
        client,
        run_id,
        project_id,
        stdout=stdout,
        stderr=stderr,
        stdin_reader=stdin_reader,
        signal_installer=signal_installer,
        quiet=quiet,
    )


async def _status(
    client: RequestCapableClient,
    run_id: str,
    project_id: str,
    *,
    as_json: bool,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    """Print the run's current state without blocking.

    Exits 0 once the state has been reported, whatever that state is: this
    command answers "where is the run right now", so a failed run is a
    successfully answered question, not a failed invocation. Only an
    unanswerable query (unknown run, unreachable server) exits non-zero.
    """
    request: dict = {"type": "runs.get", "run_id": run_id, "project_id": project_id}
    if not as_json:
        # The lines below need only the summary; a server that does not know the member
        # ignores it and answers with the full record, which prints the same.
        request["view"] = "summary"
    response = await client.request(
        request,
        expected_types=_RUN_RESPONSE_TYPES,
        timeout=RUN_READ_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        code = response.get("code", "") or "status_failed"
        message = response.get("message", "failed to read run")
        print(f"error[{code}]: {message}", file=stderr)
        return EXIT_INPUT if code == "not_found" else EXIT_OTHER_SERVER

    run = response.get("run", {})
    if as_json:
        # REQ-CLI-031 AC-002: a caller that cannot attach learns what the run is
        # waiting on from the gates carried beside the run's own record.
        gates = await runs_supervision.read_gates(client, run)
        print(json.dumps({**run, "gates": gates}, indent=2, sort_keys=True), file=stdout)
        return EXIT_OK

    status = run.get("status", "unknown")
    # REQ-PIPELINE-126 AC-004: a message a node ended the run with is the run's
    # own account of why it stopped; any other run reports its failure reason.
    reason = run.get("end_message") or run.get("failure_reason")
    suffix = f" ({reason})" if reason else ""
    print(f"run {run_id} {status}{suffix}", file=stdout)
    # REQ-BUG-030 AC-004: the one binding profile the whole run tree executes on.
    binding_profile = run.get("binding_profile")
    if binding_profile:
        print(f"profile: {binding_profile}", file=stdout)
    # REQ-PIPELINE-076: cheap parity with the run monitor's per-node usage
    # rendering -- only printed when the server actually reported a figure
    # for this node, never a coerced 0 for one that reported nothing.
    for node_run in run.get("node_runs", []):
        node_name = node_run.get("node_name") or node_run.get("node_id", "")
        # REQ-BUG-021: a node inside a fan-out branch has one row per item, so
        # the row is labelled with the item it belongs to.
        item_key = node_run.get("item_key")
        item_label = f" [{item_key}]" if item_key else ""
        line = f"  {node_name}{item_label}: {node_run.get('status', 'unknown')}"
        usage_suffix = _format_usage_suffix(node_run.get("usage"), node_run.get("served_model"))
        if usage_suffix:
            line += f" {usage_suffix}"
        print(line, file=stdout)
        class_line = failure_class_line(node_run.get("failure_diagnostic"))
        if class_line:
            print(f"    {class_line}", file=stdout)
        integration_line = _integration_line(node_run.get("integration"))
        if integration_line:
            print(f"    {integration_line}", file=stdout)
        ending_line = _captured_ending_line(node_run.get("output_detail"))
        if ending_line:
            print(f"    {ending_line}", file=stdout)
    total_suffix = _format_usage_suffix(run.get("usage_total"), None)
    if total_suffix:
        print(f"  total: {total_suffix}", file=stdout)
    if run.get("audit"):
        print(f"  {_audit_summary_line(run['audit'])}", file=stdout)
    return EXIT_OK


async def _dag(
    client: RequestCapableClient,
    run_id: str,
    project_id: str,
    scope: str | None,
    *,
    as_json: bool,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    """Print the nodes of a run's DAG, or of one sub-pipeline's DAG when scoped."""
    request: dict = {"type": "runs.dag", "run_id": run_id, "project_id": project_id}
    if scope:
        request["variable_scope"] = scope
    response = await client.request(
        request,
        expected_types=("run_dag", "error"),
        timeout=RUN_READ_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        code = response.get("code", "") or "dag_failed"
        print(f"error[{code}]: {response.get('message', 'failed to read run dag')}", file=stderr)
        return EXIT_INPUT if code in ("not_found", "scope_not_found") else EXIT_OTHER_SERVER
    if as_json:
        print(json.dumps(response, indent=2, sort_keys=True), file=stdout)
        return EXIT_OK

    dag = response.get("dag", {})
    rows = [
        (
            _cell(node.get("id")),
            _cell(node.get("type")),
            _cell(node.get("run_state")),
            ",".join(node.get("sub_run_scopes") or []) or "-",
            _cell(node.get("sub_run_urgency")),
            _repair_runs_cell(node.get("repair_runs")),
        )
        for node in dag.get("nodes", [])
    ]
    print(f"scope {dag.get('variable_scope', run_id)}", file=stdout)
    header = ("NODE", "TYPE", "STATE", "SUB-RUN SCOPES", "URGENCY", "REPAIR RUNS")
    for line in _format_table(header, rows):
        print(line, file=stdout)
    return EXIT_OK


def _repair_runs_cell(repair_runs: list[dict] | None) -> str:
    """``<attempt>=<scope>`` per Agent Watchdog repair run of a node, or ``-`` (REQ-UI-116)."""
    cells = [f"{entry.get('attempt')}={entry.get('scope')}" for entry in repair_runs or []]
    return ",".join(cells) or "-"


async def _read_dag(
    client: RequestCapableClient, run_id: str, project_id: str, scope: str | None
) -> dict:
    """The server's ``runs.dag`` reply for a run (or one scope of it), error replies included."""
    request: dict = {"type": "runs.dag", "run_id": run_id, "project_id": project_id}
    if scope:
        request["variable_scope"] = scope
    return await client.request(
        request, expected_types=("run_dag", "error"), timeout=RUN_READ_TIMEOUT_SECONDS
    )


def _error_exit(response: dict, fallback_code: str, stderr: TextIO) -> int:
    code = response.get("code", "") or fallback_code
    print(f"error[{code}]: {response.get('message', 'request failed')}", file=stderr)
    return EXIT_INPUT if code in ("not_found", "scope_not_found") else EXIT_OTHER_SERVER


def _output_lines(output: object, limit: int = 8) -> list[str]:
    """The first lines of a node run's output, indented for the repair run report."""
    lines = str(output).splitlines() if output else []
    shown = [f"      {line}" for line in lines[:limit]]
    if len(lines) > limit:
        shown.append(f"      ... ({len(lines) - limit} more lines)")
    return shown


async def _repair(
    client: RequestCapableClient,
    run_id: str,
    project_id: str,
    node_id: str,
    attempt: int | None,
    *,
    as_json: bool,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    """List a node's Agent Watchdog repair runs, or show one repair run (REQ-UI-116).

    Without ``attempt`` it lists the node's repair runs, one per attempt. With it, it reads the
    repair run's scope through ``runs.dag`` (node states) and ``runs.get`` (output and usage of
    the node runs recorded under that scope).
    """
    top = await _read_dag(client, run_id, project_id, None)
    if top.get("type") == "error":
        return _error_exit(top, "dag_failed", stderr)
    node = next((n for n in top.get("dag", {}).get("nodes", []) if n.get("id") == node_id), None)
    if node is None:
        print(f"error[node_not_found]: run {run_id} has no node '{node_id}'", file=stderr)
        return EXIT_INPUT
    repair_runs = node.get("repair_runs") or []
    if attempt is None:
        return _print_repair_runs(node_id, repair_runs, as_json=as_json, stdout=stdout)

    selected = next((entry for entry in repair_runs if entry.get("attempt") == attempt), None)
    if selected is None:
        message = f"node '{node_id}' has no repair run for attempt {attempt}"
        print(f"error[repair_run_not_found]: {message}", file=stderr)
        return EXIT_INPUT
    scoped = await _read_dag(client, run_id, project_id, selected["scope"])
    if scoped.get("type") == "error":
        return _error_exit(scoped, "dag_failed", stderr)
    got = await client.request(
        {"type": "runs.get", "run_id": run_id, "project_id": project_id},
        expected_types=_RUN_RESPONSE_TYPES,
        timeout=RUN_READ_TIMEOUT_SECONDS,
    )
    if got.get("type") == "error":
        return _error_exit(got, "status_failed", stderr)
    node_runs = [
        node_run
        for node_run in got.get("run", {}).get("node_runs", [])
        if node_run.get("variable_scope") == selected["scope"]
    ]
    if as_json:
        report = {"repair_run": selected, "dag": scoped.get("dag"), "node_runs": node_runs}
        print(json.dumps(report, indent=2, sort_keys=True), file=stdout)
        return EXIT_OK
    print(f"Agent Watchdog repair, attempt {attempt} of node {node_id}", file=stdout)
    print(f"scope {selected['scope']}", file=stdout)
    states = {n.get("id"): n for n in scoped.get("dag", {}).get("nodes", [])}
    for node_run in node_runs:
        name = node_run.get("short_id") or node_run.get("node_id", "")
        state = (states.get(name) or {}).get("run_state") or node_run.get("status", "unknown")
        line = f"  {node_run.get('node_name') or name}: {state}"
        usage_suffix = _format_usage_suffix(node_run.get("usage"), node_run.get("served_model"))
        if usage_suffix:
            line += f" {usage_suffix}"
        print(line, file=stdout)
        for output_line in _output_lines(node_run.get("output")):
            print(output_line, file=stdout)
    return EXIT_OK


def _print_repair_runs(
    node_id: str, repair_runs: list[dict], *, as_json: bool, stdout: TextIO
) -> int:
    if as_json:
        print(json.dumps(repair_runs, indent=2, sort_keys=True), file=stdout)
        return EXIT_OK
    if not repair_runs:
        print(f"node {node_id} has no Agent Watchdog repair runs", file=stdout)
        return EXIT_OK
    rows = [
        (
            _cell(entry.get("attempt")),
            _cell(entry.get("urgency")),
            _cell(entry.get("item_key")),
            _cell(entry.get("scope")),
        )
        for entry in repair_runs
    ]
    for line in _format_table(("ATTEMPT", "STATE", "ITEM", "SCOPE"), rows):
        print(line, file=stdout)
    return EXIT_OK


def _is_cached_finding(verdict: dict) -> bool:
    """A ``cached`` verdict that reused a finding: still a finding, just not judged again."""
    return verdict.get("verdict") == "cached" and verdict.get("cached_verdict") == "finding"


def _is_finding(verdict: dict) -> bool:
    """A finding judged on this run, or one reused from an earlier execution (arch-001)."""
    return verdict.get("verdict") == "finding" or _is_cached_finding(verdict)


def _captured_ending_line(output_detail: object) -> str | None:
    """One line for the callee ending a ``pipeline`` node run captured (REQ-PIPELINE-135 AC-004).

    ``callee ended: <end_status> (<end_message>)``, read from the ``captured_ending``
    object of the node run's ``output_detail`` (a JSON string on the wire). A node run
    whose callee completed, and one without a ``pipeline`` detail, print nothing.
    """
    if isinstance(output_detail, str):
        try:
            output_detail = json.loads(output_detail)
        except ValueError:
            return None
    if not isinstance(output_detail, dict) or output_detail.get("kind") != "pipeline":
        return None
    ending = output_detail.get("captured_ending")
    if not isinstance(ending, dict):
        return None
    message = ending.get("end_message")
    suffix = f" ({message})" if message else ""
    return f"callee ended: {ending.get('end_status') or 'unknown'}{suffix}"


def _integration_line(integration: dict | None) -> str | None:
    """One line for a node run's watchdog patch integration (REQ-PIPELINE-123).

    ``integration: started run <id> (<pipeline>)``, ``integration: starting
    (<pipeline>)`` or ``integration: not started (<pipeline>) - <reason>``. A node
    run without an integration object prints nothing.
    """
    if not isinstance(integration, dict):
        return None
    pipeline = integration.get("pipeline") or "unknown"
    status = integration.get("status")
    if status == "started":
        line = f"integration: started run {integration.get('integration_run_id')} ({pipeline})"
    elif status == "starting":
        line = f"integration: starting ({pipeline})"
    else:
        line = f"integration: not started ({pipeline})"
        reason = integration.get("reason")
        if reason:
            line += f" - {reason}"
    return line


def _audit_summary_line(audit: dict) -> str:
    """One line: ``audit: completed 5/5 (5 findings, 2 cached, 85 tokens)``.

    A reused finding counts as a finding: a repeat run whose verdicts all came from
    the cache still reports what is wrong with the node. Tokens are shown only when
    the auditor's binding measured some; the mock binding measures none.
    """
    progress = audit.get("progress") or {}
    verdicts = audit.get("verdicts", [])
    findings = sum(1 for verdict in verdicts if _is_finding(verdict))
    cached_findings = sum(1 for verdict in verdicts if _is_cached_finding(verdict))
    parts = [f"audit: {audit.get('status', 'unknown')}"]
    if progress.get("total"):
        parts.append(f"{progress.get('done', 0)}/{progress['total']}")
    detail = [f"{findings} finding{'' if findings == 1 else 's'}"]
    if cached_findings:
        detail.append(f"{cached_findings} cached")
    total_tokens = (audit.get("token_cost") or {}).get("total")
    if total_tokens is not None:
        detail.append(f"{total_tokens} tokens")
    parts.append(f"({', '.join(detail)})")
    if audit.get("status_reason"):
        parts.append(f"- {audit['status_reason']}")
    return " ".join(parts)


def _audit_filter_rows(verdicts: list[dict], args: Namespace) -> list[dict]:
    """Apply ``--scope`` / ``--node`` / ``--verdict`` / ``--all`` to the verdict list.

    ``--verdict finding`` (and the default view) includes a cached finding;
    ``--verdict cached`` lists every reused verdict, finding or pass.
    """
    wanted_scopes = set(getattr(args, "scope", None) or [])
    wanted_nodes = set(getattr(args, "node", None) or [])
    wanted_verdicts = set(getattr(args, "verdict", None) or [])
    if not wanted_verdicts and not getattr(args, "all_verdicts", False):
        wanted_verdicts = {"finding", "unauditable"}
    return [
        verdict
        for verdict in verdicts
        if (not wanted_scopes or verdict.get("scope") in wanted_scopes)
        and (
            not wanted_nodes
            or verdict.get("node_id") in wanted_nodes
            or verdict.get("short_id") in wanted_nodes
        )
        and (not wanted_verdicts or _verdict_matches(verdict, wanted_verdicts))
    ]


def _verdict_matches(verdict: dict, wanted_verdicts: set[str]) -> bool:
    return verdict.get("verdict") in wanted_verdicts or (
        "finding" in wanted_verdicts and _is_cached_finding(verdict)
    )


def _verdict_label(verdict: dict) -> str:
    """``finding``, or ``finding (cached)`` for a finding reused from an earlier execution."""
    reused = verdict.get("cached_verdict")
    if verdict.get("verdict") == "cached" and reused:
        return f"{reused} (cached)"
    return str(verdict.get("verdict"))


def _audit_table(rows: list[dict]) -> list[str]:
    header = (
        "scope",
        "node",
        "depth",
        "verdict",
        "severity",
        "origin",
        "handbook_rule",
        "reason",
        "execution",
    )
    cells = [
        (
            _cell(verdict.get("scope")),
            _cell(_audit_node_label(verdict)),
            _cell(verdict.get("sub_run_depth")),
            _cell(_verdict_label(verdict)),
            _cell(verdict.get("severity")),
            _cell(verdict.get("origin")),
            _cell(verdict.get("handbook_rule")),
            _cell(verdict.get("reason")),
            _cell(verdict.get("node_run_id")),
        )
        for verdict in rows
    ]
    return _format_table(header, cells)


def _audit_node_label(verdict: dict) -> str:
    short_id = verdict.get("short_id")
    node_id = verdict.get("node_id")
    return f"{short_id} ({node_id})" if short_id and short_id != node_id else str(node_id)


def _execution_cost_lines(node_runs: list[dict]) -> list[str]:
    """One line per execution an auditor session measured: its whole cost, never per scope.

    One session judges every scope of an execution (arch-002), so the cost belongs to
    the execution. An execution with no measured cost (all verdicts cached, or a binding
    that reports no usage, such as the mock) prints nothing rather than a 0.
    """
    lines = []
    for node_run in node_runs:
        cost = node_run.get("audit_tokens") or {}
        if cost.get("total") is None:
            continue
        label = node_run.get("short_id") or node_run.get("node_id")
        lines.append(
            f"  execution {label} ({node_run.get('id')}): {cost['total']} tokens "
            + " ".join(f"{kind}={_cell(cost.get(kind))}" for kind in _TOKEN_KINDS)
        )
    return lines


async def _audit(
    client: RequestCapableClient,
    run_id: str,
    project_id: str,
    args: Namespace,
    *,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    """Print a run's audit status, token cost and findings (REQ-PIPELINE-107 AC-006).

    Reads the ``audit`` block of ``runs.get`` -- there is no audit verb -- so the
    CLI and the UI share one wire shape. A run with no recorded audit is a
    successfully answered question (``audit: off``), not a failure.
    """
    response = await client.request(
        {"type": "runs.get", "run_id": run_id, "project_id": project_id},
        expected_types=_RUN_RESPONSE_TYPES,
        timeout=RUN_READ_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        code = response.get("code", "") or "audit_failed"
        print(f"error[{code}]: {response.get('message', 'failed to read run')}", file=stderr)
        return EXIT_INPUT if code == "not_found" else EXIT_OTHER_SERVER

    run = response.get("run", {})
    audit = run.get("audit")
    if getattr(args, "json", False):
        print(json.dumps(audit, indent=2, sort_keys=True), file=stdout)
        return EXIT_OK
    if not audit:
        print("audit: off", file=stdout)
        return EXIT_OK

    print(_audit_summary_line(audit), file=stdout)
    token_cost = audit.get("token_cost") or {}
    print(
        "  tokens: " + " ".join(f"{kind}={_cell(token_cost.get(kind))}" for kind in _TOKEN_KINDS),
        file=stdout,
    )
    for line in _execution_cost_lines(run.get("node_runs", [])):
        print(line, file=stdout)
    rows = _audit_filter_rows(audit.get("verdicts", []), args)
    if not rows:
        print("no matching verdicts", file=stdout)
        return EXIT_OK
    for line in _audit_table(rows):
        print(line, file=stdout)
    for verdict in rows:
        if verdict.get("proposal"):
            print(
                f"proposal [{_audit_node_label(verdict)} {verdict.get('scope')}]: "
                f"{verdict['proposal']}",
                file=stdout,
            )
    return EXIT_OK


async def _token_report(
    client: RequestCapableClient,
    request: dict,
    response_type: str,
    render_table: Callable[[dict], list[str]],
    *,
    as_json: bool,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    """Send a token-economics request and print the reply as JSON or a table."""
    response = await client.request(
        request,
        expected_types=(response_type, "error"),
        timeout=RUN_READ_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        code = response.get("code", "") or "report_failed"
        print(f"error[{code}]: {response.get('message', 'request failed')}", file=stderr)
        return EXIT_INPUT if code == "not_found" else EXIT_OTHER_SERVER
    if as_json:
        print(json.dumps(response, indent=2, sort_keys=True), file=stdout)
    else:
        for line in render_table(response):
            print(line, file=stdout)
    return EXIT_OK


def _cell(value: object) -> str:
    return "-" if value is None else str(value)


def _usage_table(response: dict) -> list[str]:
    header = (
        "node",
        "item",
        "attempt",
        "model",
        "input",
        "output",
        "cache_write",
        "cache_read",
        "cache",
    )
    invocations = response.get("invocations", [])
    rows = [
        (
            _cell(entry.get("node_id")),
            _cell(entry.get("item_key")),
            _cell(entry.get("attempt")),
            _cell(entry.get("served_model")),
            _cell(entry.get("input_tokens")),
            _cell(entry.get("output_tokens")),
            _cell(entry.get("cache_write_tokens")),
            _cell(entry.get("cache_read_tokens")),
            _cell(entry.get("cache_status")),
        )
        for entry in invocations
    ]
    # REQ-BUG-034: the column exists only when a call the engine ended is in the ledger.
    if any(entry.get("partial") for entry in invocations):
        header = (*header, "partial")
        rows = [
            (*row, _cell(entry.get("partial_cause") if entry.get("partial") else None))
            for row, entry in zip(rows, invocations)
        ]
    return _format_table(header, rows)


def _interactions_table(response: dict) -> list[str]:
    header = ("turn", "kind", "source_or_tool", "cache_read", "cache_write", "output")
    rows = [
        (
            _cell(turn.get("turn_index")),
            _cell(turn.get("turn_kind")),
            _cell(turn.get("tool_name") or turn.get("prompt_source")),
            _cell(turn.get("cache_read_tokens")),
            _cell(turn.get("cache_write_tokens")),
            _cell(turn.get("output_tokens")),
        )
        for turn in response.get("turns", [])
    ]
    return _format_table(header, rows)


def _format_table(header: tuple[str, ...], rows: list[tuple[str, ...]]) -> list[str]:
    widths = [max(len(str(row[i])) for row in [header, *rows]) for i in range(len(header))]
    return [
        "  ".join(str(cell).ljust(width) for cell, width in zip(row, widths)).rstrip()
        for row in [header, *rows]
    ]


def _format_usage_suffix(usage: dict | None, served_model: str | None) -> str:
    """Render a compact `(in=.. out=.. cost=$.. model=..)` usage suffix.

    Tokens written to or read from the cache are named only when there are any.

    Returns an empty string when `usage` is absent or every field is `None`
    (the AI tool reported nothing) -- never renders a coerced 0 (AC-005).
    """
    if not usage:
        parts = []
    else:
        parts = []
        input_tokens = usage.get("input_tokens")
        output_tokens = usage.get("output_tokens")
        cost = usage.get("reported_cost")
        if input_tokens is not None:
            parts.append(f"in={input_tokens}")
        if output_tokens is not None:
            parts.append(f"out={output_tokens}")
        if usage.get("cache_creation_tokens"):
            parts.append(f"cache_write={usage['cache_creation_tokens']}")
        if usage.get("cache_read_tokens"):
            parts.append(f"cache_read={usage['cache_read_tokens']}")
        if cost is not None:
            parts.append(f"cost=${cost}")
        # REQ-BUG-034: a figure that holds a call the engine ended is what its agent
        # reported up to the end, and names why it ended.
        if usage.get("partial"):
            parts.append(f"partial={usage.get('partial_cause') or 'unknown'}")
    if served_model:
        parts.append(f"model={served_model}")
    return f"({' '.join(parts)})" if parts else ""


async def _token_command(
    args: Namespace,
    client: RequestCapableClient,
    project_id: str,
    *,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    """Send `runs.usage` / `runs.interactions` unchanged (add-on parity, AC-001)."""
    as_json = getattr(args, "json", False)
    if args.action == "usage":
        request: dict = {"type": "runs.usage", "run_id": args.run_id, "project_id": project_id}
        if args.node:
            request["node_ids"] = args.node
        if args.model:
            request["models"] = args.model
        return await _token_report(
            client,
            request,
            "run_usage",
            _usage_table,
            as_json=as_json,
            stdout=stdout,
            stderr=stderr,
        )
    request = {
        "type": "runs.interactions",
        "run_id": args.run_id,
        "project_id": project_id,
        "node_id": args.node_id,
    }
    if args.attempt is not None:
        request["attempt"] = args.attempt
    return await _token_report(
        client,
        request,
        "run_interactions",
        _interactions_table,
        as_json=as_json,
        stdout=stdout,
        stderr=stderr,
    )


async def _incidents(
    client: RequestCapableClient,
    run_id: str,
    *,
    as_json: bool,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    """Print the run's incidents (``incidents.list`` filtered to the run).

    The listing includes the incidents of the run's nested sub-pipeline runs
    (``include_sub_runs``); each of those is marked with its ``scope``.

    ``--json`` prints the server message verbatim so a supervising script reads the
    watchdog's ``attempts``, ``watchdog_not_attempted`` and ``budget_consumed`` through the
    public API (REQ-CLI-035).
    """
    response = await client.request(
        {"type": "incidents.list", "run_id": run_id, "include_sub_runs": True},
        expected_types=("incidents_list", "error"),
        timeout=RUN_READ_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        return runs_supervision.report_server_error(response, "incidents_failed", stderr)
    if as_json:
        print(json.dumps(response, indent=2, sort_keys=True), file=stdout)
        return EXIT_OK
    incidents = response.get("incidents", [])
    if not incidents:
        print(f"run {run_id} has no incidents", file=stdout)
    for incident in incidents:
        scope = incident.get("scope")
        scope_label = f" (sub-pipeline scope {scope})" if scope else ""
        print(
            f"incident {incident.get('id')} node {incident.get('node_id')}{scope_label}: "
            f"attempts={incident.get('attempts')} "
            f"budget_consumed={incident.get('budget_consumed')} "
            f"{incident.get('failure_reason') or ''}".rstrip(),
            file=stdout,
        )
    return EXIT_OK


_SUPERVISION_ACTIONS: tuple[str, ...] = ("list", "answer", "review", "cancel", "output")


async def _supervise(
    args: Namespace,
    client: RequestCapableClient,
    workspace_root: Path,
    project_id: str | None,
    *,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    """Dispatch the REQ-CLI-031 verbs that supervise a run without a terminal."""
    if project_id is None:
        print(
            "error[no_project]: the current workspace is not registered "
            "with the server, so the run cannot be addressed",
            file=stderr,
        )
        return EXIT_INPUT
    if args.action == "list":
        return await runs_supervision.list_project_runs(
            client, workspace_root, args, project_id, stdout=stdout, stderr=stderr
        )
    if args.action == "answer":
        return await runs_supervision.answer_gate(
            client, args.run_id, project_id, args, stdout=stdout, stderr=stderr
        )
    if args.action == "review":
        return await runs_supervision.review_gate(
            client, args.run_id, project_id, args, stdout=stdout, stderr=stderr
        )
    if args.action == "cancel":
        return await runs_supervision.cancel_run(
            client, args.run_id, project_id, stdout=stdout, stderr=stderr
        )
    return await runs_supervision.print_output(
        client,
        args.run_id,
        project_id,
        as_json=getattr(args, "json", False),
        stdout=stdout,
        stderr=stderr,
    )


async def _orchestrate(
    args: Namespace,
    client: RequestCapableClient,
    workspace_root: Path,
    *,
    has_local_project: bool,
    stdout: TextIO,
    stderr: TextIO,
    stdin_reader: StdinReader,
    signal_installer: SignalInstaller,
) -> int:
    """Connect, resolve the project scope, and dispatch the action."""
    await client.connect()
    if client.status != ConnectionStatus.CONNECTED:
        reason = client.error_message or "unable to reach server"
        print(f"error[connection_failed]: {reason}", file=stderr)
        await client.disconnect()
        return EXIT_RUNTIME

    try:
        repo_root = gather_invocation_context().get("repo_root")
        # Both actions address a run through its owning project: `runs.get` is
        # project-scoped, and the attach path needs the id to issue a cancel.
        project_id = await resolve_project_id(client, workspace_root, repo_root)
        if project_id is None and not has_local_project:
            print(f"error[no_project]: no Artalized project at {Path.cwd()}", file=stderr)
            return EXIT_INPUT
        if args.action == "status":
            if project_id is None:
                print(
                    "error[no_project]: the current workspace is not registered "
                    "with the server, so the run cannot be addressed",
                    file=stderr,
                )
                return EXIT_INPUT
            return await _status(
                client,
                args.run_id,
                project_id,
                as_json=getattr(args, "json", False),
                stdout=stdout,
                stderr=stderr,
            )
        if args.action == "audit":
            if project_id is None:
                print(
                    "error[no_project]: the current workspace is not registered "
                    "with the server, so the run cannot be addressed",
                    file=stderr,
                )
                return EXIT_INPUT
            return await _audit(client, args.run_id, project_id, args, stdout=stdout, stderr=stderr)
        if args.action == "incidents":
            return await _incidents(
                client,
                args.run_id,
                as_json=getattr(args, "json", False),
                stdout=stdout,
                stderr=stderr,
            )
        if args.action == "repair":
            if project_id is None:
                print(
                    "error[no_project]: the current workspace is not registered "
                    "with the server, so the run cannot be addressed",
                    file=stderr,
                )
                return EXIT_INPUT
            return await _repair(
                client,
                args.run_id,
                project_id,
                args.node,
                getattr(args, "attempt", None),
                as_json=getattr(args, "json", False),
                stdout=stdout,
                stderr=stderr,
            )
        if args.action == "dag":
            if project_id is None:
                print(
                    "error[no_project]: the current workspace is not registered "
                    "with the server, so the run cannot be addressed",
                    file=stderr,
                )
                return EXIT_INPUT
            return await _dag(
                client,
                args.run_id,
                project_id,
                getattr(args, "scope", None),
                as_json=getattr(args, "json", False),
                stdout=stdout,
                stderr=stderr,
            )
        if args.action == "continue":
            if project_id is None:
                print(
                    "error[no_project]: the current workspace is not registered "
                    "with the server, so the run cannot be addressed",
                    file=stderr,
                )
                return EXIT_INPUT
            return await runs_continue.continue_run(
                client,
                args.run_id,
                project_id,
                args,
                stdout=stdout,
                stderr=stderr,
                stdin_reader=stdin_reader,
                signal_installer=signal_installer,
            )
        if args.action == "fix":
            if project_id is None:
                print(
                    "error[no_project]: the current workspace is not registered "
                    "with the server, so the run cannot be addressed",
                    file=stderr,
                )
                return EXIT_INPUT
            return await runs_fix.fix_run(
                client,
                args.run_id,
                project_id,
                args,
                stdout=stdout,
                stderr=stderr,
                stdin_reader=stdin_reader,
                signal_installer=signal_installer,
            )
        if args.action in _SUPERVISION_ACTIONS:
            return await _supervise(
                args, client, workspace_root, project_id, stdout=stdout, stderr=stderr
            )
        if args.action in ("usage", "interactions"):
            if project_id is None:
                print(
                    "error[no_project]: the current workspace is not registered "
                    "with the server, so the run cannot be addressed",
                    file=stderr,
                )
                return EXIT_INPUT
            return await _token_command(args, client, project_id, stdout=stdout, stderr=stderr)
        # An unresolved project only disarms cancellation; attaching itself is
        # run-scoped and works without it, so the block still proceeds.
        return await _attach(
            client,
            args.run_id,
            project_id or "",
            quiet=getattr(args, "quiet", False),
            stdout=stdout,
            stderr=stderr,
            stdin_reader=stdin_reader,
            signal_installer=signal_installer,
        )
    except NotConnectedError as exc:
        # The socket dropped after `connect()` succeeded — reachable on every
        # round-trip this verb makes outside the attach loop's own handlers
        # (`resolve_project_id`, and `runs.get` for `status`). Both halves of
        # the verb owe the caller a structured line and a documented exit code
        # (REQ-CLI-017 AC-003/AC-007), never a Python traceback.
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_OTHER_SERVER
    except TimeoutError as exc:
        # The server holds the socket open but never answers a round-trip.
        print(
            f"error[server_timeout]: server did not answer within {waited_seconds(exc):g}s",
            file=stderr,
        )
        return EXIT_OTHER_SERVER
    finally:
        await client.disconnect()


def run(
    args: Namespace,
    config: Config,
    *,
    client_factory: ClientFactory | None = None,
    workspace_root: Path | None = None,
    stdout: TextIO = sys.stdout,
    stderr: TextIO = sys.stderr,
    stdin_reader: StdinReader | None = None,
    signal_installer: SignalInstaller | None = None,
) -> int:
    """Synchronous entry point used by ``main()`` and tests."""
    local_root = workspace_root or default_workspace_root()

    factory = client_factory or _default_client_factory
    client = factory(config)
    return asyncio.run(
        _orchestrate(
            args,
            client,
            local_root or Path.cwd(),
            has_local_project=local_root is not None,
            stdout=stdout,
            stderr=stderr,
            stdin_reader=stdin_reader or default_stdin_readline,
            signal_installer=signal_installer or default_signal_installer,
        )
    )
