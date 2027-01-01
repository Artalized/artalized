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

"""One-shot handler for ``artalized deep-audit`` (REQ-PIPELINE-152).

``plan`` asks the server for a deep-audit plan (no model is called) and prints it; only an
interactive confirmation then calls ``approve``, the one server call that spends tokens.
Outside a terminal ``plan`` prints the plan and its id and exits 0 without approving, so a script
or an agent never approves by accident. ``approve`` and ``show`` take the plan id.
"""

import json
from argparse import Namespace
from typing import Any, TextIO

from artalized_cli.commands import EXIT_INPUT, EXIT_OK
from artalized_cli.commands.analytics_format import cell, format_table
from artalized_cli.commands.audit_request import (
    AuditProject,
    AuditSession,
    approved_cap,
    cap_line,
    resolve_pipeline_id,
    run_audit_command,
    with_approval_options,
)
from artalized_cli.config import Config

NODE_HEADER = ("node_identity", "executions", "sessions", "tier", "estimate_tokens", "basis")
ENDED_STATUSES = ("completed", "failed")


def _node_row(node: dict) -> tuple[str, ...]:
    return (
        cell(node.get("node_identity")),
        cell(len(node.get("executions") or [])),
        cell(node.get("sessions")),
        cell(node.get("model_tier")),
        cell(node.get("estimate_tokens")),
        cell(node.get("estimate_basis")),
    )


def _source_note(source: dict) -> str:
    """The characters the auditor reads, when the text is clipped, and a change since the runs."""
    size, full_size = source.get("size"), source.get("full_size")
    notes = [cell(size) if full_size in (None, size) else f"{cell(size)} of {cell(full_size)}"]
    if source.get("changed_since_run"):
        notes.append("changed since the judged runs")
    return ", ".join(notes)


def _withheld_note(entry: dict) -> str:
    """The scopes that cannot be judged yet, each with its reason; empty without any."""
    return "; ".join(
        f"{cell(scope.get('scope'))} ({cell(scope.get('reason'))})"
        for scope in entry.get("withheld_scopes") or []
    )


def _judged_line(entry: dict) -> str:
    withheld = _withheld_note(entry)
    in_progress = ", ".join(entry.get("in_progress_deep_audit_ids") or [])
    return (
        f"  {cell(entry.get('node_identity'))}"
        f"{f' - being judged by deep audit {in_progress}' if in_progress else ''}"
        f"{f' - not judged: {withheld}' if withheld else ''}"
    )


def _evidence_lines(node: dict) -> list[str]:
    lines = [f"  {cell(node.get('node_identity'))}:"]
    lines.append(f"    scopes: {', '.join(node.get('scopes') or []) or '-'}")
    withheld = _withheld_note(node)
    if withheld:
        lines.append(f"    not judged: {withheld}")
    sources = ", ".join(
        f"{cell(source.get('path') or source.get('kind'))} ({_source_note(source)})"
        for source in node.get("sources") or []
    )
    lines.append(f"    evidence sources: {sources or '-'}")
    for execution in node.get("executions") or []:
        missing = ", ".join(execution.get("missing_evidence") or [])
        lines.append(
            f"    execution {cell(execution.get('node_run_id'))} "
            f"[{cell(execution.get('status'))}]: {cell(execution.get('reason'))}"
            f"{f' - missing evidence: {missing}' if missing else ''}"
        )
    return lines


def _plan_lines(record: dict) -> list[str]:
    plan = record.get("plan") or {}
    nodes = plan.get("nodes") or []
    lines = [
        f"Deep-audit plan {cell(record.get('id'))} [{cell(record.get('status'))}]",
        cap_line(record),
    ]
    if nodes:
        lines.extend(["", *format_table(NODE_HEADER, [_node_row(node) for node in nodes])])
        lines.extend(["", "Evidence:"])
        for node in nodes:
            lines.extend(_evidence_lines(node))
    else:
        lines.extend(["", "Nothing to judge: no node was planned."])
    judged = plan.get("already_judged") or []
    if judged:
        lines.extend(["", "Already judged (re-plan with --rejudge to judge again):"])
        lines.extend(_judged_line(entry) for entry in judged)
    not_covered = record.get("not_covered") or []
    if not_covered:
        lines.extend(["", "Not covered:"])
        lines.extend(
            f"  {cell(entry.get('node_identity'))}: {cell(entry.get('reason'))}"
            for entry in not_covered
        )
    return lines


def _verdict_lines(verdict: dict) -> list[str]:
    severity = f" ({verdict['severity']})" if verdict.get("severity") else ""
    reason = f" - {verdict['reason']}" if verdict.get("reason") else ""
    lines = [
        f"  {cell(verdict.get('node_identity'))} "
        f"{cell(verdict.get('scope'))}: {cell(verdict.get('verdict'))}{severity}{reason}"
    ]
    if verdict.get("origin"):
        lines.append(
            f"    origin: {verdict['origin']}, handbook rule: {cell(verdict.get('handbook_rule'))}"
        )
    if verdict.get("proposal"):
        lines.append(f"    proposal: {verdict['proposal']}")
    if verdict.get("verdict_id"):
        lines.append(f"    verdict id: {verdict['verdict_id']}")
    return lines


def _detail_lines(record: dict) -> list[str]:
    lines = _plan_lines(record)
    measured = record.get("measured_tokens")
    if measured is not None or record.get("status") in ENDED_STATUSES:
        lines.extend(["", f"Measured tokens: {'not measured' if measured is None else measured}"])
    verdicts = record.get("verdicts") or []
    if verdicts:
        lines.extend(["", "Verdicts:"])
        for verdict in verdicts:
            lines.extend(_verdict_lines(verdict))
    return lines


def _plan_request(args: Namespace, project_id: str, pipeline_id: str) -> dict:
    request: dict = {
        "type": "deep_audit.plan",
        "project_id": project_id,
        "pipeline_id": pipeline_id,
        "suspects": bool(getattr(args, "suspects", False)),
    }
    if getattr(args, "node", None):
        request["nodes"] = list(args.node)
    if getattr(args, "rejudge", None):
        request["rejudge"] = list(args.rejudge)
    if getattr(args, "last_runs", None) is not None:
        request["last_runs"] = args.last_runs
    return request


def _print_approval(response: dict, stdout: TextIO) -> None:
    status = response.get("status")
    plan = response.get("plan") or {}
    if status == "superseded":
        print(
            "The audited runs, a node definition, the planned evidence or the judged state of a "
            "node changed since the plan was built. "
            "Nothing was dispatched; review the rebuilt plan and approve it again.",
            file=stdout,
        )
        for line in _plan_lines(plan):
            print(line, file=stdout)
    else:
        print(
            f"Deep audit {cell(plan.get('id'))} is {cell(status)} "
            f"with a cap of {cell(approved_cap(plan))} tokens.",
            file=stdout,
        )


async def _plan(args: Namespace, session: AuditSession, project: AuditProject) -> int:
    pipeline_id = await resolve_pipeline_id(
        session.client,
        args,
        project.config.effective_aliases,
        project.workspace_root,
        session.stderr,
    )
    if pipeline_id is None:
        return EXIT_INPUT
    request = _plan_request(args, project.project_id, pipeline_id)
    response = await session.call(request, "deep_audit_plan")
    if response is None:
        return session.exit_code_for_failure()
    record = response.get("plan") or {}
    if getattr(args, "json", False):
        print(json.dumps(response, indent=2, sort_keys=True), file=session.stdout)
        return EXIT_OK
    session.print_lines(_plan_lines(record))
    plan_id = str(record.get("id"))
    if not (record.get("plan") or {}).get("nodes") or not session.confirm_plan(
        f"artalized deep-audit approve {plan_id}"
    ):
        return EXIT_OK
    return await _approve(args, session, project, plan_id)


async def _approve(
    args: Namespace, session: AuditSession, project: AuditProject, plan_id: str
) -> int:
    request = {
        "type": "deep_audit.approve",
        "project_id": project.project_id,
        "deep_audit_id": plan_id,
    }
    response = await session.call(with_approval_options(args, request), "deep_audit_approval")
    if response is None:
        return session.exit_code_for_failure()
    _print_approval(response, session.stdout)
    return EXIT_OK


async def _show(args: Namespace, session: AuditSession, project: AuditProject) -> int:
    request = {
        "type": "deep_audit.get",
        "project_id": project.project_id,
        "deep_audit_id": args.plan_id,
    }
    response = await session.call(request, "deep_audit")
    if response is None:
        return session.exit_code_for_failure()
    if getattr(args, "json", False):
        print(json.dumps(response, indent=2, sort_keys=True), file=session.stdout)
    else:
        session.print_lines(_detail_lines(response.get("deep_audit") or {}))
    return EXIT_OK


def run(args: Namespace, config: Config, **seams: Any) -> int:
    """Synchronous entry point used by ``main()`` and tests; ``seams`` as `run_audit_command`."""

    async def action(session: AuditSession, project: AuditProject) -> int:
        if args.deep_audit_action == "plan":
            code = await _plan(args, session, project)
        elif args.deep_audit_action == "approve":
            code = await _approve(args, session, project, args.plan_id)
        else:
            code = await _show(args, session, project)
        return code

    return run_audit_command(action, config, **seams)
