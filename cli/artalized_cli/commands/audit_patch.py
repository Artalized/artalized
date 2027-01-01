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

"""One-shot handler for ``artalized audit-patch`` (REQ-PIPELINE-109).

``plan`` asks the server for a patch plan of chosen deep-audit findings (no model is called) and
prints it; only an interactive confirmation then calls ``approve``, the one server call that spends
tokens. Outside a terminal ``plan`` prints the plan id and the approve command and exits 0.
``show`` prints a stored plan with its patches and their cost, ``list`` the patches of a deep audit
or of a run with their replay evidence, their integration and the before/after metrics.
"""

import json
from argparse import Namespace
from typing import Any

from artalized_cli.commands import EXIT_OK
from artalized_cli.commands.analytics_format import cell, compare_lines, format_table
from artalized_cli.commands.audit_request import (
    AuditProject,
    AuditSession,
    approved_cap,
    cap_line,
    run_audit_command,
    with_approval_options,
)
from artalized_cli.config import Config

FINDING_HEADER = ("verdict_id", "node_identity", "scope", "executions", "estimate_tokens")
EVIDENCE_HEADER = ("execution", "comparison", "side", "completed", "median_tokens", "verdict")
STEP_HEADER = ("step", "state", "estimate_tokens", "measured_tokens", "charged_tokens")
REPLAY_SIDES = ("original", "patched")
NOT_MEASURED = "not measured"
PREFLIGHT_READY = "ready"
STEP_DONE = "done"
INTEGRATION_MERGED = "merged"


def _measured(value: object) -> str:
    return NOT_MEASURED if value is None else str(value)


def _indented(lines: list[str]) -> list[str]:
    return [f"    {line}" for line in lines]


def _finding_row(finding: dict) -> tuple[str, ...]:
    return (
        cell(finding.get("verdict_id")),
        cell(finding.get("node_identity")),
        cell(finding.get("scope")),
        cell(len(finding.get("executions") or [])),
        cell(finding.get("estimate_tokens")),
    )


def _finding_lines(finding: dict) -> list[str]:
    """What is patched, the estimate per step, and a warning when no proof is possible."""
    verdict_id = cell(finding.get("verdict_id"))
    estimate = finding.get("estimate") or {}
    steps = ", ".join(
        f"{step} {cell(estimate.get(f'{step}_tokens'))} ({cell(estimate.get(f'{step}_basis'))})"
        for step in ("authoring", "replay", "judging")
    )
    lines = [f"  {verdict_id}: {cell(finding.get('finding'))}"]
    if finding.get("proposal"):
        lines.append(f"    proposal: {finding['proposal']}")
    lines.append(f"    patchable files: {', '.join(finding.get('patchable_files') or []) or '-'}")
    lines.append(f"    estimate: {steps}")
    if not finding.get("can_be_proven"):
        lines.append(
            "    warning: this finding can only end unproven; "
            f"leave it out with approve --drop {verdict_id}"
        )
    for execution in finding.get("executions") or []:
        preflight = execution.get("preflight") or {}
        if preflight.get("outcome") != PREFLIGHT_READY:
            lines.append(
                f"    execution {cell(execution.get('node_run_id'))}: "
                f"{cell(preflight.get('outcome'))} - {cell(preflight.get('message'))}"
            )
    return lines


def _plan_lines(record: dict) -> list[str]:
    plan = record.get("plan") or {}
    findings = plan.get("findings") or []
    lines = [
        f"Audit-patch plan {cell(record.get('id'))} [{cell(record.get('status'))}] "
        f"of deep audit {cell(record.get('deep_audit_id'))}",
    ]
    if record.get("status_reason"):
        lines.append(f"Reason: {record['status_reason']}")
    lines.append(cap_line(record))
    if record.get("dropped"):
        lines.append(f"Dropped at approval: {', '.join(record['dropped'])}")
    if findings:
        rows = [_finding_row(finding) for finding in findings]
        lines.extend(["", *format_table(FINDING_HEADER, rows), "", "Findings:"])
        for finding in findings:
            lines.extend(_finding_lines(finding))
    else:
        lines.extend(["", "Nothing to patch: no finding was planned."])
    not_patched = plan.get("not_patched") or []
    if not_patched:
        lines.extend(["", "Not patched:"])
        lines.extend(
            f"  {cell(entry.get('verdict_id'))} {cell(entry.get('node_identity'))} "
            f"{cell(entry.get('scope'))}: {cell(entry.get('reason'))}"
            for entry in not_patched
        )
    return lines


def _verdict_cell(verdict: dict | None) -> str:
    if verdict is None:
        return "not judged"
    severity = f" ({verdict['severity']})" if verdict.get("severity") else ""
    return f"{cell(verdict.get('verdict'))}{severity}"


def _evidence_row(execution: dict, side: str) -> tuple[str, ...]:
    figures = execution.get(side) or {}
    samples = figures.get("samples")
    return (
        cell(execution.get("node_run_id")),
        cell(execution.get("comparison_id")),
        side,
        f"{cell(figures.get('completed'))}/{samples}" if samples else "no samples",
        _measured(figures.get("median_tokens")),
        _verdict_cell(figures.get("verdict")),
    )


def _test_line(result: dict) -> str:
    installed, patched = (
        "passes" if result.get(f"passed_on_{files}") else "fails"
        for files in ("installed", "patched")
    )
    return f"  regression test: {installed} on the installed files, {patched} on the patched files"


def _evidence_lines(patch: dict) -> list[str]:
    """The figures the decision compared; without a decision, the comparisons made so far."""
    decision = patch.get("decision")
    comparisons = ", ".join(patch.get("comparison_ids") or [])
    if not decision:
        return [f"  replay comparisons: {comparisons}"] if comparisons else []
    rows = [
        _evidence_row(execution, side)
        for execution in decision.get("executions") or []
        for side in REPLAY_SIDES
    ]
    lines = ["  replay evidence:", *_indented(format_table(EVIDENCE_HEADER, rows))]
    if decision.get("regression_test"):
        lines.append(_test_line(decision["regression_test"]))
    return lines


def _integration_line(integration: dict) -> str:
    status, reason = cell(integration.get("status")), integration.get("reason")
    run = ""
    if integration.get("run_id"):
        run = f" run {integration['run_id']} [{cell(integration.get('run_status'))}]"
    if status == INTEGRATION_MERGED:
        text = (
            f"merged by{run} as commit {cell(integration.get('commit'))} "
            f"at {cell(integration.get('merged_at'))}"
        )
    else:
        text = f"{status}{run}{f' - {reason}' if reason else ''}"
    return f"  integration: {text}"


def _definition_lines(definitions: dict) -> list[str]:
    """The node's metrics under the judged definition and under the one since the merge."""
    after_hash = definitions.get("after_hash")
    if after_hash is None:
        return [f"  no delta: {cell(definitions.get('reason'))}"]
    comparison = {
        "a": {"aggregates": definitions.get("before")},
        "b": {"aggregates": definitions.get("after")},
        "delta": definitions.get("delta"),
        "reason": definitions.get("reason"),
    }
    table = compare_lines(comparison, sides=("before", "after"), missing=NOT_MEASURED)
    return [
        f"  definitions: before {cell(definitions.get('before_hash'))}, after {after_hash}",
        *_indented(table),
    ]


def _step_row(step: dict) -> tuple[str, ...]:
    measured = step.get("measured_tokens")
    return (
        cell(step.get("kind")),
        cell(step.get("state")),
        cell(step.get("estimate_tokens")),
        _measured(measured) if step.get("state") == STEP_DONE else cell(measured),
        cell(step.get("charged_tokens")),
    )


def _patch_lines(patch: dict) -> list[str]:
    """One patch as `audit_patches.list` returns it; `audit_patches.get` adds its costs."""
    lines = [
        f"Patch {cell(patch.get('patch_id'))} [{cell(patch.get('status'))}]: "
        f"{cell(patch.get('node_identity'))} {cell(patch.get('scope'))}",
        f"  verdict: {cell(patch.get('verdict_id'))}",
    ]
    if patch.get("reason"):
        lines.append(f"  reason: {patch['reason']}")
    lines.extend(_evidence_lines(patch))
    if patch.get("costs"):
        rows = [_step_row(step) for step in patch["costs"]]
        lines.extend(["  cost:", *_indented(format_table(STEP_HEADER, rows))])
    if patch.get("finding_path"):
        lines.append(f"  repair finding: {patch['finding_path']}")
    if patch.get("integration"):
        lines.append(_integration_line(patch["integration"]))
    if patch.get("definitions"):
        lines.extend(_definition_lines(patch["definitions"]))
    return lines


def _detail_lines(record: dict) -> list[str]:
    lines = _plan_lines(record)
    for patch in record.get("patches") or []:
        lines.extend(["", *_patch_lines(patch)])
    return lines


def _listing_lines(response: dict) -> list[str]:
    lines: list[str] = []
    for patch in response.get("audit_patches") or []:
        lines.extend([*([""] if lines else []), *_patch_lines(patch)])
    return lines or ["No audit patches."]


def _json_line(response: dict) -> str:
    return json.dumps(response, indent=2, sort_keys=True)


async def _plan(args: Namespace, session: AuditSession, project: AuditProject) -> int:
    request = {
        "type": "audit_patches.plan",
        "project_id": project.project_id,
        "deep_audit_id": args.deep_audit_id,
        "verdict_ids": list(args.finding),
    }
    response = await session.call(request, "audit_patch_plan")
    if response is None:
        return session.exit_code_for_failure()
    if args.json:
        session.print_lines([_json_line(response)])
        return EXIT_OK
    record = response.get("plan") or {}
    session.print_lines(_plan_lines(record))
    plan_id = str(record.get("id"))
    if not (record.get("plan") or {}).get("findings") or not session.confirm_plan(
        f"artalized audit-patch approve {plan_id}"
    ):
        return EXIT_OK
    return await _approve(args, session, project, plan_id)


async def _approve(
    args: Namespace, session: AuditSession, project: AuditProject, plan_id: str
) -> int:
    request = {
        "type": "audit_patches.approve",
        "project_id": project.project_id,
        "plan_id": plan_id,
    }
    response = await session.call(with_approval_options(args, request), "audit_patch_approval")
    if response is None:
        return session.exit_code_for_failure()
    plan = response.get("plan") or {}
    session.print_lines(
        [
            f"Audit-patch plan {cell(plan.get('id'))} is {cell(plan.get('status'))} "
            f"with a cap of {cell(approved_cap(plan))} tokens.",
            f"Follow it with: artalized audit-patch show {cell(plan.get('id'))}",
        ]
    )
    return EXIT_OK


async def _show(args: Namespace, session: AuditSession, project: AuditProject) -> int:
    request = {
        "type": "audit_patches.get",
        "project_id": project.project_id,
        "plan_id": args.plan_id,
    }
    response = await session.call(request, "audit_patch_plan")
    if response is None:
        return session.exit_code_for_failure()
    session.print_lines(
        [_json_line(response)] if args.json else _detail_lines(response.get("plan") or {})
    )
    return EXIT_OK


async def _list(args: Namespace, session: AuditSession, project: AuditProject) -> int:
    source = {"run_id": args.run} if args.run is not None else {"deep_audit_id": args.deep_audit}
    request = {"type": "audit_patches.list", "project_id": project.project_id, **source}
    response = await session.call(request, "audit_patches_list")
    if response is None:
        return session.exit_code_for_failure()
    session.print_lines([_json_line(response)] if args.json else _listing_lines(response))
    return EXIT_OK


def run(args: Namespace, config: Config, **seams: Any) -> int:
    """Synchronous entry point used by ``main()`` and tests; ``seams`` as `run_audit_command`."""

    async def action(session: AuditSession, project: AuditProject) -> int:
        if args.audit_patch_action == "plan":
            code = await _plan(args, session, project)
        elif args.audit_patch_action == "approve":
            code = await _approve(args, session, project, args.plan_id)
        elif args.audit_patch_action == "show":
            code = await _show(args, session, project)
        else:
            code = await _list(args, session, project)
        return code

    return run_audit_command(action, config, **seams)
