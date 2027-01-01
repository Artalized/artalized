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

"""``artalized runs continue <run-id>`` (REQ-PIPELINE-134).

Continues a run that ended `failed`, `cancelled` or `incomplete` as a new run that reuses the
recorded results of its still-valid nodes. The verb prints the reuse plan and the
continuation's run id, then attaches to the continuation unless ``--detach`` is
given. A refusal prints ``error[<code>]: <message>`` with the details the code
carries and exits non-zero.
"""

import json
from argparse import Namespace
from collections import Counter
from typing import TextIO

from artalized_cli.client import RequestCapableClient
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_OTHER_SERVER
from artalized_cli.commands.entry_plan_options import (
    ENTRY_PLAN_CODES,
    EntryPlanOptionError,
    build_entry_plan,
    describe_entry_plan,
    print_entry_plan_refusal,
    probe_request_timeout,
    wants_entry_plan,
)
from artalized_cli.run_attach import (
    SignalInstaller,
    StdinReader,
    await_terminal_state,
)

_RESPONSE_TYPES: tuple[str, ...] = ("runs.continue_ok", "error")
_CALLER_ERROR_CODES: frozenset[str] = frozenset(
    {
        "not_found",
        "invalid_status",
        "invalid_input",
        "missing_field",
        "superseded",
        "deep_audit_run",
        "audit_patch_run",
        "workspace_changed",
        "worktree_locked",
        "concurrency_cap_reached",
        "concurrency_key_held",
        *ENTRY_PLAN_CODES,
    }
)


#: How long ``runs.continue`` may take to answer. The server builds the reuse plan and
#: compares every directory the run touched before it answers, which took about 20 s
#: on this repository; the shared 5 s request timeout reported a continuation that
#: the server went on to create as ``server_timeout``.
CONTINUE_REQUEST_TIMEOUT_SECONDS = 180.0


def _plan_lines(plan: list[dict]) -> list[str]:
    """The reuse plan as a table: one row per node with its decision and reason code."""
    if not plan:
        return []
    width = max(len(str(entry.get("node_id", ""))) for entry in plan)
    return [
        f"  {str(entry.get('node_id', '')):<{width}}  {entry.get('decision', ''):<6}"
        f"  {entry.get('reason') or ''}".rstrip()
        for entry in plan
    ]


def _difference_lines(differences: list[dict]) -> list[str]:
    return [f"  {item['directory']}: {item['difference']}" for item in differences]


def _setting_lines(response: dict) -> list[str]:
    """What the answer says about settings; empty when they were compared and none differs."""
    if response.get("settings_not_compared"):
        return [
            "settings could not be compared with the project's current ones: "
            f"{response['settings_not_compared']}"
        ]
    differences = response.get("setting_differences", [])
    if not differences:
        return []
    entries_per_setting = Counter(item["setting"] for item in differences)
    lines = ["settings that differ from the project's current ones:"]
    for item in differences:
        # An empty value is shown as "" so the sentence does not lose its object.
        carried = item["carried"] or '""'
        current = item["current"] or '""'
        line = (
            f"  {item['setting']}: this continuation uses {carried}, the current value is {current}"
        )
        if entries_per_setting[item["setting"]] > 1:
            line += f" (pipelines: {', '.join(item['pipelines'])})"
        lines.append(line)
    lines.append("launching a new run applies the current values")
    return lines


def _print_refusal(response: dict, stderr: TextIO) -> int:
    code = response.get("code", "") or "continue_failed"
    if code in ENTRY_PLAN_CODES:
        return print_entry_plan_refusal(response, stderr)
    print(f"error[{code}]: {response.get('message', 'request failed')}", file=stderr)
    if code == "workspace_changed":
        for line in _difference_lines(response.get("differences", [])):
            print(line, file=stderr)
        print(
            "the workspace is not as the run left it; rerun with --accept-workspace-changes "
            "only when the change is intended",
            file=stderr,
        )
    elif code == "superseded":
        print(f"the latest run of the chain is {response.get('latest_run_id')}", file=stderr)
    elif code == "worktree_locked":
        print(f"held by run {response.get('holding_run_id')}", file=stderr)
    return EXIT_INPUT if code in _CALLER_ERROR_CODES else EXIT_OTHER_SERVER


def _print_summary(response: dict, source_run_id: str, stdout: TextIO) -> None:
    print("reuse plan:", file=stdout)
    for line in _plan_lines(response.get("plan", [])):
        print(line, file=stdout)
    if response.get("plan_unavailable"):
        print(f"plan unavailable: {response['plan_unavailable']}", file=stdout)
    differences = response.get("workspace_differences", [])
    if differences:
        print("workspace differences:", file=stdout)
        for line in _difference_lines(differences):
            print(line, file=stdout)
    for line in _setting_lines(response):
        print(line, file=stdout)
    describe_entry_plan(response, stdout)
    continuation_id = response.get("continuation_run_id")
    if response.get("dry_run"):
        print("dry run: no run created", file=stdout)
    elif response.get("reused_existing"):
        print(f"run {source_run_id} already continued by {continuation_id}", file=stdout)
    else:
        print(f"continuation {continuation_id} of {source_run_id}", file=stdout)


async def continue_run(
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
    """Send ``runs.continue``, print its answer and attach to the continuation unless detached."""
    request = {
        "type": "runs.continue",
        "project_id": project_id,
        "run_id": run_id,
        "rerun": list(getattr(args, "rerun", []) or []),
        "dry_run": bool(getattr(args, "dry_run", False)),
        "accept_workspace_changes": bool(getattr(args, "accept_workspace_changes", False)),
    }
    timeout = CONTINUE_REQUEST_TIMEOUT_SECONDS
    if wants_entry_plan(args):
        try:
            entry_plan = build_entry_plan(args)
        except EntryPlanOptionError as error:
            print(f"error[invalid_option]: {error}", file=stderr)
            return EXIT_INPUT
        if entry_plan is not None:
            request["entry_plan"] = entry_plan
        if getattr(args, "from_state", False):
            request["from_state"] = True
        timeout = max(timeout, await probe_request_timeout(client))
    try:
        response = await client.request(request, expected_types=_RESPONSE_TYPES, timeout=timeout)
    except TimeoutError:
        # The shared handler of the runs verbs reports the 5 s default; this request waited longer.
        print(
            f"error[server_timeout]: server did not answer runs.continue within {timeout:.0f}s",
            file=stderr,
        )
        return EXIT_OTHER_SERVER
    if response.get("type") == "error":
        return _print_refusal(response, stderr)
    as_json = bool(getattr(args, "json", False))
    if as_json:
        print(json.dumps(response, indent=2), file=stdout)
    else:
        _print_summary(response, run_id, stdout)
    continuation_id = response.get("continuation_run_id")
    if response.get("dry_run") or getattr(args, "detach", False) or not continuation_id:
        return EXIT_OK
    # With --json the attachment's progress goes to stderr so stdout stays one JSON document.
    return await await_terminal_state(
        client,
        continuation_id,
        project_id,
        stdout=stderr if as_json else stdout,
        stderr=stderr,
        stdin_reader=stdin_reader,
        signal_installer=signal_installer,
    )
