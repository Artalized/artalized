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

"""Entry-plan options shared by `artalized runs continue` and `artalized run --enter` (REQ-PIPELINE-136).

The options build the request's `entry_plan` object: the nodes to start at (`--from`),
the outputs of the nodes before them (`--assume-output NODE.KEY=VALUE`) and a plan file
(`--entry-plan FILE`). `--from-state` asks the pipeline's state probe to decide.
"""

import json
from argparse import ArgumentParser, Namespace
from pathlib import Path
from typing import TextIO

from artalized_cli.client import RequestCapableClient
from artalized_cli.commands import EXIT_INPUT
from artalized_cli.run_attach import REQUEST_TIMEOUT_SECONDS

# The probe time limit the server publishes; this is the limit of a server too old to say.
FALLBACK_PROBE_TIMEOUT_SECONDS = 3600.0
REQUEST_MARGIN_SECONDS = 30.0

ENTRY_PLAN_CODES: frozenset[str] = frozenset(
    {
        "unknown_node",
        "not_closed",
        "missing_upstream_output",
        "invalid_output",
        "state_contradiction",
        "entry_undecided",
        "no_state_probe",
        "work_exists",
        "session_unavailable",
        "region_incomplete",
        "probe_invalid",
        "probe_changed_workspace",
        "probe_failed",
    }
)


class EntryPlanOptionError(ValueError):
    """An entry-plan option is malformed; nothing is sent."""


def add_entry_plan_arguments(parser: ArgumentParser) -> None:
    """Add `--from`, `--assume-output`, `--entry-plan` and `--from-state` to *parser*."""
    parser.add_argument(
        "--from",
        dest="entry_nodes",
        action="append",
        default=[],
        metavar="NODE",
        help="Start at this node; the nodes before it are assumed done (repeatable)",
    )
    parser.add_argument(
        "--assume-output",
        dest="assume_outputs",
        action="append",
        default=[],
        metavar="NODE.KEY=VALUE",
        help=(
            "An output of a node before the entry, which is not run (repeatable); "
            "NODE.KEY:=JSON supplies a typed value such as true, 3 or a list"
        ),
    )
    parser.add_argument(
        "--entry-plan",
        dest="entry_plan_file",
        default=None,
        metavar="FILE",
        help="A JSON entry plan: entry_nodes and assumed outputs with their evidence",
    )
    parser.add_argument(
        "--from-state",
        dest="from_state",
        action="store_true",
        help="Let the pipeline's state probe decide every node from the artifacts",
    )


def wants_entry_plan(args: Namespace) -> bool:
    """Return whether any entry-plan option was given."""
    return bool(
        getattr(args, "entry_nodes", None)
        or getattr(args, "assume_outputs", None)
        or getattr(args, "entry_plan_file", None)
        or getattr(args, "from_state", False)
    )


def build_entry_plan(args: Namespace) -> dict | None:
    """Return the `entry_plan` object the options describe, or `None` when they give none.

    Raises:
        EntryPlanOptionError: an option is malformed or the plan file cannot be read.
    """
    plan: dict = {"entry_nodes": [], "assumed": {}}
    plan_file = getattr(args, "entry_plan_file", None)
    if plan_file:
        try:
            loaded = json.loads(Path(plan_file).read_text(encoding="utf-8"))
        except (OSError, ValueError) as error:
            raise EntryPlanOptionError(
                f"cannot read the entry plan {plan_file!r}: {error}"
            ) from error
        if not isinstance(loaded, dict):
            raise EntryPlanOptionError(f"the entry plan {plan_file!r} must be a JSON object")
        plan.update(loaded)
        plan.setdefault("entry_nodes", [])
        plan.setdefault("assumed", {})
    for node in getattr(args, "entry_nodes", None) or []:
        if node not in plan["entry_nodes"]:
            plan["entry_nodes"].append(node)
    for spec in getattr(args, "assume_outputs", None) or []:
        node, key, value = _parse_assumed_output(spec)
        entry = plan["assumed"].setdefault(node, {"outputs": {}})
        entry.setdefault("outputs", {})[key] = value
    given = bool(plan["entry_nodes"] or plan["assumed"] or plan_file)
    return plan if given else None


def _parse_assumed_output(spec: str) -> tuple[str, str, object]:
    """Split ``NODE.KEY=VALUE`` (a string) or ``NODE.KEY:=JSON`` (a typed value).

    A declared ``boolean``, ``number`` or ``list`` output cannot be supplied as a
    string, so the typed form is the only way to assume one from the command line.
    """
    target, separator, raw_value = spec.partition("=")
    typed = target.endswith(":")
    if typed:
        target = target[:-1]
    node, dot, key = target.rpartition(".")
    if not separator or not dot or not node or not key:
        raise EntryPlanOptionError(
            f"--assume-output {spec!r} must be NODE.KEY=VALUE or NODE.KEY:=JSON"
        )
    if not typed:
        return node, key, raw_value
    try:
        value = json.loads(raw_value)
    except json.JSONDecodeError as error:
        raise EntryPlanOptionError(
            f"--assume-output {spec!r}: the value after ':=' is not JSON ({error.msg})"
        ) from error
    return node, key, value


async def probe_request_timeout(client: RequestCapableClient) -> float:
    """Return how long to wait for a request that may run the probe.

    The server publishes the probe's time limit; the request waits that long plus a
    margin. The global request timeout is unchanged for every other request.
    """
    limit = FALLBACK_PROBE_TIMEOUT_SECONDS
    try:
        info = await client.request(
            {"type": "server.info"},
            expected_types=("server.info", "error"),
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        published = info.get("state_probe_timeout_seconds")
        if isinstance(published, (int, float)) and published > 0:
            limit = float(published)
    except (TimeoutError, OSError):
        pass
    return limit + REQUEST_MARGIN_SECONDS


def describe_entry_plan(response: dict, stdout: TextIO) -> None:
    """Print the probe's result and the plan: per node the origin, the outputs and the evidence."""
    plan = response.get("entry_plan")
    if not plan:
        return
    print("entry plan:", file=stdout)
    print(
        f"  starts at: {', '.join(plan.get('entry_nodes') or []) or '(the first node)'}",
        file=stdout,
    )
    for node, assumed in (plan.get("assumed") or {}).items():
        print(f"  assumed {node} (origin {assumed.get('origin', '')})", file=stdout)
        for key, value in (assumed.get("outputs") or {}).items():
            print(f"    output {key}: {value}", file=stdout)
        for item in assumed.get("evidence") or []:
            mark = "verified" if item.get("verified") else "unverified"
            print(f"    evidence {item.get('kind')}: {item.get('locator')} ({mark})", file=stdout)
    for difference in response.get("entry_plan_differences") or []:
        print(
            f"  difference at {difference.get('node_id')}: caller {difference.get('caller')}, "
            f"probe {difference.get('probe')}",
            file=stdout,
        )


def print_entry_plan_refusal(response: dict, stderr: TextIO) -> int:
    """Print a refusal that carries a probe result or plan nodes and return the exit code."""
    code = response.get("code", "")
    print(f"error[{code}]: {response.get('message', 'request failed')}", file=stderr)
    for field in ("nodes", "undecided"):
        if response.get(field):
            print(f"  {field}: {', '.join(response[field])}", file=stderr)
    for contradiction in response.get("contradictions") or []:
        print(f"  contradiction: {contradiction.get('statement', contradiction)}", file=stderr)
    for error in response.get("errors") or []:
        print(f"  {error.get('code')}: {error.get('message')}", file=stderr)
    return EXIT_INPUT
