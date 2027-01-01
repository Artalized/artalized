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

"""One-shot handler for ``artalized node-history`` (REQ-SERVER-039 AC-002).

``node-history <identity>`` pages through every execution of one node identity
(``<pack>:<pipeline>/<node_id>``) via the public ``node_history.list`` message;
``node-history show <node_run_id>`` prints one execution's detail via
``node_history.get``. ``--stats`` prints the aggregates of the same filtered set via
``node_history.analytics``; ``--compare HASH_A HASH_B`` prints two definitions side by side via
``node_history.compare`` (REQ-UI-112). ``--include-replays`` adds replay runs (REQ-PIPELINE-108) to the listing and aggregates, and
``--compare`` also lists the stored replay comparisons of the pair. ``--json`` prints the server message verbatim so the CLI
and add-ons consume the identical payload.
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
)
from artalized_cli.commands.analytics_format import (
    cell,
    compare_lines,
    format_table,
    stats_lines,
)
from artalized_cli.commands.replay import comparison_list_lines
from artalized_cli.config import Config
from artalized_cli.failure_class import failure_class_line
from artalized_cli.invocation_context import gather_invocation_context
from artalized_cli.project_scope import probe_workspace_root, resolve_project_id
from artalized_cli.run_attach import REQUEST_TIMEOUT_SECONDS

ClientFactory = Callable[[Config], RequestCapableClient]

SHOW_KEYWORD = "show"

# argparse destination -> server filter name
FILTER_ARGUMENTS: dict[str, str] = {
    "status": "status",
    "since": "started_after",
    "until": "started_before",
    "definition_hash": "definition_hash",
    "pack_revision": "pack_revision",
    "model": "served_model",
    "binding_profile": "binding_profile",
    "run": "run_id",
    "depth": "sub_run_depth",
    "min_duration": "min_duration_seconds",
    "max_duration": "max_duration_seconds",
    "min_tokens": "min_tokens",
    "max_tokens": "max_tokens",
    "include_replays": "include_replays",
}


def _default_client_factory(config: Config) -> RequestCapableClient:
    return ServerClient(url=config.server_url, session_token=config.session_token)


def build_filters(args: Namespace) -> dict:
    """Collect the filters the user actually supplied, keyed by server filter name."""
    return {
        server_name: getattr(args, argument)
        for argument, server_name in FILTER_ARGUMENTS.items()
        if getattr(args, argument, None) is not None
    }


def _list_lines(response: dict) -> list[str]:
    executions = response.get("executions", [])
    if not executions:
        return ["No executions recorded for this node."]
    # The full definition hash is printed because `--definition-hash` matches it exactly.
    header = (
        "node_run",
        "run",
        "status",
        "started",
        "duration_s",
        "attempt",
        "model",
        "tokens",
        "definition_hash",
    )
    rows = [
        (
            cell(entry.get("node_run_id")),
            cell(entry.get("run_id")),
            cell(entry.get("status")),
            cell(entry.get("start_timestamp")),
            cell(entry.get("duration_seconds")),
            cell(entry.get("attempt")),
            cell(entry.get("served_model")),
            cell(entry.get("total_tokens")),
            cell(entry.get("definition_hash")),
        )
        for entry in executions
    ]
    lines = format_table(header, rows)
    if response.get("next_cursor"):
        lines.append(f"next cursor: {response['next_cursor']}")
    return lines


def _detail_lines(response: dict) -> list[str]:
    lines = [
        f"node_run: {cell(response.get('node_run_id'))}",
        f"run: {cell(response.get('run_id'))}",
        f"identity: {cell(response.get('node_identity'))}",
        f"status: {cell(response.get('status'))}",
        f"definition_hash: {cell(response.get('definition_hash'))}",
        f"retries: {cell(response.get('retries'))}",
        f"watchdog_recoveries: {cell(response.get('watchdog_recoveries'))}",
    ]
    if response.get("failure_reason"):
        lines.append(f"failure_reason: {response['failure_reason']}")
    if response.get("failure_diagnostic"):
        lines.append(f"failure_diagnostic: {response['failure_diagnostic']}")
        class_line = failure_class_line(response["failure_diagnostic"])
        if class_line:
            lines.append(class_line)
    not_attempted = response.get("watchdog_not_attempted")
    if isinstance(not_attempted, dict) and not_attempted.get("summary"):
        lines.append(f"watchdog_not_attempted: {not_attempted['summary']}")
    if response.get("stall_terminated_at"):
        lines.append(f"stall_terminated_at: {response['stall_terminated_at']}")
    lines.append(f"inputs: {json.dumps(response.get('inputs'), sort_keys=True)}")
    lines.append(f"output: {cell(response.get('output'))}")
    turns = response.get("turns", [])
    if turns:
        header = ("turn", "kind", "source_or_tool", "input", "output", "cache_read", "cache_write")
        rows = [
            (
                cell(turn.get("turn_index")),
                cell(turn.get("turn_kind")),
                cell(turn.get("tool_name") or turn.get("prompt_source")),
                cell(turn.get("input_tokens")),
                cell(turn.get("output_tokens")),
                cell(turn.get("cache_read_tokens")),
                cell(turn.get("cache_write_tokens")),
            )
            for turn in turns
        ]
        lines.append("turns:")
        lines.extend(format_table(header, rows))
    return lines


def _compare_with_replays_lines(response: dict) -> list[str]:
    """The aggregate comparison, then the stored replay comparisons of the same hash pair."""
    return [
        *compare_lines(response),
        *comparison_list_lines(response.get("replay_comparisons") or []),
    ]


async def _query(
    client: RequestCapableClient,
    request: dict,
    response_type: str,
    render: Callable[[dict], list[str]],
    *,
    as_json: bool,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    response = await client.request(
        request,
        expected_types=(response_type, "error"),
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        code = response.get("code", "") or "request_failed"
        print(f"error[{code}]: {response.get('message', 'request failed')}", file=stderr)
        return EXIT_INPUT if code == "not_found" else EXIT_OTHER_SERVER
    if as_json:
        print(json.dumps(response, indent=2, sort_keys=True), file=stdout)
    else:
        for line in render(response):
            print(line, file=stdout)
    return EXIT_OK


def _build_request(
    args: Namespace, project_id: str
) -> tuple[dict, str, Callable[[dict], list[str]]] | None:
    """Translate the parsed positionals into (request, response type, renderer)."""
    targets = list(args.target)
    stats = getattr(args, "stats", False)
    compare = getattr(args, "compare", None)
    if targets[0] == SHOW_KEYWORD:
        if len(targets) != 2:
            return None
        request = {"type": "node_history.get", "project_id": project_id, "node_run_id": targets[1]}
        return request, "node_history_execution", _detail_lines
    if len(targets) != 1:
        return None
    if stats:
        request = {
            "type": "node_history.analytics",
            "project_id": project_id,
            "identity": targets[0],
            "filters": build_filters(args),
        }
        return request, "node_history_analytics", stats_lines
    if compare:
        filters = build_filters(args)
        request = {
            "type": "node_history.compare",
            "project_id": project_id,
            "identity": targets[0],
            "hash_a": compare[0],
            "hash_b": compare[1],
            "filters": filters,
        }
        if getattr(args, "min_sample", None) is not None:
            request["min_sample"] = args.min_sample
        return request, "node_history_comparison", _compare_with_replays_lines
    request = {
        "type": "node_history.list",
        "project_id": project_id,
        "identity": targets[0],
        "filters": build_filters(args),
    }
    if args.limit is not None:
        request["limit"] = args.limit
    if args.cursor:
        request["cursor"] = args.cursor
    return request, "node_history", _list_lines


def _usage_error(args: Namespace) -> str | None:
    """Describe a flag combination the verb does not accept, or ``None`` when valid."""
    stats = getattr(args, "stats", False)
    compare = getattr(args, "compare", None)
    if stats and compare:
        return "--stats and --compare cannot be combined"
    if (stats or compare) and args.target[0] == SHOW_KEYWORD:
        return "--stats and --compare apply to an identity, not to 'show'"
    if compare and getattr(args, "definition_hash", None) is not None:
        return "--definition-hash cannot be combined with --compare"
    return None


async def _orchestrate(
    args: Namespace,
    client: RequestCapableClient,
    workspace_root: Path,
    *,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    usage_error = _usage_error(args)
    if usage_error is not None:
        print(f"error[usage]: {usage_error}", file=stderr)
        return EXIT_INPUT

    await client.connect()
    if client.status != ConnectionStatus.CONNECTED:
        reason = client.error_message or "unable to reach server"
        print(f"error[connection_failed]: {reason}", file=stderr)
        await client.disconnect()
        return EXIT_RUNTIME

    try:
        repo_root = gather_invocation_context().get("repo_root")
        project_id = await resolve_project_id(client, workspace_root, repo_root)
        if project_id is None:
            print(
                "error[no_project]: the current workspace is not registered "
                "with the server, so node history cannot be queried",
                file=stderr,
            )
            return EXIT_INPUT
        built = _build_request(args, project_id)
        if built is None:
            print(
                "error[usage]: expected '<identity>' or 'show <node_run_id>'",
                file=stderr,
            )
            return EXIT_INPUT
        request, response_type, render = built
        return await _query(
            client,
            request,
            response_type,
            render,
            as_json=getattr(args, "json", False),
            stdout=stdout,
            stderr=stderr,
        )
    except NotConnectedError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_OTHER_SERVER
    except TimeoutError:
        print(
            f"error[server_timeout]: server did not answer within {REQUEST_TIMEOUT_SECONDS:.0f}s",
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
) -> int:
    """Synchronous entry point used by ``main()`` and tests."""
    if workspace_root is None:
        workspace_root = probe_workspace_root()

    client = (client_factory or _default_client_factory)(config)
    return asyncio.run(_orchestrate(args, client, workspace_root, stdout=stdout, stderr=stderr))
