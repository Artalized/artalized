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

"""One-shot handler for ``artalized pipeline-audit`` (REQ-PIPELINE-151).

``pipeline-audit <pipeline>`` resolves the pipeline with the same three-tier resolver
``artalized run`` uses, then prints the audit from the public ``pipeline_audit.get`` message:
the audited runs, the ranked suspects, the findings with the node runs they cite and a per-node
trend table. ``--json`` prints the server message verbatim.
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
)
from artalized_cli.commands import (
    EXIT_INPUT,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
)
from artalized_cli.commands.analytics_format import cell, format_table, number, percent
from artalized_cli.commands.audit_request import default_client_factory, resolve_pipeline_id
from artalized_cli.config import Config
from artalized_cli.invocation_context import gather_invocation_context
from artalized_cli.project_config import ProjectConfig, ProjectConfigError, load_project_config
from artalized_cli.project_scope import (
    default_workspace_root,
    resolve_project_id,
    resolve_server_project,
)
from artalized_cli.run_attach import REQUEST_TIMEOUT_SECONDS

ClientFactory = Callable[[Config], RequestCapableClient]
ProjectConfigLoader = Callable[[], ProjectConfig]

DEFAULT_LAST_RUNS = 20

NODE_HEADER = (
    "node_identity",
    "depth",
    "executions",
    "failure_rate",
    "retry_rate",
    "watchdog_rate",
    "skip_rate",
    "cost_mean",
    "tokens_mean",
    "p95_s",
    "shift",
    "note",
)
SUSPECT_HEADER = ("rank", "category", "kind", "node_identity", "cost", "node_runs")


def _skip_rate(aggregates: dict) -> object:
    executions = aggregates.get("execution_count")
    skipped = (aggregates.get("status_counts") or {}).get("skipped")
    if not executions or skipped is None:
        return None
    return skipped / executions


def _node_row(node: dict) -> tuple[str, ...]:
    aggregates = node.get("aggregates") or {}
    shifts = (node.get("trend") or {}).get("shifts") or []
    return (
        cell(node.get("node_identity")),
        cell(node.get("sub_run_depth")),
        cell(aggregates.get("execution_count")),
        percent(aggregates.get("failure_rate")),
        percent(aggregates.get("retry_rate")),
        percent(aggregates.get("watchdog_recovery_rate")),
        percent(_skip_rate(aggregates)),
        number((aggregates.get("cost") or {}).get("mean")),
        number(((aggregates.get("tokens") or {}).get("total") or {}).get("mean")),
        number((aggregates.get("duration_seconds") or {}).get("p95")),
        "shift" if shifts else "-",
        "too_few_runs" if node.get("too_few_runs") else "-",
    )


def _suspect_lines(suspects: list[dict]) -> list[str]:
    rows = [
        (
            cell(suspect.get("rank")),
            cell(suspect.get("category")),
            cell(suspect.get("kind")),
            cell(suspect.get("node_identity")),
            number(suspect.get("total_cost")),
            ",".join(suspect.get("node_run_ids") or []) or "-",
        )
        for suspect in suspects
    ]
    return ["Suspects:", *format_table(SUSPECT_HEADER, rows)]


def _finding_lines(findings: list[dict]) -> list[str]:
    lines = ["Findings:"]
    for finding in findings:
        lines.append(
            f"- [{cell(finding.get('category'))}] {cell(finding.get('kind'))} "
            f"{cell(finding.get('node_identity'))}: {cell(finding.get('summary'))}"
        )
        lines.append(f"    node runs: {', '.join(finding.get('node_run_ids') or []) or '-'}")
        lines.append(f"    runs: {', '.join(finding.get('run_ids') or []) or '-'}")
    return lines


def _audit_lines(response: dict) -> list[str]:
    runs = response.get("runs") or []
    lines = [f"Audited {len(runs)} runs of this pipeline."]
    suspects = response.get("suspects") or []
    findings = response.get("findings") or []
    if suspects or findings:
        lines.extend(["", *_suspect_lines(suspects), "", *_finding_lines(findings)])
    else:
        lines.append("No findings.")
    nodes = response.get("nodes") or []
    lines.append("")
    if nodes:
        lines.extend(format_table(NODE_HEADER, [_node_row(node) for node in nodes]))
    else:
        lines.append("No node executions recorded for this pipeline.")
    return lines


def _audit_request(args: Namespace, project_id: str, pipeline_id: str) -> dict:
    request: dict = {
        "type": "pipeline_audit.get",
        "project_id": project_id,
        "pipeline_id": pipeline_id,
    }
    since = getattr(args, "since", None)
    until = getattr(args, "until", None)
    last = getattr(args, "last", None)
    if last is None and since is None and until is None:
        last = DEFAULT_LAST_RUNS
    if last is not None:
        request["last_runs"] = last
    if since is not None:
        request["started_after"] = since
    if until is not None:
        request["started_before"] = until
    return request


async def _audit(
    args: Namespace,
    client: RequestCapableClient,
    project_config: ProjectConfig,
    local_root: Path | None,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    repo_root = gather_invocation_context().get("repo_root")
    resolved = await resolve_server_project(client, local_root, Path.cwd(), repo_root)
    if resolved is None:
        print(f"error[no_project]: no Artalized project at {Path.cwd()}", file=stderr)
        return EXIT_INPUT
    workspace_root = resolved.workspace_root
    if resolved.source == "registration":
        try:
            project_config = load_project_config(registered=resolved)
        except ProjectConfigError as exc:
            print(f"error[{exc.code}]: {exc}", file=stderr)
            return EXIT_INPUT
    aliases = project_config.effective_aliases
    project_id = await resolve_project_id(client, workspace_root, repo_root)
    if project_id is None:
        print(
            "error[no_project]: the current workspace is not registered "
            "with the server, so the pipeline cannot be audited",
            file=stderr,
        )
        return EXIT_INPUT
    pipeline_id = await resolve_pipeline_id(client, args, aliases, workspace_root, stderr)
    if pipeline_id is None:
        return EXIT_INPUT

    response = await client.request(
        _audit_request(args, project_id, pipeline_id),
        expected_types=("pipeline_audit", "error"),
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        code = response.get("code", "") or "request_failed"
        print(f"error[{code}]: {response.get('message', 'request failed')}", file=stderr)
        return EXIT_INPUT if code == "not_found" else EXIT_OTHER_SERVER
    if getattr(args, "json", False):
        print(json.dumps(response, indent=2, sort_keys=True), file=stdout)
    else:
        for line in _audit_lines(response):
            print(line, file=stdout)
    return EXIT_OK


async def _orchestrate(
    args: Namespace,
    client: RequestCapableClient,
    project_config: ProjectConfig,
    local_root: Path | None,
    *,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    await client.connect()
    if client.status != ConnectionStatus.CONNECTED:
        reason = client.error_message or "unable to reach server"
        print(f"error[connection_failed]: {reason}", file=stderr)
        await client.disconnect()
        return EXIT_RUNTIME

    try:
        return await _audit(args, client, project_config, local_root, stdout, stderr)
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
    project_config_loader: ProjectConfigLoader | None = None,
    workspace_root: Path | None = None,
    stdout: TextIO = sys.stdout,
    stderr: TextIO = sys.stderr,
) -> int:
    """Synchronous entry point used by ``main()`` and tests."""
    try:
        project_config = (project_config_loader or load_project_config)()
    except ProjectConfigError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_INPUT

    local_root = workspace_root or default_workspace_root()
    client = (client_factory or default_client_factory)(config)
    return asyncio.run(
        _orchestrate(
            args,
            client,
            project_config,
            local_root,
            stdout=stdout,
            stderr=stderr,
        )
    )
