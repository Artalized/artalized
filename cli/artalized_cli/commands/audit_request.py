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

"""What the audit verbs share: the project and pipeline lookup, the session and the approval."""

import asyncio
import sys
from argparse import Namespace
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import TextIO

from artalized_cli.client import (
    ConnectionStatus,
    NotConnectedError,
    RequestCapableClient,
    ServerClient,
)
from artalized_cli.commands import EXIT_INPUT, EXIT_OTHER_SERVER, EXIT_RUNTIME
from artalized_cli.commands.analytics_format import cell
from artalized_cli.config import Config
from artalized_cli.invocation_context import gather_invocation_context
from artalized_cli.pipeline_reference import PipelineReferenceError, resolve_pipeline
from artalized_cli.project_config import ProjectConfig, ProjectConfigError, load_project_config
from artalized_cli.project_scope import (
    default_workspace_root,
    owning_workspace,
    project_pipelines,
    resolve_project_id,
    resolve_server_project,
)
from artalized_cli.run_attach import REQUEST_TIMEOUT_SECONDS

ClientFactory = Callable[[Config], RequestCapableClient]
ProjectConfigLoader = Callable[[], ProjectConfig]

INPUT_ERROR_CODES = ("not_found", "invalid_request")


def default_client_factory(config: Config) -> RequestCapableClient:
    """The client of the configured server."""
    return ServerClient(url=config.server_url, session_token=config.session_token)


async def resolve_pipeline_id(
    client: RequestCapableClient,
    args: Namespace,
    aliases: dict[str, str],
    workspace_root: Path,
    stderr: TextIO,
) -> str | None:
    """Resolve the typed pipeline name to an id; print the error and return ``None`` on failure."""
    list_response = await client.request(
        {"type": "list_pipelines"},
        expected_types=("pipelines_list", "error"),
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    if list_response.get("type") == "error":
        message = list_response.get("message", "failed to list pipelines")
        print(f"error[list_failed]: {message}", file=stderr)
        return None
    all_pipelines = list_response.get("pipelines", [])
    repo_root = gather_invocation_context().get("repo_root")
    owner = owning_workspace(
        [pipeline.get("workspace_path", "") for pipeline in all_pipelines],
        workspace_root,
        repo_root,
    )
    pipelines = project_pipelines(all_pipelines, owner)
    try:
        resolved = resolve_pipeline(args.pipeline, pipelines, aliases)
    except PipelineReferenceError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return None
    if resolved is None:
        print(
            f"error[pipeline_not_found]: pipeline {aliases.get(args.pipeline, args.pipeline)!r} "
            "is not registered in this project",
            file=stderr,
        )
        return None
    return resolved.pipeline_id


def _stdin_line() -> str:
    return sys.stdin.readline()


def _stdin_is_terminal() -> bool:
    return sys.stdin.isatty()


def approved_cap(record: dict) -> int | None:
    """The cap in force: the approved one once there is one, else the proposed estimate."""
    approved = record.get("approved_cap_tokens")
    return approved if approved is not None else record.get("cap_tokens")


def cap_line(record: dict) -> str:
    note = "the estimate; lower it with approve --cap"
    if record.get("approved_cap_tokens") is not None:
        note = f"approved; the estimate was {cell(record.get('cap_tokens'))}"
    return f"Spending cap: {cell(approved_cap(record))} tokens ({note})"


def with_approval_options(args: Namespace, request: dict) -> dict:
    """The approve ``request`` with the ``--drop`` and ``--cap`` the person gave."""
    options: dict = {}
    if getattr(args, "drop", None):
        options["drop"] = list(args.drop)
    if getattr(args, "cap", None) is not None:
        options["cap_tokens"] = args.cap
    return {**request, **options}


class AuditSession:
    """The connected client with the output streams and the interactive seams of one command."""

    def __init__(
        self,
        client: RequestCapableClient,
        stdout: TextIO,
        stderr: TextIO,
        is_interactive: Callable[[], bool],
        confirm_reader: Callable[[], str],
    ) -> None:
        self.client = client
        self.stdout = stdout
        self.stderr = stderr
        self.is_interactive = is_interactive
        self.confirm_reader = confirm_reader
        self.failure_code = ""

    async def call(self, request: dict, expected_type: str) -> dict | None:
        """Send a request; print the error and return ``None`` when the server refuses it."""
        response = await self.client.request(
            request, expected_types=(expected_type, "error"), timeout=REQUEST_TIMEOUT_SECONDS
        )
        if response.get("type") == "error":
            code = response.get("code", "") or "request_failed"
            print(f"error[{code}]: {response.get('message', 'request failed')}", file=self.stderr)
            self.failure_code = code
            return None
        return response

    def exit_code_for_failure(self) -> int:
        return EXIT_INPUT if self.failure_code in INPUT_ERROR_CODES else EXIT_OTHER_SERVER

    def print_lines(self, lines: Iterable[str]) -> None:
        for line in lines:
            print(line, file=self.stdout)

    def confirm_plan(self, approve_command: str) -> bool:
        """Whether a person says yes to the printed plan; outside a terminal nobody is asked."""
        if not self.is_interactive():
            print(f"\nNothing was approved. Approve with: {approve_command}", file=self.stdout)
            return False
        print("\nApprove this plan and spend up to the cap? [y/N]: ", file=self.stdout, end="")
        self.stdout.flush()
        confirmed = self.confirm_reader().strip().lower() in ("y", "yes")
        if not confirmed:
            print("Not approved.", file=self.stdout)
        return confirmed


@dataclass(frozen=True)
class AuditProject:
    """The server project of the current workspace, with its configuration."""

    project_id: str
    config: ProjectConfig
    workspace_root: Path


async def _resolve_project(
    client: RequestCapableClient,
    project_config: ProjectConfig,
    local_root: Path | None,
    stderr: TextIO,
) -> AuditProject | None:
    """Find the project the command runs in; print the error and return ``None`` on failure."""
    repo_root = gather_invocation_context().get("repo_root")
    resolved = await resolve_server_project(client, local_root, Path.cwd(), repo_root)
    if resolved is None:
        print(f"error[no_project]: no Artalized project at {Path.cwd()}", file=stderr)
        return None
    if resolved.source == "registration":
        try:
            project_config = load_project_config(registered=resolved)
        except ProjectConfigError as exc:
            print(f"error[{exc.code}]: {exc}", file=stderr)
            return None
    project_id = await resolve_project_id(client, resolved.workspace_root, repo_root)
    if project_id is None:
        print(
            "error[no_project]: the current workspace is not registered with the server",
            file=stderr,
        )
        return None
    return AuditProject(project_id, project_config, resolved.workspace_root)


AuditAction = Callable[[AuditSession, AuditProject], Awaitable[int]]


async def _orchestrate(
    action: AuditAction,
    session: AuditSession,
    project_config: ProjectConfig,
    local_root: Path | None,
) -> int:
    client = session.client
    await client.connect()
    if client.status != ConnectionStatus.CONNECTED:
        reason = client.error_message or "unable to reach server"
        print(f"error[connection_failed]: {reason}", file=session.stderr)
        await client.disconnect()
        return EXIT_RUNTIME
    try:
        project = await _resolve_project(client, project_config, local_root, session.stderr)
        return EXIT_INPUT if project is None else await action(session, project)
    except NotConnectedError as exc:
        print(f"error[{exc.code}]: {exc}", file=session.stderr)
        return EXIT_OTHER_SERVER
    except TimeoutError:
        print(
            f"error[server_timeout]: server did not answer within {REQUEST_TIMEOUT_SECONDS:.0f}s",
            file=session.stderr,
        )
        return EXIT_OTHER_SERVER
    finally:
        await client.disconnect()


def run_audit_command(
    action: AuditAction,
    config: Config,
    *,
    client_factory: ClientFactory | None = None,
    project_config_loader: ProjectConfigLoader | None = None,
    workspace_root: Path | None = None,
    is_interactive: Callable[[], bool] | None = None,
    confirm_reader: Callable[[], str] | None = None,
    stdout: TextIO = sys.stdout,
    stderr: TextIO = sys.stderr,
) -> int:
    """Connect, find the project of the workspace and run ``action``; return its exit code."""
    try:
        project_config = (project_config_loader or load_project_config)()
    except ProjectConfigError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_INPUT

    local_root = workspace_root or default_workspace_root()
    session = AuditSession(
        (client_factory or default_client_factory)(config),
        stdout,
        stderr,
        is_interactive or _stdin_is_terminal,
        confirm_reader or _stdin_line,
    )
    return asyncio.run(_orchestrate(action, session, project_config, local_root))
