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

"""One-shot handlers for ``artalized project add``, ``project root`` and ``project list``.

``add [<path>]`` (REQ-CLI-029 AC-001) registers the git repository containing ``path``
(default: the current directory) with the server through the shared registration helper.
The server deploys into an external config root under ``~/.artalized/projects/``, so the
repository is not written. No pack is installed (D-6); the ``ai`` first-use flow
installs the pack its target pipeline needs.

``root [<path>]`` (REQ-CLI-034) prints the config root of the registered project that
contains ``path``. It only reads, and its output and error codes are a public contract
(doc/configuration.md).

``list`` prints the name, id and workspace of every project the server lists for the caller.
It needs no git repository and shares its error codes with ``root``.

``pipelines [<path>]`` lists the registrations of the project that contains ``path`` as the
server reports them, so a caller reads whether a registration can run (``registration``)
apart from the state of its last run (``status``) without the state database.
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
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_OTHER_SERVER, EXIT_RUNTIME
from artalized_cli.commands.analytics_format import format_table
from artalized_cli.config import Config
from artalized_cli.project_registration import (
    REGISTRATION_TIMEOUT_SECONDS,
    ProjectRegistrationError,
    register_project,
    resolve_git_toplevel,
)
from artalized_cli.project_scope import list_server_projects, locate_registered_project

ClientFactory = Callable[[Config], RequestCapableClient]


def _default_client_factory(config: Config) -> RequestCapableClient:
    return ServerClient(url=config.server_url, session_token=config.session_token)


async def _orchestrate(
    toplevel: Path,
    client: RequestCapableClient,
    *,
    home: Path | None,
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
        reply = await register_project(client, toplevel, packs=[], home=home)
    except ProjectRegistrationError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_OTHER_SERVER
    except NotConnectedError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_OTHER_SERVER
    except TimeoutError:
        print(
            f"error[server_timeout]: server did not answer within "
            f"{REGISTRATION_TIMEOUT_SECONDS:.0f}s",
            file=stderr,
        )
        return EXIT_OTHER_SERVER
    finally:
        await client.disconnect()

    print(f"Registered project: {reply.get('name', toplevel.name)}", file=stdout)
    print(f"Workspace: {reply.get('workspace_path', toplevel)}", file=stdout)
    print(f"Config root: {reply.get('config_root', '')}", file=stdout)
    return EXIT_OK


async def _fetch_projects(
    client: RequestCapableClient, *, stderr: TextIO
) -> tuple[int, list[dict]]:
    """Fetch the server's project list over a connection of its own.

    Returns the exit code and the records. A failure is reported on ``stderr`` and
    gives a non-zero code with no records.
    """
    await client.connect()
    if client.status != ConnectionStatus.CONNECTED:
        reason = client.error_message or "unable to reach server"
        print(f"error[connection_failed]: {reason}", file=stderr)
        await client.disconnect()
        return EXIT_RUNTIME, []

    try:
        projects = await list_server_projects(client)
    except NotConnectedError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_OTHER_SERVER, []
    except TimeoutError:
        print("error[server_timeout]: server did not answer the project list", file=stderr)
        return EXIT_OTHER_SERVER, []
    finally:
        await client.disconnect()

    if projects is None:
        print("error[list_failed]: the server refused the project list", file=stderr)
        return EXIT_OTHER_SERVER, []
    return EXIT_OK, projects


async def _print_root(
    toplevel: Path,
    client: RequestCapableClient,
    *,
    as_json: bool,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    exit_code, projects = await _fetch_projects(client, stderr=stderr)
    if exit_code != EXIT_OK:
        return exit_code
    located = locate_registered_project(projects, toplevel)
    if located is None:
        print(
            f"error[no_project]: no registered Artalized project contains {toplevel}; "
            "register it with `artalized project add`",
            file=stderr,
        )
        return EXIT_INPUT
    workspace, resolved = located
    if as_json:
        document = {
            "config_root": str(resolved.config_root),
            "workspace": workspace,
            "source": resolved.source,
        }
        print(json.dumps(document), file=stdout)
    else:
        print(resolved.config_root, file=stdout)
    return EXIT_OK


_PIPELINE_KEYS = ("name", "pipeline_config", "status", "registration")


async def _request_pipelines(
    client: RequestCapableClient, project_id: str, *, stderr: TextIO
) -> tuple[int, list[dict]]:
    """Ask the connected server for one project's pipelines, reporting a refusal by its code."""
    response = await client.request(
        {"type": "list_pipelines", "project_id": project_id},
        expected_types=("pipelines_list", "error"),
        timeout=REGISTRATION_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        code = response.get("code", "list_failed")
        print(
            f"error[{code}]: {response.get('message', 'the server refused the listing')}",
            file=stderr,
        )
        return EXIT_OTHER_SERVER, []
    return EXIT_OK, response.get("pipelines", [])


def _format_pipelines_table(pipelines: list[dict]) -> str:
    if not pipelines:
        return "no pipelines registered"
    header = ("name", "status", "registration", "message")
    rows = [
        (
            str(entry.get("name", "")),
            str(entry.get("status", "")),
            str((entry.get("registration") or {}).get("state", "")),
            str((entry.get("registration") or {}).get("message") or ""),
        )
        for entry in pipelines
    ]
    separator = tuple("-" * max(map(len, column)) for column in zip(header, *rows, strict=True))
    return "\n".join(format_table(header, [separator, *rows]))


async def _print_pipelines(
    toplevel: Path,
    client: RequestCapableClient,
    *,
    as_json: bool,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    exit_code, projects = await _fetch_projects(client, stderr=stderr)
    if exit_code != EXIT_OK:
        return exit_code
    located = locate_registered_project(projects, toplevel)
    if located is None:
        print(
            f"error[no_project]: no registered Artalized project contains {toplevel}; "
            "register it with `artalized project add`",
            file=stderr,
        )
        return EXIT_INPUT
    workspace, _resolved = located
    project_id = next(p["id"] for p in projects if p.get("workspace_path") == workspace)
    await client.connect()
    try:
        exit_code, pipelines = await _request_pipelines(client, project_id, stderr=stderr)
    except NotConnectedError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return EXIT_OTHER_SERVER
    except TimeoutError:
        print("error[server_timeout]: server did not answer the pipeline list", file=stderr)
        return EXIT_OTHER_SERVER
    finally:
        await client.disconnect()
    if exit_code == EXIT_OK:
        if as_json:
            entries = [{key: entry.get(key) for key in _PIPELINE_KEYS} for entry in pipelines]
            print(json.dumps(entries), file=stdout)
        else:
            print(_format_pipelines_table(pipelines), file=stdout)
    return exit_code


def _format_table(projects: list[dict[str, str]]) -> str:
    if not projects:
        return "no projects registered"

    header = ("name", "id", "workspace")
    rows = [tuple(project[key] for key in header) for project in projects]
    separator = tuple("-" * max(map(len, column)) for column in zip(header, *rows, strict=True))
    return "\n".join(format_table(header, [separator, *rows]))


async def _print_list(
    client: RequestCapableClient, *, as_json: bool, stdout: TextIO, stderr: TextIO
) -> int:
    exit_code, records = await _fetch_projects(client, stderr=stderr)
    if exit_code != EXIT_OK:
        return exit_code
    projects = [
        {"id": record["id"], "name": record["name"], "workspace": record["workspace_path"]}
        for record in records
    ]
    print(json.dumps(projects) if as_json else _format_table(projects), file=stdout)
    return EXIT_OK


def _resolve_toplevel(args: Namespace, stderr: TextIO) -> Path | None:
    """Resolve the ``path`` argument to its git toplevel, reporting why it cannot."""
    try:
        return resolve_git_toplevel(Path(getattr(args, "path", ".")))
    except ProjectRegistrationError as exc:
        print(f"error[{exc.code}]: {exc}", file=stderr)
        return None


def report_without_endpoint(args: Namespace, reason: str, *, stderr: TextIO) -> int:
    """Fail ``project root`` or ``project list`` when no server endpoint resolved.

    Both report the server as unreachable. For ``root``, a path outside a git repository
    is still reported as such first.
    """
    if args.project_action in {"root", "pipelines"} and _resolve_toplevel(args, stderr) is None:
        return EXIT_INPUT
    print(f"error[connection_failed]: {reason}", file=stderr)
    return EXIT_RUNTIME


def run(
    args: Namespace,
    config: Config,
    *,
    client_factory: ClientFactory | None = None,
    home: Path | None = None,
    stdout: TextIO = sys.stdout,
    stderr: TextIO = sys.stderr,
) -> int:
    """Synchronous entry point used by ``main()`` and tests.

    The path is resolved to its git toplevel before any connection is made, so a
    non-repository fails fast without touching the server. ``list`` takes no path and
    runs from any directory.
    """
    if args.project_action == "list":
        client = (client_factory or _default_client_factory)(config)
        return asyncio.run(_print_list(client, as_json=args.json, stdout=stdout, stderr=stderr))

    toplevel = _resolve_toplevel(args, stderr)
    if toplevel is None:
        return EXIT_INPUT

    client = (client_factory or _default_client_factory)(config)
    if args.project_action == "root":
        command = _print_root(toplevel, client, as_json=args.json, stdout=stdout, stderr=stderr)
    elif args.project_action == "pipelines":
        command = _print_pipelines(
            toplevel, client, as_json=args.json, stdout=stdout, stderr=stderr
        )
    else:
        command = _orchestrate(toplevel, client, home=home, stdout=stdout, stderr=stderr)
    return asyncio.run(command)
