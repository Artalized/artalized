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

"""One-shot handler for ``artalized lines`` (REQ-PLATFORM-059 AC-006).

Prints the lines of work of the current project with stage and state. It sends
the same public ``lines.list`` query an add-on uses, so the CLI never reads the
server's state database. ``--json`` prints the server message verbatim.

Ordering: lines waiting on a human first; then idle lines, longest idle first
(``idle_since`` ascending); then every other line by ``last_activity``, most
recent first. Ties are broken by ``line_id`` for determinism.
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
from artalized_cli.config import Config
from artalized_cli.invocation_context import gather_invocation_context
from artalized_cli.project_scope import probe_workspace_root, resolve_project_id
from artalized_cli.run_attach import REQUEST_TIMEOUT_SECONDS

_RESPONSE_TYPES: tuple[str, ...] = ("lines_list", "error")

EMPTY_MESSAGE = "No lines of work in this project."

ClientFactory = Callable[[Config], RequestCapableClient]


def _default_client_factory(config: Config) -> RequestCapableClient:
    return ServerClient(url=config.server_url, session_token=config.session_token)


def _descending(text: str) -> tuple[int, ...]:
    """Sort key fragment that reverses string order; empty sorts last."""
    return tuple(-ord(character) for character in text) + (1,)


def _order_key(line: dict) -> tuple:
    state = line.get("state")
    line_id = line.get("line_id", "")
    if state == "waiting_on_human":
        return (0, "", line_id)
    if state == "idle":
        return (1, line.get("idle_since") or "", line_id)
    return (2, _descending(line.get("last_activity") or ""), line_id)


def order_lines(lines: list[dict]) -> list[dict]:
    """Return the lines in display order (see module docstring)."""
    return sorted(lines, key=_order_key)


def _line_label(line: dict) -> str:
    key = line.get("key")
    if key:
        return str(key)
    return "run:" + str(line.get("line_id", "")).removeprefix("run:")[:8]


def _state_label(line: dict) -> str:
    state = str(line.get("state", "-"))
    if state == "idle" and line.get("idle_since"):
        return f"idle since {line['idle_since']}"
    return state


def _format_row(line: dict) -> str:
    return "  ".join(
        (
            _line_label(line),
            str(line.get("current_stage") or "-"),
            _state_label(line),
            str(len(line.get("runs") or [])),
            str(line.get("worktree") or "-"),
            str(line.get("last_activity") or "-"),
        )
    )


async def _list_lines(
    client: RequestCapableClient,
    project_id: str,
    *,
    as_json: bool,
    stdout: TextIO,
    stderr: TextIO,
) -> int:
    response = await client.request(
        {"type": "lines.list", "project_id": project_id},
        expected_types=_RESPONSE_TYPES,
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        code = response.get("code", "") or "lines_failed"
        print(f"error[{code}]: {response.get('message', 'request failed')}", file=stderr)
        return EXIT_RUNTIME

    if as_json:
        print(json.dumps(response, indent=2, sort_keys=True), file=stdout)
    elif not response.get("lines"):
        print(EMPTY_MESSAGE, file=stdout)
    else:
        for line in order_lines(response["lines"]):
            print(_format_row(line), file=stdout)
    return EXIT_OK


async def _orchestrate(
    args: Namespace,
    client: RequestCapableClient,
    workspace_root: Path,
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
        repo_root = gather_invocation_context().get("repo_root")
        project_id = await resolve_project_id(client, workspace_root, repo_root)
        if project_id is None:
            print(
                "error[no_project]: the current workspace is not registered "
                "with the server, so lines of work cannot be listed",
                file=stderr,
            )
            return EXIT_INPUT
        return await _list_lines(
            client,
            project_id,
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
