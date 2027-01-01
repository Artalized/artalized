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

"""One-shot subcommand handlers for ``artalized allowlist add|remove|list``.

The handlers wrap ``ServerClient.request`` with the shared request builders
in ``artalized_cli.allowlist`` so the wire format is owned by one place
(AC-005). The orchestrator owns the connection lifecycle (connect, request,
disconnect) and converts server-rejection envelopes into the documented
exit-code convention.
"""

import asyncio
import json
import sys
from argparse import Namespace
from collections.abc import Callable
from typing import Protocol

from artalized_cli.allowlist import (
    ADD_RESPONSE_TYPES,
    LIST_RESPONSE_TYPES,
    REMOVE_RESPONSE_TYPES,
    SET_ACCESS_RESPONSE_TYPES,
    AllowlistEntry,
    build_add_request,
    build_list_request,
    build_remove_request,
    build_set_access_request,
    format_error_envelope,
    parse_list_response,
)
from artalized_cli.client import ConnectionStatus, ServerClient
from artalized_cli.commands import (
    EXIT_INPUT,
    EXIT_NOT_AUTHORIZED,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
)
from artalized_cli.config import Config

_NOT_AUTHORIZED_CODE: str = "not_authorized"

# Default per-request timeout for one-shot subcommands. Smaller than
# ServerClient's transport default (10s) so admins are not left waiting on a
# hung handshake when the server is unreachable; large enough that a healthy
# localhost server resolves comfortably inside the window.
_REQUEST_TIMEOUT_SECONDS: float = 5.0


class _RequestCapableClient(Protocol):
    """Subset of ``ServerClient`` the handlers depend on.

    Tests inject a ``FakeServerClient`` that satisfies this Protocol; the
    real subcommand orchestrator passes a live ``ServerClient`` instance.
    """

    @property
    def status(self) -> ConnectionStatus: ...

    @property
    def error_message(self) -> str | None: ...

    async def connect(self, timeout: float = ...) -> None: ...

    async def disconnect(self) -> None: ...

    async def request(
        self,
        message: dict,
        expected_types: list[str] | tuple[str, ...],
        timeout: float | None = ...,
    ) -> dict: ...


ClientFactory = Callable[[Config], _RequestCapableClient]


def _server_error_exit_code(error_msg: dict) -> int:
    if error_msg.get("code") == _NOT_AUTHORIZED_CODE:
        return EXIT_NOT_AUTHORIZED
    return EXIT_OTHER_SERVER


def _format_table(entries: list[AllowlistEntry], project_id: str) -> str:
    if not entries:
        return f"no participants configured for project {project_id}"

    headers = ("email", "subject", "access", "added_at")
    rows = [(entry.email, entry.subject or "", entry.access, entry.added_at) for entry in entries]
    widths = [
        max(len(headers[col]), *(len(row[col]) for row in rows)) for col in range(len(headers))
    ]

    def _format_row(values: tuple[str, ...]) -> str:
        return "  ".join(value.ljust(widths[col]) for col, value in enumerate(values))

    separator = "  ".join("-" * width for width in widths)
    body = [_format_row(headers), separator]
    body.extend(_format_row(row) for row in rows)
    return "\n".join(body)


def _format_json(entries: list[AllowlistEntry]) -> str:
    return json.dumps(
        [
            {
                "email": entry.email,
                "subject": entry.subject,
                "access": entry.access,
                "added_at": entry.added_at,
            }
            for entry in entries
        ]
    )


async def cmd_add(
    client: _RequestCapableClient,
    project_id: str,
    email: str,
    *,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``allowlist_add`` and surface the response."""
    response = await client.request(
        build_add_request(project_id, email),
        expected_types=ADD_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    print(f"added {email} to project {project_id}", file=stdout)
    return EXIT_OK


async def cmd_remove(
    client: _RequestCapableClient,
    project_id: str,
    email: str,
    *,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``allowlist_remove`` and surface the response."""
    response = await client.request(
        build_remove_request(project_id, email),
        expected_types=REMOVE_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    print(f"removed {email} from project {project_id}", file=stdout)
    if response.get("opened_to_all"):
        print(
            "warning: nobody is left on this project's list, so every account that may sign in "
            "sees the project now. `artalized people list` shows them; to keep the project to "
            "yourself, add your own address to its list.",
            file=stderr,
        )
    return EXIT_OK


async def cmd_list(
    client: _RequestCapableClient,
    project_id: str,
    *,
    as_json: bool = False,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``list_allowlist`` and render the response (table or JSON)."""
    response = await client.request(
        build_list_request(project_id),
        expected_types=LIST_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    entries = parse_list_response(response)
    if as_json:
        print(_format_json(entries), file=stdout)
    else:
        print(_format_table(entries, project_id), file=stdout)
    return EXIT_OK


async def cmd_set_access(
    client: _RequestCapableClient,
    project_id: str,
    email: str,
    access: str,
    *,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``allowlist_set_access`` and surface the response."""
    response = await client.request(
        build_set_access_request(project_id, email, access),
        expected_types=SET_ACCESS_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    print(
        f"set {email} to {access} on project {project_id}",
        file=stdout,
    )
    return EXIT_OK


async def _orchestrate(
    args: Namespace,
    client: _RequestCapableClient,
    *,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Connect, dispatch to the action handler, disconnect.

    The ``--project`` validation belongs here rather than in argparse so the
    rejection emerges in the same ``error[<code>]: <message>`` envelope as
    server-side rejections (AC-004 / AC-005). Argparse handles syntactic
    issues (unknown subcommand, missing email positional) on its own;
    ``--project`` is left optional at the parser level so this layer can
    own the wording.
    """
    project_id: str | None = getattr(args, "project", None)
    if not project_id:
        print(
            "error[missing_project]: specify --project <id>",
            file=stderr,
        )
        return EXIT_INPUT

    await client.connect()
    if client.status != ConnectionStatus.CONNECTED:
        reason = client.error_message or "unable to reach server"
        print(f"error[connection_failed]: {reason}", file=stderr)
        await client.disconnect()
        return EXIT_RUNTIME

    try:
        action = args.action
        if action == "add":
            return await cmd_add(client, project_id, args.email, stdout=stdout, stderr=stderr)
        if action == "remove":
            return await cmd_remove(client, project_id, args.email, stdout=stdout, stderr=stderr)
        if action == "list":
            return await cmd_list(
                client,
                project_id,
                as_json=bool(getattr(args, "json", False)),
                stdout=stdout,
                stderr=stderr,
            )
        if action == "set-access":
            return await cmd_set_access(
                client,
                project_id,
                args.email,
                args.access,
                stdout=stdout,
                stderr=stderr,
            )
        # argparse's ``required=True`` on the action subparsers prevents
        # this branch in normal CLI invocation. Surfaced as a runtime error
        # in case a caller bypasses argparse and passes an unrecognised
        # action string directly.
        print(f"error[invalid_args]: unknown allowlist action: {action!r}", file=stderr)
        return EXIT_INPUT
    finally:
        await client.disconnect()


def _default_client_factory(config: Config) -> _RequestCapableClient:
    return ServerClient(url=config.server_url, session_token=config.session_token)


def run(
    args: Namespace,
    config: Config,
    *,
    client_factory: ClientFactory | None = None,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Synchronous entry point used by ``main()`` and tests.

    The ``client_factory`` indirection lets tests substitute a
    ``FakeServerClient`` without monkey-patching ``ServerClient``.
    """
    factory = client_factory or _default_client_factory
    client = factory(config)
    return asyncio.run(_orchestrate(args, client, stdout=stdout, stderr=stderr))
