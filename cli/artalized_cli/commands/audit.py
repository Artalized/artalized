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

"""One-shot subcommand handlers for ``artalized audit list`` and ``artalized audit show``.

Both actions route through the shared builders in ``artalized_cli.config_audit``
so the wire format is owned by one place (AC-006). Every audit command
is read-only — it only sends ``audit_list`` / ``audit_show`` and never a
mutation (AC-004). ``list`` is a point-in-time query with an optional ``--since``
backfill bound and an optional ``--type`` event-type filter (AC-005a); there is no live tail (OQ-001).
"""

import asyncio
import sys
from argparse import Namespace
from collections.abc import Callable
from typing import Protocol

from artalized_cli.allowlist import format_error_envelope
from artalized_cli.client import ConnectionStatus, ServerClient
from artalized_cli.commands import (
    EXIT_NOT_AUTHORIZED,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
)
from artalized_cli.config import Config
from artalized_cli.config_audit import (
    AUDIT_LIST_RESPONSE_TYPES,
    AUDIT_SHOW_RESPONSE_TYPES,
    build_audit_list_request,
    build_audit_show_request,
    format_audit_event_json,
    format_audit_event_text,
    format_audit_list_json,
    format_audit_table,
    format_audit_truncation_notice,
    parse_audit_event,
    parse_audit_page,
)

_NOT_AUTHORIZED_CODE: str = "not_authorized"
_REQUEST_TIMEOUT_SECONDS: float = 5.0


class _RequestCapableClient(Protocol):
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


async def cmd_list(
    client: _RequestCapableClient,
    *,
    since: str | None = None,
    event_type: str | None = None,
    as_json: bool = False,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``audit_list`` and render the response (table or JSON)."""
    response = await client.request(
        build_audit_list_request(since=since, event_type=event_type),
        expected_types=AUDIT_LIST_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    page = parse_audit_page(response)
    if as_json:
        # --json carries the truncation signal (total/limit/truncated) inside
        # the stdout object, so a script never needs the prose stderr note.
        print(format_audit_list_json(page), file=stdout)
    else:
        print(format_audit_table(page.entries), file=stdout)
        # In text mode the warning goes to stderr so it never pollutes the
        # parseable table on stdout, yet stays observable to the caller.
        notice = format_audit_truncation_notice(page)
        if notice is not None:
            print(notice, file=stderr)
    return EXIT_OK


async def cmd_show(
    client: _RequestCapableClient,
    event_id: str,
    *,
    as_json: bool = False,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``audit_show`` and render the full event (text or JSON)."""
    response = await client.request(
        build_audit_show_request(event_id),
        expected_types=AUDIT_SHOW_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    entry = parse_audit_event(response)
    if as_json:
        print(format_audit_event_json(entry), file=stdout)
    else:
        print(format_audit_event_text(entry), file=stdout)
    return EXIT_OK


async def _orchestrate(
    args: Namespace,
    client: _RequestCapableClient,
    *,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    await client.connect()
    if client.status != ConnectionStatus.CONNECTED:
        reason = client.error_message or "unable to reach server"
        print(f"error[connection_failed]: {reason}", file=stderr)
        await client.disconnect()
        return EXIT_RUNTIME

    try:
        action = args.action
        if action == "list":
            return await cmd_list(
                client,
                since=getattr(args, "since", None),
                event_type=getattr(args, "type", None),
                as_json=bool(getattr(args, "json", False)),
                stdout=stdout,
                stderr=stderr,
            )
        if action == "show":
            return await cmd_show(
                client,
                args.event_id,
                as_json=bool(getattr(args, "json", False)),
                stdout=stdout,
                stderr=stderr,
            )
        # argparse's ``required=True`` on the action subparsers prevents this
        # branch under normal invocation; guarded for direct callers.
        print(f"error[invalid_args]: unknown audit action: {action!r}", file=stderr)
        return EXIT_OTHER_SERVER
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
    factory = client_factory or _default_client_factory
    client = factory(config)
    return asyncio.run(_orchestrate(args, client, stdout=stdout, stderr=stderr))
