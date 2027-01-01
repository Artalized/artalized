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

"""One-shot handlers for ``art workspace multi-user-write enable|disable|status``.

The toggle is server-instance-wide (no ``project_id``). The orchestrator owns
the WebSocket lifecycle and converts server-rejection envelopes into the
exit-code convention shared with the other admin subcommands.
"""

import asyncio
import sys
from argparse import Namespace
from collections.abc import Callable
from typing import Protocol, TextIO

from artalized_cli.allowlist import format_error_envelope
from artalized_cli.client import ConnectionStatus, ServerClient
from artalized_cli.commands import (
    EXIT_NOT_AUTHORIZED,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
)
from artalized_cli.config import Config
from artalized_cli.workspace import (
    SET_RESPONSE_TYPES,
    STATUS_RESPONSE_TYPES,
    build_set_request,
    build_status_request,
    parse_status_response,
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


async def cmd_set(
    client: _RequestCapableClient,
    enabled: bool,
    *,
    stdout: TextIO = sys.stdout,
    stderr: TextIO = sys.stderr,
) -> int:
    """Send ``workspace_multi_user_write_set`` and surface the response."""
    response = await client.request(
        build_set_request(enabled),
        expected_types=SET_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    state = "enabled" if response.get("enabled") else "disabled"
    print(f"multi-user write {state} (mode: {response.get('active_mode')})", file=stdout)
    warning = response.get("warning")
    if warning:
        print(f"warning: {warning}", file=stderr)
    return EXIT_OK


async def cmd_status(
    client: _RequestCapableClient,
    *,
    stdout: TextIO = sys.stdout,
    stderr: TextIO = sys.stderr,
) -> int:
    """Send ``workspace_multi_user_write_status`` and render the response."""
    response = await client.request(
        build_status_request(),
        expected_types=STATUS_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    status = parse_status_response(response)
    enabled = "enabled" if status.enabled else "disabled"
    effective = "effective" if status.effective else "not effective"
    print(
        f"multi-user write: {enabled} ({effective}; mode: {status.active_mode})",
        file=stdout,
    )
    return EXIT_OK


async def _orchestrate(
    args: Namespace,
    client: _RequestCapableClient,
    *,
    stdout: TextIO = sys.stdout,
    stderr: TextIO = sys.stderr,
) -> int:
    await client.connect()
    if client.status != ConnectionStatus.CONNECTED:
        reason = client.error_message or "unable to reach server"
        print(f"error[connection_failed]: {reason}", file=stderr)
        await client.disconnect()
        return EXIT_RUNTIME

    try:
        action = args.action
        if action == "enable":
            return await cmd_set(client, True, stdout=stdout, stderr=stderr)
        if action == "disable":
            return await cmd_set(client, False, stdout=stdout, stderr=stderr)
        if action == "status":
            return await cmd_status(client, stdout=stdout, stderr=stderr)
        print(
            f"error[invalid_args]: unknown multi-user-write action: {action!r}",
            file=stderr,
        )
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
    stdout: TextIO = sys.stdout,
    stderr: TextIO = sys.stderr,
) -> int:
    """Synchronous entry point used by ``main()`` and tests."""
    factory = client_factory or _default_client_factory
    client = factory(config)
    return asyncio.run(_orchestrate(args, client, stdout=stdout, stderr=stderr))
