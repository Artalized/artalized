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

"""One-shot subcommand handler for ``artalized config show``.

Wraps ``ServerClient.request`` with the shared builders in
``artalized_cli.config_audit`` so the wire format is owned by one place (AC-006).
The orchestrator owns the connection lifecycle and maps server-rejection
envelopes onto the shared exit-code convention. The command is read-only — it sends only ``config_show`` (AC-004).
"""

import asyncio
import json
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
from artalized_cli.config import Config, describe_server_url_source
from artalized_cli.config_audit import (
    CONFIG_RESPONSE_TYPES,
    build_config_show_request,
    format_config_json,
    format_config_text,
    parse_config_response,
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


async def cmd_show(
    client: _RequestCapableClient,
    config: Config,
    *,
    as_json: bool = False,
    stdout=sys.stdout,
    stderr=sys.stderr,
) -> int:
    """Send ``config_show`` and render the response (text or JSON).

    Prefixes the server-reported config-audit payload with the CLI's own
    resolved connection endpoint and the precedence layer it came from
    (AC-003: "the CLI reports the resolved endpoint and the source it came
    from when asked, so a developer can confirm which server a command will
    reach before running it"). ``config show`` is the command a
    developer runs to ask that question, so it answers it directly rather than
    requiring a cross-reference against the audited ``bind_address``.
    """
    response = await client.request(
        build_config_show_request(),
        expected_types=CONFIG_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    view = parse_config_response(response)
    if as_json:
        payload = json.loads(format_config_json(view))
        payload["resolved_server_url"] = config.server_url
        payload["resolved_server_url_source"] = config.server_url_source
        print(json.dumps(payload), file=stdout)
    else:
        source_label = describe_server_url_source(config.server_url_source)
        endpoint_line = f"resolved endpoint:     {config.server_url} (from {source_label})"
        print(endpoint_line, file=stdout)
        print(format_config_text(view), file=stdout)
    return EXIT_OK


async def _orchestrate(
    args: Namespace,
    config: Config,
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
        if action == "show":
            return await cmd_show(
                client,
                config,
                as_json=bool(getattr(args, "json", False)),
                stdout=stdout,
                stderr=stderr,
            )
        # argparse's ``required=True`` on the action subparsers prevents this
        # branch under normal invocation; guarded for direct callers.
        print(f"error[invalid_args]: unknown config action: {action!r}", file=stderr)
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
    return asyncio.run(_orchestrate(args, config, client, stdout=stdout, stderr=stderr))
