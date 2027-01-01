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

"""One-shot handlers for ``artalized people list|add|remove|sign-out|ignore``.

They manage who may sign in to the server as a whole. ``artalized allowlist`` narrows, per
project, what an account that may sign in gets to see.
"""

import asyncio
import json
import sys
from argparse import Namespace
from collections.abc import Callable
from typing import Protocol, TextIO

from artalized_cli.allowlist import format_error_envelope
from artalized_cli.client import AnswerTimeoutError, ConnectionStatus, ServerClient
from artalized_cli.commands import (
    EXIT_INPUT,
    EXIT_NOT_AUTHORIZED,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
)
from artalized_cli.config import Config

_REQUEST_TIMEOUT_SECONDS: float = 5.0
_EXIT_CODES = {
    "not_authorized": EXIT_NOT_AUTHORIZED,
    "missing_field": EXIT_INPUT,
    "invalid_email": EXIT_INPUT,
}
_REQUESTS = {
    "list": ("accounts_list", "accounts"),
    "add": ("account_add", "account_added"),
    "remove": ("account_remove", "account_removed"),
    "sign-out": ("account_sign_out", "account_signed_out"),
    "ignore": ("account_request_ignore", "account_request_ignored"),
}
_LOCAL_PROGRAMS = "(programs on this computer)"
_HEADERS = ("account", "access", "connected now", "last sign-in")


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


def _minute(timestamp: str) -> str:
    return f"{timestamp[:16].replace('T', ' ')} UTC"


def _describe_connections(account: dict) -> str:
    count = account["connections"]
    if not count:
        return "no"
    remote = account["remote_connections"]
    if remote == count:
        place = "remote"
    elif remote == 0:
        place = "this computer"
    else:
        place = f"{remote} remote"
    return f"{count} ({place}), since {_minute(account['connected_since'])}"


def _format_table(accounts: list[dict]) -> str:
    rows = [
        (
            account["email"] or ("(owner)" if account["access"] == "owner" else _LOCAL_PROGRAMS),
            account["access"],
            _describe_connections(account),
            _minute(account["last_signed_in_at"]) if account["last_signed_in_at"] else "-",
        )
        for account in accounts
    ]
    widths = [max(len(row[column]) for row in (_HEADERS, *rows)) for column in range(len(_HEADERS))]
    lines = [_HEADERS, tuple("-" * width for width in widths), *rows]
    return "\n".join(
        "  ".join(value.ljust(widths[column]) for column, value in enumerate(line)).rstrip()
        for line in lines
    )


def _format_requests(requests: list[dict]) -> str:
    lines = [
        f"  {request['email']}  {request['attempts']} attempt(s), "
        f"last {_minute(request['last_requested_at'])}"
        for request in requests
    ]
    return "\n".join(
        [
            "Tried to sign in without access:",
            *lines,
            "Let one in with `artalized people add <email>`, or take it off this list with "
            "`artalized people ignore <email>`.",
        ]
    )


def _render(action: str, response: dict, as_json: bool) -> str:
    if action == "list":
        accounts = response["accounts"]
        if as_json:
            text = json.dumps(accounts, indent=2)
        else:
            text = _format_table(accounts)
            # A server from before requests were kept does not send any.
            if response.get("requests"):
                text += f"\n\n{_format_requests(response['requests'])}"
            if not response["remote_access"]:
                text += "\n\nRemote access is off (see doc/remote-access.md)."
    elif action == "add":
        text = f"{response['email']} may sign in now, with the Google account of that address"
    elif action == "ignore":
        text = f"{response['email']} is off the list and still may not sign in"
    else:
        ended = (
            f"ended {response['ended_sign_ins']} sign-in(s) and closed "
            f"{response['closed_connections']} connection(s)"
        )
        if action == "remove":
            text = f"{response['email']} may no longer sign in; {ended}"
        else:
            text = f"{ended} of {response['email']}"
    return text


async def _orchestrate(
    args: Namespace, client: _RequestCapableClient, *, stdout: TextIO, stderr: TextIO
) -> int:
    await client.connect()
    try:
        if client.status != ConnectionStatus.CONNECTED:
            reason = client.error_message or "unable to reach server"
            print(f"error[connection_failed]: {reason}", file=stderr)
            return EXIT_RUNTIME
        request_type, response_type = _REQUESTS[args.action]
        message = {"type": request_type}
        if args.action != "list":
            message["email"] = args.email
        try:
            response = await client.request(
                message, (response_type, "error"), timeout=_REQUEST_TIMEOUT_SECONDS
            )
        except AnswerTimeoutError:
            print(
                "error[server_timeout]: the server did not answer; it may ask for a sign-in that "
                "this command does not have (see doc/remote-access.md)",
                file=stderr,
            )
            return EXIT_RUNTIME
        if response["type"] == "error":
            print(format_error_envelope(response), file=stderr)
            return _EXIT_CODES.get(response.get("code", ""), EXIT_OTHER_SERVER)
        print(_render(args.action, response, bool(getattr(args, "json", False))), file=stdout)
        return EXIT_OK
    finally:
        await client.disconnect()


def _default_client_factory(config: Config) -> _RequestCapableClient:
    return ServerClient(url=config.server_url, session_token=config.session_token)


def run(
    args: Namespace,
    config: Config,
    *,
    client_factory: ClientFactory = _default_client_factory,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
) -> int:
    """Synchronous entry point used by ``main()`` and tests."""
    return asyncio.run(
        _orchestrate(
            args, client_factory(config), stdout=stdout or sys.stdout, stderr=stderr or sys.stderr
        )
    )
