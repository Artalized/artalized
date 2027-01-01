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

"""One-shot handler for ``artalized server <action>``.

``restart`` talks to a running server: the orchestrator owns the WebSocket lifecycle (connect,
dispatch, disconnect) and converts server-rejection envelopes into the exit-code convention
shared with the allowlist subcommand surface, implementing the ``restart_warning`` interactive
gate (prints the warning to stderr, then either consumes ``--yes`` or prompts on stdin before
re-sending with ``confirm=true``).

``install``/``uninstall``/``status``/``logs`` (REQ-PLATFORM-044) manage the OS-level *service
registration* instead, and deliberately never open a ``ServerClient`` connection -- installing
while stopped, checking status after a crash, and reading logs after a crash all need to work
whether or not the server process is currently running. They dispatch to a
:class:`~artalized_cli.service.ServiceManager` chosen for the running platform.

``status`` also shows whether a newer server version exists and how the last upgrade ended
(REQ-PLATFORM-081). The hidden ``registered-service --pid N`` prints as JSON whether that process
is the registered service, and the hidden ``start-upgrade`` starts the supervisor of an upgrade the
server has marked. The server runs both, because it does not import this package.

When ``restart`` reaches no server and the registered service has failed (REQ-BUG-017), or was
stopped and is the server the command addressed (REQ-PLATFORM-081), it starts the service instead
of reporting a bare connection error.

``restart`` reports success only after a restarted server answers ``server.info`` (REQ-BUG-019).
When the server it reached is the registered service, the service manager replaces the process
(so a changed unit definition or environment takes effect) and the new server must have a
different pid; otherwise the server re-executes itself in place and the new server must report a
later start time.
"""

import asyncio
import json
import os
import shutil
import sys
import time
from argparse import Namespace
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from pathlib import Path
from typing import Protocol, TextIO
from urllib.parse import urlparse

from artalized_cli import dev_server_discovery
from artalized_cli.allowlist import format_error_envelope
from artalized_cli.client import ConnectionStatus, NotConnectedError, ServerClient
from artalized_cli.commands import (
    EXIT_NOT_AUTHORIZED,
    EXIT_OK,
    EXIT_OTHER_SERVER,
    EXIT_RUNTIME,
)
from artalized_cli.config import (
    SERVER_URL_SOURCE_REGISTERED_SERVICE,
    Config,
    UserConfigError,
    describe_resolution,
    load_config,
)
from artalized_cli.dev_server_discovery import (
    REGISTERED_SERVICE_CONFIG_PATH,
    read_pinned_workspace,
    read_registered_service_record,
)
from artalized_cli.installed_server import stale_running_server
from artalized_cli.server_lifecycle import (
    RESTART_DEADLINE_SECONDS,
    RESTART_POLL_SECONDS,
    RESTART_RESPONSE_TYPES,
    SERVER_INFO_RESPONSE_TYPES,
    ServerIdentity,
    build_restart_request,
    build_server_info_request,
    format_running_pipelines,
    parse_restart_warning,
    parse_server_identity,
)
from artalized_cli.server_updates import update_status_lines
from artalized_cli.service import (
    ServiceEnvironment,
    ServiceManager,
    ServiceManagerError,
    build_service_manager,
)
from artalized_cli.service.environment import (
    CredentialError,
    default_service_env_path,
    recorded_path,
    validate_credential,
    write_credentials,
)
from artalized_cli.service.executable_location import temporary_location_reason
from artalized_cli.service.upgrade_launch import UpgradeLaunchError, start_upgrade
from artalized_pipeline.server_discovery import DEV_RECORD, is_git_workspace_root
from artalized_pipeline.upgrade_state import UPGRADE_DIRECTORY, read_upgrade_in_progress

_NOT_AUTHORIZED_CODE: str = "not_authorized"

_SERVICE_ACTIONS: frozenset[str] = frozenset({"install", "uninstall", "status", "logs"})

ServiceManagerFactory = Callable[[], ServiceManager]

# Per-request timeout for one-shot lifecycle subcommands. Aligned with the
# allowlist handler's window so unreachable-server symptoms are consistent
# across the admin surface. The server's restart-required timeout (30 s,
# resolved OQ-002) is independent and applies to the server's own
# self-restart deadline, not the CLI request window.
_REQUEST_TIMEOUT_SECONDS: float = 5.0


class _RequestCapableClient(Protocol):
    """Subset of ``ServerClient`` the handlers depend on.

    Tests inject a ``FakeServerClient`` that satisfies this Protocol; the real
    subcommand orchestrator passes a live ``ServerClient`` instance.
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
ConfirmReader = Callable[[], str]


def _server_error_exit_code(error_msg: dict) -> int:
    if error_msg.get("code") == _NOT_AUTHORIZED_CODE:
        return EXIT_NOT_AUTHORIZED
    return EXIT_OTHER_SERVER


IdentityProbe = Callable[[], Awaitable[ServerIdentity | None]]


async def _read_identity(client: _RequestCapableClient) -> ServerIdentity | None:
    """Ask the connected server who it is; None when it cannot or will not say."""
    try:
        response = await client.request(
            build_server_info_request(),
            expected_types=SERVER_INFO_RESPONSE_TYPES,
            timeout=_REQUEST_TIMEOUT_SECONDS,
        )
    except (TimeoutError, NotConnectedError):
        return None
    return parse_server_identity(response)


def _registered_service(
    service_manager_factory: ServiceManagerFactory, identity: ServerIdentity | None
) -> ServiceManager | None:
    """The service manager when the server that answered is the registered service's process."""
    return None if identity is None else _manager_running(service_manager_factory, identity.pid)


def _manager_running(
    service_manager_factory: ServiceManagerFactory, pid: int
) -> ServiceManager | None:
    """The service manager when ``pid`` is the registered service's process, else None."""
    try:
        manager = service_manager_factory()
        status = manager.status()
        is_registered_process = status.installed and status.running and manager.runs_process(pid)
    except (ServiceManagerError, OSError):
        return None
    return manager if is_registered_process else None


async def _clear_restart_gate(
    client: _RequestCapableClient,
    *,
    check_only: bool,
    assume_yes: bool,
    stderr: TextIO,
    confirm_reader: ConfirmReader | None,
) -> int | None:
    """Run the running-pipelines confirmation gate; None means the restart may proceed.

    Implements the confirmation gate from AC-002: when the first request returns
    ``restart_warning`` (pipelines running), the user is asked to confirm before a follow-up
    request carries ``confirm=true``. The confirmation is satisfied either by ``--yes`` on the
    CLI or by a positive answer on stdin. Cancellation returns ``EXIT_RUNTIME``. Unless
    ``check_only``, the server's acknowledgement means it is re-executing itself in place.
    """
    response = await client.request(
        build_restart_request(confirm=assume_yes, check_only=check_only),
        expected_types=RESTART_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    response_type = response.get("type")

    if response_type == "restart_warning":
        if not _confirm_restart(response, assume_yes, stderr, confirm_reader):
            return EXIT_RUNTIME
        response = await client.request(
            build_restart_request(confirm=True, check_only=check_only),
            expected_types=RESTART_RESPONSE_TYPES,
            timeout=_REQUEST_TIMEOUT_SECONDS,
        )
        response_type = response.get("type")
        if response_type == "restart_warning":
            # The server reissued a warning after the confirmation. Treat it
            # as an unexpected protocol state rather than looping forever:
            # surface to stderr and exit non-zero so the admin can retry
            # manually with --yes if appropriate.
            print(
                "error[unexpected_warning]: server requested confirmation again",
                file=stderr,
            )
            return EXIT_OTHER_SERVER

    if response_type == "error":
        print(format_error_envelope(response), file=stderr)
        return _server_error_exit_code(response)
    return None


async def _await_restarted_server(
    probe: IdentityProbe,
    is_restarted: Callable[[ServerIdentity], bool],
    *,
    deadline_seconds: float,
    poll_seconds: float,
) -> ServerIdentity | None:
    """Poll ``server.info`` until a server satisfying ``is_restarted`` answers, or the deadline."""
    deadline = time.monotonic() + deadline_seconds
    while True:
        remaining = deadline - time.monotonic()
        try:
            identity = await asyncio.wait_for(probe(), timeout=max(remaining, 0.01))
        except TimeoutError:
            identity = None
        if identity is not None and is_restarted(identity):
            return identity
        if time.monotonic() >= deadline:
            return None
        await asyncio.sleep(poll_seconds)


def _describe_wait(before: ServerIdentity | None, supervised: bool) -> str:
    if before is None:
        return "a server reporting its pid and start time"
    if supervised:
        return f"a server with a pid other than {before.pid}"
    return f"a server that started after the previous one (pid {before.pid})"


async def cmd_restart(
    client: _RequestCapableClient,
    *,
    probe: IdentityProbe,
    service_manager_factory: ServiceManagerFactory,
    assume_yes: bool = False,
    stdout: TextIO = sys.stdout,
    stderr: TextIO = sys.stderr,
    confirm_reader: ConfirmReader | None = None,
    deadline_seconds: float = RESTART_DEADLINE_SECONDS,
    poll_seconds: float = RESTART_POLL_SECONDS,
) -> int:
    """Restart the server and report success only once a restarted server answers.

    A server that is the registered service is restarted through its service manager, so the
    supervisor starts a fresh process from the current definition; any other server re-executes
    itself in place. Either way the confirmation gate runs first, and nothing is replaced until it
    is cleared.
    """
    before = await _read_identity(client)
    manager = _registered_service(service_manager_factory, before)

    exit_code = await _clear_restart_gate(
        client,
        check_only=manager is not None,
        assume_yes=assume_yes,
        stderr=stderr,
        confirm_reader=confirm_reader,
    )
    if exit_code is not None:
        return exit_code

    if manager is not None:
        try:
            manager.restart()
        except ServiceManagerError as exc:
            print(f"error[service_failed]: {exc}", file=stderr)
            return EXIT_RUNTIME

    supervised = manager is not None

    def is_restarted(answering: ServerIdentity) -> bool:
        if before is None:
            return True
        if supervised:
            return answering.pid != before.pid
        return answering.started_at > before.started_at

    restarted = await _await_restarted_server(
        probe, is_restarted, deadline_seconds=deadline_seconds, poll_seconds=poll_seconds
    )
    if restarted is None:
        print(
            f"error[restart_timeout]: no restarted server answered server.info within "
            f"{deadline_seconds:g} seconds; waited for {_describe_wait(before, supervised)}",
            file=stderr,
        )
        return EXIT_RUNTIME

    if supervised and before is not None:
        print(
            f"server restarted by the service manager (pid {before.pid} -> {restarted.pid})",
            file=stdout,
        )
    else:
        print(f"server restarted in place (pid {restarted.pid})", file=stdout)
    return EXIT_OK


def _confirm_restart(
    warning: dict,
    assume_yes: bool,
    stderr: TextIO,
    confirm_reader: ConfirmReader | None,
) -> bool:
    """Render the warning and gather the user's confirmation.

    ``assume_yes`` short-circuits to ``True`` so ``--yes`` callers never see a
    prompt. Without it, the handler falls back to ``confirm_reader`` (an
    injected stdin reader for tests) or the real stdin. When no TTY is
    attached and no reader was injected, the handler refuses the restart
    rather than blocking forever — explicit ``--yes`` is required for
    non-interactive callers.
    """
    summaries = parse_restart_warning(warning)
    print("warning: active pipelines will be interrupted by restart:", file=stderr)
    print(format_running_pipelines(summaries), file=stderr)
    if assume_yes:
        return True
    if confirm_reader is None:
        if not sys.stdin.isatty():
            print(
                "error[confirmation_required]: pass --yes to confirm restart "
                "in non-interactive contexts",
                file=stderr,
            )
            return False
        confirm_reader = _stdin_yes_no
    print("Continue? [y/N]: ", file=stderr, end="", flush=True)
    answer = confirm_reader().strip().lower()
    return answer in ("y", "yes")


def _stdin_yes_no() -> str:
    line = sys.stdin.readline()
    return line if line else ""


async def _start_idle_service(
    service_manager_factory: ServiceManagerFactory,
    client_factory: ClientFactory,
    *,
    config: Config | None,
    force_registered: bool,
    record_path: Path | None,
    stdout: TextIO,
    stderr: TextIO,
    deadline_seconds: float,
    poll_seconds: float,
) -> int | None:
    """Start a registered service that has stopped or failed, and wait until its server answers.

    ``config`` is what the command resolved, None when no endpoint did. None as the result means
    there is nothing to start, so the caller reports why it reached no server: no supported
    platform, no registered service, a service that runs, a server that listens on the resolved
    address but did not accept this client, or a stopped service that is not the server the command
    addressed.
    """
    try:
        manager = service_manager_factory()
        status = manager.status()
    except (ServiceManagerError, OSError):
        return None
    if not status.installed or status.running:
        return None
    record = record_path or dev_server_discovery.REGISTERED_SERVICE_CONFIG_PATH
    if not status.failed and config is not None:
        if _is_listening(config.server_url):
            return None
        if not force_registered and not _addresses_registered_service(config, manager, record):
            print(
                f"The registered service is stopped too, but {config.server_url} is not its "
                "address; `artalized --registered server restart` starts it.",
                file=stderr,
            )
            return None

    upgrade = read_upgrade_in_progress(record.parent / UPGRADE_DIRECTORY)
    if upgrade is not None:
        # The upgrade may have stopped the service itself, to replace its files.
        print(
            f"error[upgrade_in_progress]: an upgrade of this server to version "
            f"{upgrade.target_version} is in progress; try again once it has ended",
            file=stderr,
        )
        return EXIT_RUNTIME

    try:
        outcome = manager.reset_failure() if status.failed else manager.restart()
    except (ServiceManagerError, OSError) as exc:
        print(f"error[service_failed]: {exc}", file=stderr)
        return EXIT_RUNTIME
    state = "had failed" if status.failed else "was stopped"
    print(f"The server was not running; the registered service {state}. {outcome}", file=stdout)

    started = await _await_restarted_server(
        _registered_service_probe(client_factory, record),
        lambda _identity: True,
        deadline_seconds=deadline_seconds,
        poll_seconds=poll_seconds,
    )
    if started is None:
        print(
            f"error[restart_timeout]: the registered service was started, but its server did not "
            f"answer server.info within {deadline_seconds:g} seconds; `artalized server status` "
            "and `artalized server logs` show why",
            file=stderr,
        )
        return EXIT_RUNTIME
    print(f"server started by the service manager (pid {started.pid})", file=stdout)
    return EXIT_OK


def _addresses_registered_service(config: Config, manager: ServiceManager, record: Path) -> bool:
    """Whether the resolved endpoint is the registered service's: by its source, by the port the
    service recorded, or by the workspace it is pinned to."""
    if config.server_url_source == SERVER_URL_SOURCE_REGISTERED_SERVICE:
        return True
    recorded = read_registered_service_record(record) or {}
    port = urlparse(config.server_url).port
    if port is not None and port in (recorded.get("port"), recorded.get("endpoint_port")):
        return True
    pinned = manager.definition_workspace()
    addressed = config.workspace_path
    return (
        pinned is not None
        and addressed is not None
        and pinned.resolve() == Path(addressed).resolve()
    )


def _is_listening(server_url: str) -> bool:
    port = urlparse(server_url).port
    return port is not None and dev_server_discovery.is_loopback_port_listening(port)


def _registered_service_probe(client_factory: ClientFactory, record: Path) -> IdentityProbe:
    """A probe of the registered service's own endpoint, read again on every attempt: a
    workspace-pinned service withdraws it when it stops and publishes it once it listens."""

    async def probe() -> ServerIdentity | None:
        registered = dev_server_discovery.resolve_registered_service(record)
        if registered is None:
            return None
        try:
            config = load_config(force_registered=True, registered_service_config_path=record)
        except UserConfigError:
            return None
        # The session token is the user's; $ARTALIZED_SERVER_URL may name another server.
        service_config = replace(config, server_url=registered.url)
        return await _identity_probe(lambda: client_factory(service_config))()

    return probe


def _identity_probe(client_factory: Callable[[], _RequestCapableClient]) -> IdentityProbe:
    """A probe that opens a fresh connection per attempt, because the connection that asked for
    the restart is gone once the server is replaced."""

    async def probe() -> ServerIdentity | None:
        probe_client = client_factory()
        try:
            await probe_client.connect()
            if probe_client.status != ConnectionStatus.CONNECTED:
                return None
            return await _read_identity(probe_client)
        finally:
            await probe_client.disconnect()

    return probe


async def cmd_info(
    client: _RequestCapableClient, *, as_json: bool, stdout: TextIO, stderr: TextIO
) -> int:
    """Print the server's ``server.info`` message: verbatim JSON, or its public API version.

    A script reads ``public_api_version`` from the JSON to learn which fields the connected
    server serves before it relies on them (REQ-CLI-035).
    """
    response = await client.request(
        build_server_info_request(),
        expected_types=SERVER_INFO_RESPONSE_TYPES,
        timeout=_REQUEST_TIMEOUT_SECONDS,
    )
    if response.get("type") == "error":
        print(f"error[info_failed]: {response.get('message', 'request failed')}", file=stderr)
        return _server_error_exit_code(response)
    if as_json:
        print(json.dumps(response, indent=2, sort_keys=True), file=stdout)
    else:
        print(f"public API version {response.get('public_api_version')}", file=stdout)
    return EXIT_OK


async def _orchestrate(
    args: Namespace,
    client: _RequestCapableClient,
    *,
    stdout: TextIO = sys.stdout,
    stderr: TextIO = sys.stderr,
    confirm_reader: ConfirmReader | None = None,
    service_manager_factory: ServiceManagerFactory | None = None,
    probe_client_factory: Callable[[], _RequestCapableClient] | None = None,
    start_idle_service: Callable[[], Awaitable[int | None]] | None = None,
    restart_deadline_seconds: float = RESTART_DEADLINE_SECONDS,
    restart_poll_seconds: float = RESTART_POLL_SECONDS,
) -> int:
    await client.connect()
    if client.status != ConnectionStatus.CONNECTED:
        reason = client.error_message or "unable to reach server"
        # Before the service starts, because the client would keep trying to connect to it.
        await client.disconnect()
        if args.action == "restart" and start_idle_service is not None:
            exit_code = await start_idle_service()
            if exit_code is not None:
                return exit_code
        print(f"error[connection_failed]: {reason}", file=stderr)
        return EXIT_RUNTIME

    try:
        action = args.action
        if action == "info":
            return await cmd_info(
                client, as_json=bool(getattr(args, "json", False)), stdout=stdout, stderr=stderr
            )
        if action == "restart":
            return await cmd_restart(
                client,
                probe=_identity_probe(probe_client_factory or (lambda: client)),
                service_manager_factory=service_manager_factory or build_service_manager,
                assume_yes=bool(getattr(args, "yes", False)),
                stdout=stdout,
                stderr=stderr,
                confirm_reader=confirm_reader,
                deadline_seconds=restart_deadline_seconds,
                poll_seconds=restart_poll_seconds,
            )
        # argparse's ``required=True`` on the action subparsers prevents this
        # branch in normal CLI invocation. Guarded for direct callers that
        # bypass argparse.
        print(
            f"error[invalid_args]: unknown server action: {action!r}",
            file=stderr,
        )
        return EXIT_OTHER_SERVER
    finally:
        await client.disconnect()


def _default_client_factory(config: Config) -> _RequestCapableClient:
    return ServerClient(url=config.server_url, session_token=config.session_token)


def _validate_workspace(raw_path: str) -> tuple[Path | None, str | None]:
    """Resolve ``--workspace`` to an absolute git workspace root, or explain why not.

    A git workspace root is a directory holding ``.git`` (a directory, or a file for a
    linked worktree). Returns ``(path, None)`` on success and ``(None, message)`` naming
    the offending path otherwise.
    """
    candidate = Path(raw_path).expanduser().resolve()
    if not candidate.is_dir():
        return None, f"workspace path {candidate} does not exist or is not a directory"
    if not is_git_workspace_root(candidate):
        return None, f"workspace path {candidate} is not a git workspace root (no git repository)"
    return candidate, None


def _stale_server_line(pinned_workspace: str | None, record_path: Path | None) -> str | None:
    """The status line saying the running server is older than the installed package, or None.

    The server records its version where it resolved its configuration: the pinned workspace's
    ``.artalized/dev.json`` for a workspace-pinned service, else the registered-service record.
    """
    if pinned_workspace is not None:
        recording_file = Path(pinned_workspace) / DEV_RECORD
    else:
        recording_file = record_path if record_path is not None else REGISTERED_SERVICE_CONFIG_PATH
    record = read_registered_service_record(recording_file)
    stale = stale_running_server(record) if record is not None else None
    if stale is None:
        return None
    running_version, installed_version = stale
    return (
        f"The running server is version {running_version}, older than the installed package "
        f"{installed_version}. It restarts itself onto the new version once no run is active; "
        "`artalized server restart` does it now."
    )


def _print_registered_service(
    pid: int, *, stdout: TextIO, service_manager_factory: ServiceManagerFactory
) -> int:
    """Tell the server, as JSON, whether process ``pid`` is the registered service."""
    registered = _manager_running(service_manager_factory, pid) is not None
    print(json.dumps({"registered_service": registered}), file=stdout)
    return EXIT_OK


def _start_marked_upgrade(
    attempt_id: str,
    target_version: str,
    *,
    stderr: TextIO,
    service_manager_factory: ServiceManagerFactory,
    registered_service_record_path: Path | None,
    environ: Mapping[str, str] | None,
) -> int:
    """Start the supervisor of the upgrade that the server has marked as ``attempt_id``."""
    try:
        start_upgrade(
            service_manager_factory(),
            attempt_id,
            target_version,
            registered_record=registered_service_record_path,
            environ=environ,
        )
    except ServiceManagerError as exc:
        print(f"error[unsupported_platform]: {exc}", file=stderr)
        return EXIT_RUNTIME
    except UpgradeLaunchError as exc:
        print(f"error[upgrade_not_started]: {exc}", file=stderr)
        return EXIT_RUNTIME
    return EXIT_OK


def _run_service_action(
    action: str,
    *,
    lines: int,
    stdout: TextIO,
    stderr: TextIO,
    service_manager_factory: ServiceManagerFactory,
    workspace: str | None = None,
    registered_service_record_path: Path | None = None,
    resolution: str | None = None,
    credentials: list[str] | None = None,
    environ: Mapping[str, str] | None = None,
    service_env_path: Path | None = None,
) -> int:
    """Handle ``install``/``uninstall``/``status``/``logs`` -- OS service registration, never a
    server connection (see module docstring)."""
    pinned: Path | None = None
    if action == "install" and workspace is not None:
        # Validate before anything is registered, so a bad path leaves no half-install.
        pinned, problem = _validate_workspace(workspace)
        if problem is not None:
            print(f"error[invalid_workspace]: {problem}", file=stderr)
            return EXIT_RUNTIME

    try:
        manager = service_manager_factory()
    except ServiceManagerError as exc:
        print(f"error[unsupported_platform]: {exc}", file=stderr)
        return EXIT_RUNTIME

    if action == "install":
        exec_path = shutil.which("artalized-server")
        if exec_path is None:
            print(
                "error[server_not_installed]: 'artalized-server' was not found on PATH. "
                "Install it first (e.g. `uv tool install` / `pipx install`), then retry.",
                file=stderr,
            )
            return EXIT_RUNTIME
        shell_environ = os.environ if environ is None else environ
        temporary_reason = temporary_location_reason(exec_path, environ=shell_environ)
        if temporary_reason is not None:
            print(
                f"error[temporary_environment]: {temporary_reason}, which is removed or pruned "
                "later, so a service registered from it would stop working. Install artalized "
                "permanently (`uv tool install artalized`), then run "
                "`artalized server install` from that installation.",
                file=stderr,
            )
            return EXIT_RUNTIME
        env_path = service_env_path if service_env_path is not None else default_service_env_path()
        try:
            named_values = {
                name: validate_credential(name, dict(shell_environ)) for name in credentials or []
            }
        except CredentialError as exc:
            print(f"error[invalid_credential]: {exc}", file=stderr)
            return EXIT_RUNTIME
        try:
            credentials_changed = write_credentials(env_path, named_values)
            environment = ServiceEnvironment(
                path=recorded_path(shell_environ.get("PATH")),
                env_file=env_path,
                credentials_changed=credentials_changed,
            )
            print(manager.install(exec_path, pinned, environment), file=stdout)
        except ServiceManagerError as exc:
            print(f"error[service_failed]: {exc}", file=stderr)
            return EXIT_RUNTIME
        except OSError as exc:
            print(f"error[service_failed]: cannot write {env_path}: {exc}", file=stderr)
            return EXIT_RUNTIME
        if environment.path is not None:
            print("Recorded this shell's PATH in the service definition.", file=stdout)
        if named_values:
            print(
                f"Credentials {', '.join(named_values)} are read from {env_path} "
                "(readable only by you); the service definition never holds their values.",
                file=stdout,
            )
        return EXIT_OK

    if action == "uninstall":
        try:
            print(manager.uninstall(), file=stdout)
        except ServiceManagerError as exc:
            print(f"error[service_failed]: {exc}", file=stderr)
            return EXIT_RUNTIME
        return EXIT_OK

    if action == "status":
        # "not installed" is informational, not a failure of the status check itself.
        status = manager.status()
        print(status.detail, file=stdout)
        if resolution is not None:
            print(resolution, file=stdout)
        if status.installed:
            pinned_workspace = read_pinned_workspace(registered_service_record_path)
            if pinned_workspace is not None:
                print(f"Pinned workspace: {pinned_workspace}", file=stdout)
            if status.running:
                stale = _stale_server_line(pinned_workspace, registered_service_record_path)
                if stale is not None:
                    print(stale, file=stdout)
        # The update check can take seconds, so what is known already is shown first.
        stdout.flush()
        for line in update_status_lines(manager, status, registered_service_record_path):
            print(line, file=stdout)
        return EXIT_OK

    # action == "logs"
    try:
        print(manager.logs(lines), file=stdout)
    except ServiceManagerError as exc:
        print(f"error[service_failed]: {exc}", file=stderr)
        return EXIT_RUNTIME
    return EXIT_OK


def run(
    args: Namespace,
    config: Config,
    *,
    client_factory: ClientFactory | None = None,
    stdout: TextIO = sys.stdout,
    stderr: TextIO = sys.stderr,
    confirm_reader: ConfirmReader | None = None,
    service_manager_factory: ServiceManagerFactory | None = None,
    registered_service_record_path: Path | None = None,
    environ: Mapping[str, str] | None = None,
    service_env_path: Path | None = None,
    restart_deadline_seconds: float = RESTART_DEADLINE_SECONDS,
    restart_poll_seconds: float = RESTART_POLL_SECONDS,
) -> int:
    """Synchronous entry point used by ``main()`` and tests.

    The ``client_factory`` and ``confirm_reader`` indirections let tests
    substitute a ``FakeServerClient`` and a deterministic confirmation source
    without monkey-patching the live client or stdin. ``service_manager_factory``
    is the equivalent indirection for the service-registration actions, letting
    tests substitute a fake ``ServiceManager`` without touching a real
    systemd/launchd/Task Scheduler session.
    """
    if args.action == "registered-service":
        return _print_registered_service(
            args.pid,
            stdout=stdout,
            service_manager_factory=service_manager_factory or build_service_manager,
        )
    if args.action == "start-upgrade":
        return _start_marked_upgrade(
            args.attempt_id,
            args.target_version,
            stderr=stderr,
            service_manager_factory=service_manager_factory or build_service_manager,
            registered_service_record_path=registered_service_record_path,
            environ=environ,
        )
    if args.action in _SERVICE_ACTIONS:
        return _run_service_action(
            args.action,
            lines=int(getattr(args, "lines", 50)),
            stdout=stdout,
            stderr=stderr,
            service_manager_factory=service_manager_factory or build_service_manager,
            resolution=describe_resolution(config),
            workspace=getattr(args, "workspace", None),
            registered_service_record_path=registered_service_record_path,
            credentials=list(getattr(args, "credentials", None) or []),
            environ=environ,
            service_env_path=service_env_path,
        )

    factory = client_factory or _default_client_factory
    client = factory(config)
    return asyncio.run(
        _orchestrate(
            args,
            client,
            stdout=stdout,
            stderr=stderr,
            confirm_reader=confirm_reader,
            service_manager_factory=service_manager_factory,
            probe_client_factory=lambda: factory(config),
            start_idle_service=lambda: _start_idle_service(
                service_manager_factory or build_service_manager,
                factory,
                config=config,
                force_registered=bool(getattr(args, "registered", False)),
                record_path=registered_service_record_path,
                stdout=stdout,
                stderr=stderr,
                deadline_seconds=restart_deadline_seconds,
                poll_seconds=restart_poll_seconds,
            ),
            restart_deadline_seconds=restart_deadline_seconds,
            restart_poll_seconds=restart_poll_seconds,
        )
    )


def restart_without_endpoint() -> int | None:
    """``restart`` when no server endpoint resolves: a stopped workspace-pinned service has
    withdrawn its own. None when there is no service to start, so the endpoint is really missing."""
    return asyncio.run(
        _start_idle_service(
            build_service_manager,
            _default_client_factory,
            config=None,
            force_registered=False,
            record_path=None,
            stdout=sys.stdout,
            stderr=sys.stderr,
            deadline_seconds=RESTART_DEADLINE_SECONDS,
            poll_seconds=RESTART_POLL_SECONDS,
        )
    )
