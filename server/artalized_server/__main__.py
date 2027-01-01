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

import argparse
import asyncio
import errno
import logging
import os
import signal
import socket
import sys
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import NamedTuple, TextIO

from artalized_pipeline.engine_config import SANDBOX_MEMORY_MB_ENV_VAR
from artalized_pipeline.history_config import HistoryConfigError, load_history_settings
from artalized_pipeline.memory_control_group import enter_server_group
from artalized_pipeline.platform_version import installed_platform_version
from artalized_pipeline.upgrade_state import UPGRADE_DIRECTORY

from .artalized_root import ArtalizedRootError, resolve_artalized_root
from .auth import (
    ARTALIZED_GOOGLE_CLIENT_ID,
    DevIdentityFixtureError,
    DevIdentityVerifier,
    GoogleTokenVerifier,
    TokenVerifier,
    load_dev_identities,
)
from .auth_mode import (
    AUTH_MODE_ENV_VAR,
    DEFAULT_AUTH_MODE,
    AuthMode,
    AuthModeError,
    parse_auth_mode,
)
from .core import Server
from .dev_config import (
    _REGISTERED_SERVICE_CONFIG_PATH,
    SANDBOX_MODE_ENV_VAR,
    DevConfig,
    DevConfigError,
    _bind_free_port,
    clear_pinned_endpoint,
    describe_value_sources,
    publish_pinned_endpoint,
    record_server_runtime,
    resolve_dev_config,
    resolve_log_path,
    withdraw_pinned_endpoint,
)
from .local_credential import (
    local_credential_path,
    remove_local_credential,
    write_local_credential,
)
from .pack_resolution import (
    PACK_SOURCE_DIRNAME,
    PACK_SOURCE_ENV_VAR,
    PERSONAL_PACK_SOURCE_ENV_VAR,
    PackResolutionError,
    personal_pack_source,
    validate_personal_packs,
)
from .pipeline_fn import subprocess_pipeline_fn
from .public_api import PUBLIC_API_MAJOR
from .registration_policy import DEFAULT_REGISTRATION_POLICY, RegistrationPolicy
from .reload import SourceReloadWatcher
from .server_config import (
    VALID_TUNNEL_PROVIDERS,
    ServerConfig,
    ServerConfigError,
    find_server_config_path,
    load_server_config,
    server_config_location,
)
from .server_updates import ServerUpdates
from .state_database_lock import (
    StateDatabaseInUseError,
    lock_state_database,
    record_lock_holder,
)
from .tunnel import CloudflaredTunnel, TunnelStatus
from .tunnel_config import (
    TunnelConfigError,
    TunnelSettings,
    preflight_tunnel_prerequisites,
    resolve_tunnel_settings,
    validate_tunnel_settings,
)
from .upgrade_restart import UpgradeRestartWatcher

# No-auth (auth-optional) mode must never bind a routable interface — an
# unauthenticated server reachable off-host is a security hole. Only loopback
# binds are permitted when no-auth mode is active.
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_DEFAULT_BIND_HOST = "127.0.0.1"
_DEFAULT_HITL_INTERVAL = 1


def _distribution_version() -> str:
    """The installed platform version (`installed_platform_version`).

    Read from installed package metadata rather than a hand-maintained constant, so
    `--version` can never drift from the version scripts/release.py stamps. A release install
    carries it on the `artalized` distribution, a development checkout on `artalized-server`,
    and a source run with no metadata at all reports "0.0.0+unknown".
    """
    return installed_platform_version("artalized-server")


# Release stage printed beside the version (REQ-PLATFORM-066): Artalized is a public beta,
# see doc/beta.md. Display-only -- `_distribution_version()` stays the bare version recorded
# in dev.json and compared by doctor's stale-server check.
RELEASE_STAGE = "beta"


def _version_string() -> str:
    """`--version` output (REQ-PLATFORM-041 AC-004): the distribution version with its
    release stage, plus the public add-on API major this server instance speaks, so an
    operator or the post-publish install verification can confirm both in one command."""
    return f"artalized-server {_distribution_version()} {RELEASE_STAGE} (public API major {PUBLIC_API_MAJOR})"


def _load_allowed_accounts(path: Path) -> frozenset[str]:
    try:
        text = path.read_text()
    except OSError as exc:
        raise SystemExit(f"ERROR: Cannot read --allowed-accounts-file {path}: {exc}") from exc
    return frozenset(
        line.strip()
        for line in text.splitlines()
        if line.strip() and not line.strip().startswith("#")
    )


def _resolve_dev_verifier_or_exit(
    fixture_path: Path | None,
    no_auth: bool,
    host: str,
    remote_access: bool,
) -> DevIdentityVerifier | None:
    """Build the dev identity verifier, or exit when the request is unsafe.

    The dev credential path exists so multi-identity surfaces -- governed add-on
    access above all -- are exercisable without two production Google accounts.
    It carries the same loopback-only guard as no-auth mode, and it refuses to
    coexist with it: no-auth accepts a caller presenting nothing and binds one
    shared anonymous session with no email claim, so combining the two would
    silently reinstate exactly the configuration in which a client can connect
    with no identity and no identity-derived gate can engage.
    """
    if fixture_path is None:
        return None
    if no_auth:
        raise SystemExit(
            "ERROR: --dev-identities cannot be combined with --no-auth. No-auth mode "
            "binds one shared anonymous session with no identity, so no identity-derived "
            "behaviour (add-on classification, allowlisting, grants) can engage. Drop "
            "--no-auth to authenticate with the fixture identities."
        )
    if host not in _LOOPBACK_HOSTS:
        raise SystemExit(
            f"ERROR: --dev-identities refuses to bind non-loopback host {host!r}. "
            f"Use a loopback host ({', '.join(sorted(_LOOPBACK_HOSTS))}) or drop "
            "--dev-identities and authenticate against the real identity provider."
        )
    if remote_access:
        raise SystemExit(
            "ERROR: --dev-identities cannot be combined with --remote-access. A tunnel makes "
            "the server reachable from the internet, where anyone could present a fixture "
            "identity. Drop --dev-identities to sign in with Google."
        )
    try:
        return load_dev_identities(fixture_path)
    except DevIdentityFixtureError as exc:
        raise SystemExit(f"ERROR: {exc}") from exc


def _resolve_dev_config_or_exit(
    cwd: Path,
    host: str,
    cli_port: int | None,
    cli_db: Path | None,
    config_dir: Path | None,
    log_path: Path | None,
) -> DevConfig:
    """Resolve dev config, translating DevConfigError into a process exit."""
    try:
        return resolve_dev_config(
            cwd=cwd,
            host=host,
            cli_port=cli_port,
            cli_db=cli_db,
            config_dir=config_dir,
            log_path=log_path,
        )
    except DevConfigError as exc:
        raise SystemExit(f"ERROR: {exc}") from exc


def _resolve_server_config_or_exit(cwd: Path, config_dir: Path | None) -> ServerConfig:
    """Load .artalized/server.json, translating ServerConfigError into a process exit."""
    try:
        server_config = load_server_config(find_server_config_path(cwd, config_dir))
        # Fail fast on a malformed history cap, threshold, analytics_min_sample,
        # replay_default_samples or replay_max_samples (or a replay default above its maximum) in
        # ~/.artalized/config.toml.
        load_history_settings()
    except (ServerConfigError, HistoryConfigError) as exc:
        raise SystemExit(f"ERROR: {exc}") from exc
    return server_config


class _StartupPolicy(NamedTuple):
    host: str
    hitl_interval: int
    owner_email: str | None
    owner_subject: str | None
    no_auth: bool
    auth_mode: AuthMode
    registration_policy: RegistrationPolicy
    registration_allowlist: frozenset[str] | None
    remote_access: bool


def _resolve_auth_mode(env_value: str | None, config: ServerConfig) -> AuthMode:
    """Apply env > server.json > built-in-default precedence for the auth mode.

    The auth mode is an operator-fixed deployment property, so it has no per-run
    CLI flag — only the ``ARTALIZED_AUTH_MODE`` environment override (highest
    precedence) and the ``server.json`` ``auth_mode`` key. An invalid env value
    raises ``AuthModeError`` so the caller can fail fast before bind.
    """
    if env_value is not None:
        return parse_auth_mode(env_value)
    if config.auth_mode is not None:
        return config.auth_mode
    return DEFAULT_AUTH_MODE


def _resolve_startup_policy(
    cli_host: str | None,
    cli_hitl_interval: int | None,
    cli_owner_email: str | None,
    cli_owner_subject: str | None,
    cli_auth: bool | None,
    env_auth_mode: str | None,
    config: ServerConfig,
    cli_remote_access: bool | None = None,
) -> _StartupPolicy:
    """Apply CLI > server.json > built-in-default precedence for scalar policy.

    Falsy ``cli_host`` ("" or None) falls through to server.json then the loopback
    default — an empty string would otherwise bind INADDR_ANY (all interfaces).
    ``cli_auth`` is the argparse ``BooleanOptionalAction`` dest for ``--auth``/
    ``--no-auth``: ``True`` forces auth on, ``False`` is ``--no-auth``, ``None``
    means the flag was not supplied (defer to ``config.no_auth``). The auth mode
    uses env > server.json > default (no CLI flag). ``cli_remote_access`` follows
    the same ``BooleanOptionalAction`` shape as ``cli_auth``, appended as a
    keyword-defaulted parameter so every existing positional caller keeps
    working unchanged.
    """
    host = cli_host or config.host or _DEFAULT_BIND_HOST
    hitl_interval = (
        cli_hitl_interval
        if cli_hitl_interval is not None
        else (config.hitl_interval if config.hitl_interval is not None else _DEFAULT_HITL_INTERVAL)
    )
    owner_email = cli_owner_email if cli_owner_email is not None else config.owner_email
    owner_subject = cli_owner_subject if cli_owner_subject is not None else config.owner_subject
    no_auth = (not cli_auth) if cli_auth is not None else config.no_auth
    auth_mode = _resolve_auth_mode(env_auth_mode, config)
    remote_access = cli_remote_access if cli_remote_access is not None else config.remote_access
    # The registration policy is an operator-fixed deployment property, so it has
    # no per-run CLI flag — it is sourced from server.json and falls back to the
    # owner-only default. Its allowlist is likewise server.json-only.
    registration_policy = (
        config.registration_policy
        if config.registration_policy is not None
        else DEFAULT_REGISTRATION_POLICY
    )
    return _StartupPolicy(
        host=host,
        hitl_interval=hitl_interval,
        owner_email=owner_email,
        owner_subject=owner_subject,
        no_auth=no_auth,
        auth_mode=auth_mode,
        registration_policy=registration_policy,
        registration_allowlist=config.registration_allowlist,
        remote_access=remote_access,
    )


logger = logging.getLogger(__name__)


def _resolve_personal_pack_source_or_exit(server_config: ServerConfig) -> None:
    """Resolve the personal pack source once and export it to every engine subprocess.

    Precedence (REQ-PACK-022): the `ARTALIZED_PERSONAL_PACK_SOURCE` environment
    variable, then `personal_pack_source` in `.artalized/server.json`, then the
    default `~/.artalized/packs/` derived from the home directory now. The answer
    is exported through the same variable so the server's own resolver and every
    engine subprocess it spawns read one source, as they do the platform's.

    A personal pack named like a first-party pack is refused here, before any
    socket is served; a source inside a project workspace is refused by
    `Server.start`, once the registered projects are known.
    """
    if not os.environ.get(PERSONAL_PACK_SOURCE_ENV_VAR, "").strip():
        if server_config.personal_pack_source is not None:
            os.environ[PERSONAL_PACK_SOURCE_ENV_VAR] = str(server_config.personal_pack_source)
    resolved = personal_pack_source()
    if resolved is not None:
        os.environ[PERSONAL_PACK_SOURCE_ENV_VAR] = str(resolved)
    try:
        validate_personal_packs()
    except PackResolutionError as error:
        print(f"artalized-server: {error}", file=sys.stderr)
        sys.exit(2)


def _describe_start_failure(error: OSError, host: str, port: int) -> str:
    """One line naming the failed start step and its remedy, in place of a traceback."""
    if error.errno == errno.EADDRINUSE:
        return (
            f"port {port} is already in use -- another artalized-server is probably running "
            "(stop it, or start this one with --port <free port>)"
        )
    if error.filename:
        return (
            f"cannot access {error.filename}: {error.strerror or error} -- "
            "fix the path or its permissions and start the server again"
        )
    return (
        f"cannot listen on {host}:{port}: {error.strerror or error} -- "
        "choose another address with --port, or check that the host allows binding it"
    )


def _announce_tunnel(state) -> None:
    print(f"Remote access tunnel: {state.url}")
    client_address = state.url.replace("wss://", "https://", 1)
    print(f"In the Artalized client, enter {client_address}", flush=True)


async def _start_tunnel(
    tunnel: CloudflaredTunnel, settings: TunnelSettings, origin_port: int
) -> None:
    """Spawn the managed cloudflared and report its address once it is up."""
    kind = "quick" if settings.quick else f"named '{settings.name}'"
    await tunnel.start()
    print(f"Managed tunnel: starting cloudflared ({kind}) -> 127.0.0.1:{origin_port}")
    state = await tunnel.wait_ready()
    if state.status is not TunnelStatus.UP:
        print(
            "Remote access tunnel: still starting; server.info will report the "
            "address once it is ready"
        )


def _lock_database_or_exit(db_path: Path) -> TextIO | None:
    """Lock the state database for this server, or exit when another live server uses it."""
    try:
        lock = lock_state_database(db_path)
    except StateDatabaseInUseError as error:
        print(f"artalized-server: {error}", file=sys.stderr)
        sys.exit(1)
    if lock is not None:
        record_lock_holder(lock, os.getpid())
    return lock


async def _start_or_exit(
    server: Server, pre_bound_socket: socket.socket | None, *, host: str, port: int
) -> None:
    """Start *server*, turning a refused personal pack source or a bind failure into a clean exit."""
    try:
        await server.start(pre_bound_socket=pre_bound_socket)
    except PackResolutionError as error:
        print(f"artalized-server: {error}", file=sys.stderr)
        sys.exit(2)
    except OSError as error:
        print(f"artalized-server: {_describe_start_failure(error, host, port)}", file=sys.stderr)
        sys.exit(1)


async def _run(
    host: str,
    dev_config: DevConfig,
    hitl_interval: int,
    allowed_accounts: frozenset[str] | None,
    allowed_origins: frozenset[str],
    owner_email: str | None,
    owner_subject: str | None,
    no_auth: bool,
    auth_mode: AuthMode,
    registration_policy: RegistrationPolicy,
    registration_allowlist: frozenset[str] | None,
    verifier: TokenVerifier | None,
    reload: bool,
    artalized_root: Path,
    remote_access: bool,
    tunnel_settings: TunnelSettings | None = None,
    cloudflared_path: Path | None = None,
    watchdog_integration: bool = False,
    restart_on_upgrade: bool = False,
    server_updates: ServerUpdates | None = None,
) -> None:
    # Operator-visible banner naming the active AI-tool credential mode. The
    # machine-readable record is the startup audit event emitted by Server.start.
    print(f"Auth mode: {auth_mode.value}")
    print(f"Registration policy: {registration_policy.value}")
    if registration_policy is RegistrationPolicy.ALLOWLISTED:
        count = len(registration_allowlist) if registration_allowlist is not None else 0
        print(f"Registration allowlist: {count} identity(ies) configured")
    if no_auth:
        print(
            "NO-AUTH MODE: authentication is OPTIONAL — anonymous sessions are accepted. "
            "Never enable --no-auth in production."
        )
    if isinstance(verifier, DevIdentityVerifier):
        print(
            f"DEV IDENTITIES: {len(verifier)} fixture identities replace the real identity "
            f"provider ({', '.join(verifier.emails)}). Authentication is still REQUIRED, but "
            "any caller knowing a fixture token authenticates as that identity. "
            "Never enable --dev-identities in production."
        )
    if allowed_accounts is not None:
        print(f"Allowed accounts: {len(allowed_accounts)} configured")
    else:
        print("Allowed accounts: none configured")
    print("Who may sign in besides the owner, and who is connected: artalized people list")
    if owner_email is not None:
        print(f"Workspace owner: {owner_email}")
    else:
        print("Workspace owner: decided by the owner subject, not by an email address")
    if owner_subject is not None:
        print(f"Workspace owner subject: {owner_subject}")
    else:
        print("Workspace owner subject: unset (remote callers cannot prove ownership)")
    if remote_access:
        print(
            "REMOTE ACCESS MODE: loopback connections are NOT trusted as the workspace "
            "owner -- every caller, including one on this machine, must authenticate and "
            "match the configured owner subject. Enable this only when a tunnel or mesh "
            "(see doc/remote-access.md) exposes this server beyond localhost, since such "
            "a mechanism forwards to loopback and would otherwise be silently trusted."
        )

    db_path = dev_config.state_db_path

    # REQ-SERVER-016 T4: production execution invokes the pipeline engine as a
    # subprocess (`artalized-engine run --run-id <id>`). The db_path is threaded so
    # the engine writes node_runs into the same SQLite file the server reads.
    #
    # REQ-SERVER-025: the `artalized` CLI is resolved lazily inside
    # `subprocess_pipeline_fn` (env var -> colocated pipeline venv -> interpreter
    # sibling -> PATH), which fails any unresolvable run with an actionable
    # error rather than a bare `[Errno 2]` / `subprocess_died`.
    #
    # The resolved sandbox mode is threaded explicitly (rather than left to be
    # inherited from this process's environment) so extension confinement is
    # part of the spawn contract: see `pipeline_fn._subprocess_env`.
    pipeline_fn = partial(
        subprocess_pipeline_fn,
        db_path=db_path,
        sandbox_mode=dev_config.sandbox_mode,
    )

    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    # REQ-CLI-011: ``admin_restart`` triggers ``on_restart_requested`` which
    # sets ``restart_after_shutdown`` and signals the stop event. After the
    # graceful shutdown completes we re-exec the current Python process with
    # the same argv, producing a full process restart without relying on an
    # external supervisor (per spec OQ-002: fixed-time deadline, no flag).
    restart_after_shutdown = {"value": False}

    def _request_restart() -> None:
        restart_after_shutdown["value"] = True
        loop.call_soon_threadsafe(stop.set)

    # ``--port 0`` on a non-first start carries no pre-bound socket; bind one now so
    # the OS-assigned port is known before the tunnel is told where to forward.
    if dev_config.pre_bound_socket is None and dev_config.port == 0:
        dev_config.pre_bound_socket, dev_config.port = _bind_free_port(host)

    # The origin port is known before start: a pre-bound socket carries the
    # OS-assigned port (``--port 0``), otherwise the configured one.
    tunnel: CloudflaredTunnel | None = None
    if tunnel_settings is not None and cloudflared_path is not None:
        origin_port = (
            dev_config.pre_bound_socket.getsockname()[1]
            if dev_config.pre_bound_socket is not None
            else dev_config.port
        )
        tunnel = CloudflaredTunnel(
            cloudflared_path,
            origin_port,
            name=tunnel_settings.name,
            hostname=tunnel_settings.hostname,
            quick=tunnel_settings.quick,
            credentials_file=tunnel_settings.credentials_file,
            on_ready=_announce_tunnel,
        )

    server = Server(
        db_path=db_path,
        host=host,
        port=dev_config.port,
        hitl_interval=hitl_interval,
        pipeline_fn=pipeline_fn,
        allowed_accounts=allowed_accounts,
        allowed_origins=allowed_origins,
        owner_email=owner_email,
        owner_subject=owner_subject,
        on_restart_requested=_request_restart,
        no_auth=no_auth,
        auth_mode=auth_mode,
        registration_policy=registration_policy,
        registration_allowlist=registration_allowlist,
        dev_workspace_path=dev_config.workspace_path,
        verifier=verifier,
        artalized_root=artalized_root,
        trust_loopback=not remote_access,
        tunnel_state=tunnel.state if tunnel is not None else None,
        watchdog_integration=watchdog_integration,
        server_updates=server_updates,
    )

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    # Before the start, which ends the runs a dead server left behind in this database.
    database_lock = _lock_database_or_exit(db_path)
    await _start_or_exit(server, dev_config.pre_bound_socket, host=host, port=dev_config.port)
    print(f"Artalized server running on ws://{host}:{dev_config.port}", flush=True)
    _record_runtime_identity(dev_config)
    # Without sign-in there is nothing to let the owner's programs in for.
    credential_path = None if no_auth else local_credential_path(dev_config.port)
    if credential_path is not None:
        try:
            server.accept_local_credential(write_local_credential(credential_path))
        except OSError as error:
            print(
                f"warning: could not write {credential_path} ({error}); in remote-access mode the "
                "`artalized` command cannot sign in on this computer"
            )
    if dev_config.log_path is not None:
        print(f"Server log: {dev_config.log_path}")

    if tunnel is not None and tunnel_settings is not None:
        await _start_tunnel(tunnel, tunnel_settings, origin_port)

    # REQ-SERVER-003: dev-only hot-reload. On any .py change under the server
    # source tree the watcher triggers the same graceful restart path as the
    # admin `restart` endpoint — active WebSocket connections are closed cleanly
    # before the process re-executes with the original argv (which still carries
    # --reload, so hot-reload persists across reloads). Never enabled without
    # --reload, so a production start neither watches nor reloads.
    reload_watcher = SourceReloadWatcher(on_reload=_request_restart) if reload else None
    if reload_watcher is not None:
        reload_watcher.start()

    # REQ-PLATFORM-078: a registered service restarts itself onto an upgraded package once no
    # pipeline is running, because `uv tool upgrade` runs no artalized code to restart it.
    upgrade_watch_task: asyncio.Task | None = None
    if restart_on_upgrade:
        upgrade_watcher = UpgradeRestartWatcher(
            running_version=_distribution_version(),
            read_installed_version=_distribution_version,
            has_active_run=server.has_running_pipelines,
            on_upgrade=_request_restart,
            upgrade_in_progress=server.upgrade_in_progress,
        )
        upgrade_watch_task = asyncio.create_task(upgrade_watcher.run())

    await stop.wait()

    print("Shutting down...")
    if upgrade_watch_task is not None:
        upgrade_watch_task.cancel()
    if reload_watcher is not None:
        reload_watcher.stop()
    if tunnel is not None:
        try:
            await tunnel.stop()
        except Exception:
            logger.exception("Failed to stop the managed tunnel cleanly")
    if credential_path is not None:
        remove_local_credential(credential_path)
    await server.stop()
    if database_lock is not None:
        database_lock.close()
    _after_shutdown(dev_config, restarting=restart_after_shutdown["value"])

    if restart_after_shutdown["value"]:
        print("Restart requested — re-executing process")
        # Re-exec the same entrypoint the server is launched with (`python -m
        # artalized_server ...`). The original flags are preserved via argv, so a
        # restart triggered under --reload comes back up with hot-reload still on.
        os.execv(sys.executable, [sys.executable, "-m", __package__, *sys.argv[1:]])


def _build_server_updates(config_dir: Path | None) -> ServerUpdates:
    """The update check of this server, for the version it started with.

    Called once the dev configuration is resolved, which creates the ``.artalized`` directory of
    a newly pinned workspace.
    """
    workspace_settings = server_config_location(Path.cwd(), config_dir)
    settings_files = [_REGISTERED_SERVICE_CONFIG_PATH]
    if workspace_settings is not None:
        settings_files.append(workspace_settings)
    return ServerUpdates(
        running_version=_distribution_version(),
        settings_files=settings_files,
        upgrade_directory=_REGISTERED_SERVICE_CONFIG_PATH.parent / UPGRADE_DIRECTORY,
    )


def _record_runtime_identity(dev_config: DevConfig) -> None:
    """Persist this process's version, pid, start time and install location to dev.json.

    Runs on every start (a restart re-execs into ``main``, so it re-records). A
    workspace-pinned service additionally publishes its endpoint and workspace into the
    registered-service record (REQ-PLATFORM-072); an unpinned one withdraws any such
    publication a previous pinned install left behind.
    """
    if dev_config.config_path is None:
        return
    try:
        _publish_service_endpoint(dev_config)
        record_server_runtime(
            dev_config.config_path,
            version=_distribution_version(),
            pid=os.getpid(),
            started_at=datetime.now(UTC),
            install_path=Path(__file__).resolve().parent.parent,
        )
    except (OSError, ValueError) as exc:
        print(f"warning: could not record server runtime in {dev_config.config_path}: {exc}")


def _after_shutdown(dev_config: DevConfig, *, restarting: bool) -> None:
    """Withdraw this server's pin on a final shutdown; a restart keeps it.

    A restart re-execs with the same pid and re-publishes on start, so the pin stays.
    """
    if not restarting:
        _withdraw_service_endpoint(dev_config)


def _withdraw_service_endpoint(dev_config: DevConfig) -> None:
    """Remove this pinned server's own pin from the record; never raises."""
    if dev_config.pinned_workspace is None:
        return
    try:
        withdraw_pinned_endpoint(dev_config.port, os.getpid())
    except (OSError, ValueError) as exc:
        print(
            f"warning: could not withdraw pinned endpoint from the registered-service record: {exc}"
        )


def _publish_service_endpoint(dev_config: DevConfig) -> None:
    """Publish or withdraw the pinned-service record entries for this start."""
    if dev_config.pinned_workspace is not None:
        publish_pinned_endpoint(dev_config.pinned_workspace, dev_config.port, os.getpid())
    elif (
        dev_config.config_path is not None
        and dev_config.config_path.name == _REGISTERED_SERVICE_CONFIG_PATH.name
    ):
        clear_pinned_endpoint(dev_config.config_path)


def _build_parser() -> argparse.ArgumentParser:
    """Construct the server CLI argument parser.

    Kept separate from :func:`main` so the flag surface (defaults, opt-in
    behaviour) is unit-testable without spawning a process or binding a socket.
    """
    parser = argparse.ArgumentParser(description="Artalized server")
    parser.add_argument(
        "--version",
        action="version",
        version=_version_string(),
    )
    parser.add_argument(
        "--host",
        default=None,
        help=(
            "Bind address. Overrides 'host' in .artalized/server.json. "
            "Defaults to 127.0.0.1 when set in neither."
        ),
    )
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help=(
            "WebSocket port. Overrides the value in .artalized/dev.json for this run only "
            "(transient — not written back). Defaults to 8765 when no dev.json is present."
        ),
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=None,
        help=(
            "SQLite state DB path. Overrides the value in .artalized/dev.json for this run "
            "only (transient — not written back). Defaults to ~/.artalized/state.db when no "
            "dev.json is present."
        ),
    )
    parser.add_argument(
        "--config-dir",
        type=Path,
        default=None,
        metavar="PATH",
        help=(
            "Directory to use as the anchor for locating .artalized/dev.json and "
            "server.json. When omitted the server walks up from the current working "
            "directory. This flag cannot itself live in server.json (it points at it)."
        ),
    )
    parser.add_argument(
        "--hitl-interval",
        type=int,
        default=None,
        help=(
            "HitL polling interval in seconds. Overrides 'hitl_interval' in "
            ".artalized/server.json. Defaults to 1 when set in neither."
        ),
    )
    parser.add_argument(
        "--allowed-accounts-file",
        type=Path,
        default=None,
        metavar="PATH",
        help="Path to a plain-text file of allowed email addresses (one per line). "
        "Overrides 'allowed_accounts' in .artalized/server.json. When set in "
        "neither, any verified Google identity is accepted.",
    )
    parser.add_argument(
        "--owner-email",
        type=str,
        default=None,
        metavar="EMAIL",
        help=(
            "Email of the workspace owner. Overrides 'owner_email' in "
            ".artalized/server.json. When set, admin lifecycle endpoints "
            "(`artalized server reload|restart`) reject any session whose verified "
            "email does not match. Defaults to unrestricted."
        ),
    )
    parser.add_argument(
        "--owner-subject",
        type=str,
        default=None,
        metavar="SUBJECT",
        help=(
            "Google subject (sub claim) of the workspace owner. Overrides "
            "'owner_subject' in .artalized/server.json. A non-localhost caller "
            "is treated as the workspace owner only when its authenticated "
            "subject matches this value; localhost connections are always the "
            "owner. Gates allowlist and multi-user-write mutations. Defaults to "
            "unset (remote callers cannot prove ownership)."
        ),
    )
    parser.add_argument(
        "--auth",
        action=argparse.BooleanOptionalAction,
        default=None,
        help=(
            "--no-auth makes sign-in OPTIONAL: connections are accepted without a "
            "verified Google identity (anonymous sessions), so the autonomous e2e "
            "test runner and demo prerequisite scripts can drive the server with no "
            "prior UI login. --auth forces authentication on. Overrides 'no_auth' in "
            ".artalized/server.json. --no-auth refuses to bind a non-loopback host. "
            "Never use --no-auth in production."
        ),
    )
    parser.add_argument(
        "--remote-access",
        action=argparse.BooleanOptionalAction,
        default=None,
        help=(
            "Declares that this server is exposed beyond localhost through a tunnel "
            "or mesh (Cloudflare Tunnel, Tailscale, plain WireGuard -- see "
            "doc/remote-access.md). Every such mechanism forwards the remote "
            "connection to loopback on this side, making a tunnelled caller "
            "indistinguishable from a genuine local process by address alone, so "
            "--remote-access disables the automatic loopback-owner-trust shortcut "
            "everywhere it is consulted: every caller, local or remote, must "
            "authenticate and match --owner-subject. Refuses to start combined with "
            "--no-auth, and refuses to start without --owner-subject configured. "
            "Overrides 'remote_access' in .artalized/server.json."
        ),
    )
    parser.add_argument(
        "--tunnel",
        choices=sorted(VALID_TUNNEL_PROVIDERS),
        default=None,
        help=(
            "Manage a Cloudflare Tunnel for this server (REQ-PLATFORM-050). Requires "
            "--remote-access. The default is a named tunnel (--tunnel-name plus "
            "--tunnel-hostname); a quick tunnel is opt-in via --tunnel-quick. "
            "Overrides 'tunnel' in .artalized/server.json. See doc/remote-access.md."
        ),
    )
    parser.add_argument(
        "--tunnel-name",
        default=None,
        metavar="NAME",
        help=(
            "Name of the persistent Cloudflare tunnel to run. Overrides 'tunnel_name' "
            "in .artalized/server.json. See doc/remote-access.md."
        ),
    )
    parser.add_argument(
        "--tunnel-hostname",
        default=None,
        metavar="HOST",
        help=(
            "Public hostname routed to the named tunnel. Overrides 'tunnel_hostname' "
            "in .artalized/server.json. See doc/remote-access.md."
        ),
    )
    parser.add_argument(
        "--tunnel-quick",
        action=argparse.BooleanOptionalAction,
        default=None,
        help=(
            "Opt in to an ephemeral trycloudflare.com quick tunnel instead of a named "
            "one (the default is a named tunnel). Overrides 'tunnel_quick' in "
            ".artalized/server.json. See doc/remote-access.md."
        ),
    )
    parser.add_argument(
        "--tunnel-credentials-file",
        default=None,
        metavar="PATH",
        help=(
            "Credentials file of the named tunnel. Overrides 'tunnel_credentials_file' "
            "in .artalized/server.json. See doc/remote-access.md."
        ),
    )
    parser.add_argument(
        "--dev-identities",
        dest="dev_identities",
        type=Path,
        default=None,
        metavar="PATH",
        help=(
            "Development only: verify id_tokens against a local JSON fixture instead of "
            "the real identity provider, so surfaces needing several distinct identities "
            "at once (governed add-on access above all) can be exercised without "
            "production accounts. Fixture shape: "
            '{"identities": [{"token": ..., "sub": ..., "email": ...}, ...]}, at '
            "least two distinct identities. Authentication stays REQUIRED: this replaces "
            "the credential, it does not waive it, so it is refused together with "
            "--no-auth and refuses to bind a non-loopback host. Reported in `server.info` "
            "as `dev_identities`. CLI-only, never read from server.json. Never use "
            "--dev-identities in production."
        ),
    )
    parser.add_argument(
        "--artalized-root",
        type=Path,
        default=None,
        help=(
            "Directory holding the source `packs/` tree the server installs packs "
            "from. Defaults to the pack source the installed platform ships, or the "
            "`packs/` found above the server's own installation. The "
            "server refuses to start when no pack "
            "source resolves. Checkout flows pass this flag (or set "
            "ARTALIZED_PACK_SOURCE), as scripts/start-server.sh and demo/launch.sh do."
        ),
    )
    parser.add_argument(
        "--reload",
        action="store_true",
        help=(
            "Development only: automatically restart the server whenever any .py "
            "file under the server source tree changes and is saved. Off by "
            "default — production starts without it and never watches or reloads. "
            "Uses the watchdog file-watching library and reuses the graceful "
            "restart path, so active WebSocket connections are closed cleanly "
            "before the process re-executes. Never use --reload in production."
        ),
    )
    parser.add_argument(
        "--restart-on-upgrade",
        dest="restart_on_upgrade",
        action="store_true",
        help=(
            "Restart this server onto the installed version once it differs from the version "
            "the server started with and no pipeline is running (re-executes the process "
            "through the graceful restart path; never interrupts a run). The registered user "
            "service passes it, because `uv tool upgrade artalized` runs no artalized code."
        ),
    )
    return parser


def _enter_server_group() -> None:
    """Make room for a control group per step, before anything else is started.

    The server runs either way: without control groups a configured memory limit caps the address
    space of each process of a step.
    """
    refusal = enter_server_group()
    if refusal is None:
        logger.info("Every step gets a control group of its own.")
    else:
        # Without a memory limit nothing works differently, so a first start need not mention it.
        has_memory_limit = bool(os.environ.get(SANDBOX_MEMORY_MB_ENV_VAR, "").strip())
        level = logging.WARNING if has_memory_limit else logging.DEBUG
        logger.log(
            level,
            "Steps get no control group of their own, because %s. A memory limit, if one is set, "
            "caps the address space of each process of a step instead of the memory it uses. "
            "`artalized doctor` says what to change.",
            refusal,
        )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    # Suppress known-harmless websockets infrastructure noise:
    # - InvalidMessage: non-HTTP probe (health-check, port scanner, TCP keepalive)
    # - ConnectionClosedError: client disconnected without a clean WS close frame
    # Application-level errors surface through the `artalized_server.api` logger, not this one.
    logging.getLogger("websockets.server").setLevel(logging.CRITICAL)

    args = _build_parser().parse_args()

    # Fail fast: no pack source means nothing else about startup can succeed.
    try:
        artalized_root = resolve_artalized_root(args.artalized_root)
    except ArtalizedRootError as error:
        print(f"artalized-server: {error}", file=sys.stderr)
        sys.exit(2)

    # Operator policy from .artalized/server.json (host, hitl_interval,
    # allowed_accounts, owner_email, no_auth). CLI flags override these per-run.
    server_config = _resolve_server_config_or_exit(Path.cwd(), args.config_dir)

    # Precedence: CLI > server.json > built-in default (REQ-PIPELINE-044 AC-010,
    # review finding #4). --auth/--no-auth overrides server.json 'no_auth'.
    # The auth mode follows ARTALIZED_AUTH_MODE env > server.json > default; an
    # invalid env value aborts startup (Fail Fast at Startup).
    try:
        (
            host,
            hitl_interval,
            owner_email,
            owner_subject,
            no_auth,
            auth_mode,
            registration_policy,
            registration_allowlist,
            remote_access,
        ) = _resolve_startup_policy(
            args.host,
            args.hitl_interval,
            args.owner_email,
            args.owner_subject,
            args.auth,
            os.environ.get(AUTH_MODE_ENV_VAR),
            server_config,
            args.remote_access,
        )
    except AuthModeError as exc:
        raise SystemExit(f"ERROR: {exc}") from exc

    allowed_accounts: frozenset[str] | None
    if args.allowed_accounts_file is not None:
        allowed_accounts = _load_allowed_accounts(args.allowed_accounts_file)
    else:
        allowed_accounts = server_config.allowed_accounts

    # Safety guard: an auth-optional server must stay loopback-only.
    if no_auth and host not in _LOOPBACK_HOSTS:
        raise SystemExit(
            f"ERROR: no-auth mode (auth-optional) refuses to bind non-loopback host {host!r}. "
            f"Use a loopback host ({', '.join(sorted(_LOOPBACK_HOSTS))}) or enable auth (--auth)."
        )

    # Safety guards for remote-access mode (REQ-PLATFORM-045 AC-004): disabling
    # loopback-owner-trust is only safe when there is another way to prove
    # ownership. Fail fast, before any socket bind, rather than silently
    # serving remote connections with no way to gate them.
    if remote_access and no_auth:
        raise SystemExit(
            "ERROR: --remote-access refuses to combine with no-auth mode. Remote-access "
            "mode disables the loopback-owner-trust shortcut specifically because a "
            "tunnelled connection is indistinguishable from a true local one; no-auth "
            "mode would then grant anonymous access to anyone reaching the tunnel with "
            "no credential at all. Enable auth (--auth) or drop --remote-access."
        )
    if remote_access and owner_subject is None:
        raise SystemExit(
            "ERROR: --remote-access requires --owner-subject to be configured. Without "
            "it, no caller -- including the operator connecting locally -- could ever be "
            "recognised as the workspace owner once loopback trust is disabled."
        )

    # Managed-tunnel preflight (REQ-PLATFORM-050 AC-002/AC-003/AC-005): every
    # refusal happens before any socket is bound.
    try:
        tunnel_settings = resolve_tunnel_settings(
            server_config,
            cli_tunnel=args.tunnel,
            cli_name=args.tunnel_name,
            cli_hostname=args.tunnel_hostname,
            cli_quick=args.tunnel_quick,
            cli_credentials_file=args.tunnel_credentials_file,
        )
        cloudflared_path: Path | None = None
        if tunnel_settings is not None:
            validate_tunnel_settings(tunnel_settings, remote_access=remote_access)
            cloudflared_path = preflight_tunnel_prerequisites(tunnel_settings, home=Path.home())
    except TunnelConfigError as exc:
        raise SystemExit(f"ERROR: {exc}") from exc

    verifier: TokenVerifier = _resolve_dev_verifier_or_exit(
        args.dev_identities, no_auth, host, remote_access
    ) or GoogleTokenVerifier(
        (ARTALIZED_GOOGLE_CLIENT_ID, *server_config.additional_google_client_ids)
    )

    # Resolve per-worktree session config (may pre-bind a socket).
    dev_config = _resolve_dev_config_or_exit(
        cwd=Path.cwd(),
        host=host,
        cli_port=args.port,
        cli_db=args.db,
        config_dir=args.config_dir,
        log_path=resolve_log_path(),
    )

    for source_line in describe_value_sources(dev_config):
        print(source_line)
    if dev_config.pinned_workspace is not None:
        print(f"Config: pinned to workspace {dev_config.pinned_workspace}")

    # Sandbox-mode precedence (arch-005) is already resolved by
    # `resolve_dev_config`: `dev_config.sandbox_mode` is the ambient
    # ARTALIZED_SANDBOX when this process was started with one, else the
    # persisted, discoverable dev.json default. It reaches every engine
    # subprocess as an explicit argument of spawning one
    # (`pipeline_fn.subprocess_pipeline_fn`'s `sandbox_mode`, threaded through
    # the `partial` in `_run`), not by mutating this process's environment and
    # relying on inheritance.
    #
    # The export below is for the server's own in-process readers of the
    # variable and for any child that is not the engine spawn path, so a mode
    # that came only from dev.json is still visible ambiently.
    if not os.environ.get(SANDBOX_MODE_ENV_VAR, "").strip() and dev_config.sandbox_mode:
        os.environ[SANDBOX_MODE_ENV_VAR] = dev_config.sandbox_mode

    # One pack source for the whole stack: the server resolves first-party packs
    # from it, and every engine subprocess it spawns inherits the same answer
    # through the environment. Without this, `--artalized-root` would steer only
    # the installs the server drives while the engine resolved pack content from
    # wherever its own module happened to sit.
    #
    # The export is conditional because it is an override, not a default. An
    # installed platform carries its packs inside `artalized-packs`, which both
    # halves already find on their own; exporting `<cwd>/packs` unconditionally
    # would point them at a directory that does not exist there and suppress the
    # shipped copy in the server and in every engine subprocess it spawns.
    if args.artalized_root is not None:
        os.environ[PACK_SOURCE_ENV_VAR] = str(artalized_root / PACK_SOURCE_DIRNAME)

    _resolve_personal_pack_source_or_exit(server_config)

    _enter_server_group()

    asyncio.run(
        _run(
            host,
            dev_config,
            hitl_interval,
            allowed_accounts,
            server_config.allowed_origins,
            owner_email,
            owner_subject,
            no_auth,
            auth_mode,
            registration_policy,
            registration_allowlist,
            verifier,
            args.reload,
            artalized_root,
            remote_access,
            tunnel_settings,
            cloudflared_path,
            server_config.watchdog_integration,
            args.restart_on_upgrade,
            _build_server_updates(args.config_dir),
        )
    )


if __name__ == "__main__":
    main()
