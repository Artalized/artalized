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

import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

from artalized_cli.dev_server_discovery import (
    discover_dev_server_url,
    find_workspace_root,
    resolve_registered_service,
)
from artalized_cli.run_mode import (
    CONFIG_KEY as _RUN_MODE_KEY,
)
from artalized_cli.run_mode import (
    CONFIG_SECTION as _RUN_MODE_SECTION,
)
from artalized_cli.run_mode import validate_run_mode

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover — Python < 3.11 fallback
    import tomli as tomllib  # type: ignore[no-redef]

_DEFAULT_SERVER_URL = "ws://127.0.0.1:8765"
_CONFIG_PATH = Path.home() / ".artalized" / "config.toml"

# Highest-precedence explicit override. Discovery is authoritative over the static
# per-user config precisely because that config goes stale, but a user running two
# servers, or debugging against a deliberately pinned port, needs a way to say where
# to connect that no ambient `dev.json` can overrule.
ENV_SERVER_URL = "ARTALIZED_SERVER_URL"

# Machine-readable tokens naming which layer of the precedence chain supplied
# ``Config.server_url``. Reported to the user so a resolution that diverges from
# what they configured is visible rather than silent.
SERVER_URL_SOURCE_ENV = "environment"
SERVER_URL_SOURCE_DEV_JSON = "dev.json"
SERVER_URL_SOURCE_REGISTERED_SERVICE = "registered-service"
SERVER_URL_SOURCE_CONFIG_FILE = "config.toml"
SERVER_URL_SOURCE_DEFAULT = "default"

_SERVER_URL_SOURCE_LABELS: dict[str, str] = {
    SERVER_URL_SOURCE_ENV: f"${ENV_SERVER_URL}",
    SERVER_URL_SOURCE_DEV_JSON: ".artalized/dev.json",
    SERVER_URL_SOURCE_REGISTERED_SERVICE: "registered service (~/.artalized/registered-service.json)",
    SERVER_URL_SOURCE_CONFIG_FILE: "~/.artalized/config.toml",
    SERVER_URL_SOURCE_DEFAULT: "built-in default",
}

# The CLI connects to a running server. When no session_token is configured
# in [auth].session_token, the CLI reports a clear error instructing the user
# to authenticate through the UI first or provide a token.
_DEFAULT_SESSION_TOKEN: str | None = None

# AC-001: string-based localhost check. DNS resolution is intentionally not
# consulted — remote administrators reach the CLI via SSH port-forwarding,
# which still appears as a literal localhost address on the CLI side.
_ALLOWED_LOCALHOST_HOSTS: frozenset[str] = frozenset({"127.0.0.1", "::1", "localhost"})


def user_config_path() -> Path:
    """Return the per-user config file path, resolved at call time so tests can pin it."""
    return _CONFIG_PATH


class UserConfigError(ValueError):
    """Base for every rejection of the per-user ``~/.artalized/config.toml``.

    Carries a machine-readable ``code`` so the dispatcher can format the
    structured ``error[<code>]: <message>`` envelope uniformly, whatever the
    specific validation that failed.
    """

    code: str = "invalid_config"


class RemoteHostNotAllowedError(UserConfigError):
    """Raised when a configured server URL points to a non-localhost host.

    The CLI is local-host-only per REQ-CLI-008. The exception carries a
    machine-readable code (`non_localhost_address`) and a human-readable
    message so callers can format both structured and console output.
    """

    code: str = "non_localhost_address"

    def __init__(self, host: str | None, url: str) -> None:
        self.host = host
        self.url = url
        allowed = ", ".join(sorted(_ALLOWED_LOCALHOST_HOSTS))
        message = (
            f"server URL must use a localhost host (got {host!r} from {url!r}); "
            f"allowed hosts: {allowed}"
        )
        super().__init__(message)


class InvalidCatalogUrlError(UserConfigError):
    """Raised when a configured ``catalog.url`` is not an HTTPS (or localhost) URL.

    The catalog is a remote discovery service, so unlike the server URL it is
    not held to the localhost allowlist -- but it must be HTTPS, because the
    origin and digest it returns are what later gets pinned in a workspace
    declaration. A plain-HTTP catalog is accepted only on a localhost host, the
    shape a test or local catalog takes.
    """

    code: str = "invalid_catalog_url"

    def __init__(self, url: object, origin: str) -> None:
        self.url = url
        self.origin = origin
        super().__init__(
            f"catalog.url in {origin} must be an https URL (http only for a localhost "
            f"catalog); got {url!r}"
        )


class InvalidRunModeConfigError(UserConfigError):
    """Raised when ``[cli] default_run_mode`` names something other than a mode.

    Wraps the shared run-mode validation so a bad value in the per-user config
    is reported with the same structured envelope as any other user-config
    rejection, and — like every other config error — fails before a run is
    submitted rather than mid-invocation.
    """

    code: str = "invalid_run_mode"


class NoServerEndpointResolvedError(UserConfigError):
    """Raised when no layer of the precedence chain resolves a server endpoint.

    AC-004: previously, when the environment override, ``.artalized/dev.json``
    discovery, and an explicit per-user ``config.toml`` entry all came up empty,
    the CLI fell through to the hardcoded ``_DEFAULT_SERVER_URL`` and dialled it
    silently — a port that, most of the time, nothing is listening on. This
    error fails fast before any connection attempt, naming the workspace that
    was searched and how to start a server for it.
    """

    code: str = "no_server_endpoint"

    def __init__(self, location: str) -> None:
        self.location = location
        message = (
            f"no Artalized server endpoint could be resolved for {location}; "
            "start one with `artalized-server` (in another terminal; from a checkout, "
            "`./scripts/start-server.sh` or `demo/launch.sh`), "
            "install the registered service (`artalized server install`), or "
            f"set ${ENV_SERVER_URL}, or add [server] url to "
            f"{_SERVER_URL_SOURCE_LABELS[SERVER_URL_SOURCE_CONFIG_FILE]}; "
            "`artalized doctor` shows what was tried"
        )
        super().__init__(message)


@dataclass(frozen=True)
class Config:
    """Resolved per-user CLI configuration.

    ``default_run_mode`` is this machine's opinion on whether ``artalized run``
    blocks or returns immediately, or ``None`` when the user expresses none. It
    overrides the project layer: the run mode is an invocation-context concern
    owned by whoever is typing.

    ``server_url_source`` names which layer of the precedence chain supplied
    ``server_url``, so the CLI can tell the user where it is connecting *from*
    instead of silently resolving somewhere other than they configured.

    ``catalog_url`` is this machine's ``[catalog] url`` (REQ-CLI-036), or ``None``
    when it names none; ``artalized pack add`` falls back to the built-in default
    and lets a workspace's project config override both.
    """

    server_url: str = _DEFAULT_SERVER_URL
    session_token: str | None = _DEFAULT_SESSION_TOKEN
    default_run_mode: str | None = None
    server_url_source: str = SERVER_URL_SOURCE_DEFAULT
    workspace_path: str | None = None
    catalog_url: str | None = None


def describe_resolution(config: "Config") -> str:
    """Return one line naming the server and workspace a config resolved, and from where.

    REQ-PLATFORM-072: the client states what it resolved so a surprising target is
    visible instead of silently being whichever workspace happened to be discovered.
    """
    workspace = config.workspace_path if config.workspace_path else "none resolved"
    return (
        f"Resolved server {config.server_url} for workspace {workspace} "
        f"(source: {describe_server_url_source(config.server_url_source)})"
    )


def _resolved_workspace(
    source: str, start: Path | None, pinned_workspace: str | None
) -> str | None:
    """Name the workspace behind the layer that supplied the server URL, when it has one."""
    if source == SERVER_URL_SOURCE_DEV_JSON:
        origin = Path.cwd() if start is None else start
        try:
            root = find_workspace_root(origin.resolve())
        except OSError:
            return None
        return str(root) if root is not None else None
    if source == SERVER_URL_SOURCE_REGISTERED_SERVICE:
        return pinned_workspace
    return None


def validate_localhost_url(url: str) -> str:
    """Return ``url`` unchanged if its host is one of the allowed localhost
    strings; raise :class:`RemoteHostNotAllowedError` otherwise.

    The check is intentionally string-based (per AC-001 / OQ-001 resolution):
    only the literal input hostnames ``127.0.0.1``, ``::1``, and ``localhost``
    are accepted. Other inputs that happen to resolve to a loopback address
    are rejected.
    """
    parsed = urlparse(url)
    host = parsed.hostname
    if host is None or host not in _ALLOWED_LOCALHOST_HOSTS:
        raise RemoteHostNotAllowedError(host=host, url=url)
    return url


def validate_catalog_url(url: object, origin: str) -> str:
    """Return ``url`` (trailing slash dropped) when it is a usable catalog URL, else raise.

    HTTPS is required; plain HTTP is accepted only for a localhost host. The
    catalog URL is deliberately *not* subject to the server-URL localhost
    allowlist: the catalog is a public service, not the local server.
    ``origin`` names the config file the value came from.
    """
    if not isinstance(url, str) or not url.strip():
        raise InvalidCatalogUrlError(url, origin)
    parsed = urlparse(url.strip())
    is_https = parsed.scheme == "https" and bool(parsed.hostname)
    is_local_http = parsed.scheme == "http" and parsed.hostname in _ALLOWED_LOCALHOST_HOSTS
    if not (is_https or is_local_http):
        raise InvalidCatalogUrlError(url, origin)
    return url.strip().rstrip("/")


def describe_server_url_source(source: str) -> str:
    """Return a human-readable name for a ``Config.server_url_source`` token."""
    return _SERVER_URL_SOURCE_LABELS.get(source, source)


def _describe_unresolved_location(start: Path | None) -> str:
    """Return the workspace path (or invocation directory) named in the fail-fast diagnostic.

    Prefers the git workspace root discovery already walks up to, so the diagnostic names
    the same directory a `.artalized/dev.json` would have to live under to be found; falls
    back to the raw invocation directory when it is not inside a git workspace at all.
    """
    origin = Path.cwd() if start is None else start
    try:
        origin = origin.resolve()
    except OSError:
        return str(origin)
    workspace_root = find_workspace_root(origin)
    return str(workspace_root) if workspace_root is not None else str(origin)


def _resolve_server_url(
    configured_url: str,
    configured_source: str,
    start: Path | None,
    *,
    force_registered: bool = False,
    registered_service_config_path: Path | None = None,
) -> tuple[str, str, str | None]:
    """Return the ``(url, source, pinned_workspace)`` to connect to, highest layer first.

    ``pinned_workspace`` is the workspace behind the registered-service layer's URL when
    that layer chose a workspace-pinned service's endpoint, else ``None``.

    The chain is: an explicit ``ARTALIZED_SERVER_URL`` override, then a
    ``.artalized/dev.json`` discovered within the invocation's workspace, then the
    registered service's published per-user record, then an explicit ``[server] url``
    configured in the per-user ``config.toml``.

    Discovery outranks ``config.toml`` because that file is written once and never
    synced, so a stale value there would otherwise shadow the server that is actually
    running. The environment override outranks discovery in turn, so a user running two
    servers — or pinning a port deliberately — is never forced to delete an ambient
    ``dev.json`` to be heard.

    REQ-PLATFORM-049 (AC-003): the registered service's per-user record is consulted
    automatically whenever no project ``dev.json`` was discovered — this is what lets a
    client invoked outside any project workspace connect with no environment variable
    set by hand. A pinned endpoint published there that nothing answers on is stale (the
    pinned server was killed before it could withdraw it), so the record's own ``port``
    is used instead. REQ-PLATFORM-049 (AC-004): ``force_registered`` (the CLI's explicit
    ``--registered`` instruction) skips the ``dev.json`` lookup entirely, so a caller
    inside a project workspace that runs its own dev server can still address the
    registered service instead.

    AC-004: when none of these layers applies — no override, no discovered ``dev.json``
    or registered-service record, and no explicit ``config.toml`` entry
    (``configured_source`` still the built-in default) — this raises
    :class:`NoServerEndpointResolvedError` instead of silently falling back to the
    hardcoded default URL, so an unresolvable workspace fails before any network
    attempt rather than dialling a port nothing is listening on.
    """
    override = os.environ.get(ENV_SERVER_URL, "").strip()
    if override:
        return validate_localhost_url(override), SERVER_URL_SOURCE_ENV, None

    if not force_registered:
        discovered = discover_dev_server_url(start)
        if discovered is not None:
            return validate_localhost_url(discovered), SERVER_URL_SOURCE_DEV_JSON, None

    registered = resolve_registered_service(registered_service_config_path)
    if registered is not None:
        return (
            validate_localhost_url(registered.url),
            SERVER_URL_SOURCE_REGISTERED_SERVICE,
            registered.pinned_workspace,
        )

    if configured_source == SERVER_URL_SOURCE_CONFIG_FILE:
        return configured_url, configured_source, None

    raise NoServerEndpointResolvedError(_describe_unresolved_location(start))


def load_config(
    path: Path = _CONFIG_PATH,
    *,
    start: Path | None = None,
    force_registered: bool = False,
    registered_service_config_path: Path | None = None,
) -> Config:
    """Load configuration from a TOML file. Returns defaults when the file is missing.

    The resolved ``server_url`` is validated against the localhost allowlist regardless
    of input source; a non-localhost host raises :class:`RemoteHostNotAllowedError`. When
    no layer of the precedence chain resolves a server endpoint — no ``dev.json`` or
    registered-service record discovered, no ``ARTALIZED_SERVER_URL``, and no explicit
    ``[server] url`` in ``path`` — this raises :class:`NoServerEndpointResolvedError`
    (AC-004) rather than falling back to the hardcoded default.

    ``start`` is the directory the dev-server discovery walk begins from, defaulting to
    the invocation directory. Tests pin it to keep resolution independent of where
    pytest happens to run. ``force_registered`` is the CLI's ``--registered`` flag
    (REQ-PLATFORM-049 AC-004): when set, a discoverable project ``dev.json`` is skipped
    in favour of the registered service's per-user record. ``registered_service_config_path``
    pins that record's location; tests use it to avoid touching the real home directory.
    """
    if not path.is_file():
        url, source, pinned_workspace = _resolve_server_url(
            _DEFAULT_SERVER_URL,
            SERVER_URL_SOURCE_DEFAULT,
            start,
            force_registered=force_registered,
            registered_service_config_path=registered_service_config_path,
        )
        return Config(
            server_url=url,
            server_url_source=source,
            workspace_path=_resolved_workspace(source, start, pinned_workspace),
        )

    with open(path, "rb") as fh:
        data = tomllib.load(fh)

    server_section = data.get("server", {})
    configured_source = (
        SERVER_URL_SOURCE_CONFIG_FILE if "url" in server_section else SERVER_URL_SOURCE_DEFAULT
    )
    server_url = server_section.get("url", _DEFAULT_SERVER_URL)
    validate_localhost_url(server_url)
    catalog_url = _read_catalog_url(data, path)

    auth_section = data.get("auth", {})
    raw_token = auth_section.get("session_token")
    session_token: str | None = (
        raw_token if isinstance(raw_token, str) and raw_token else _DEFAULT_SESSION_TOKEN
    )

    resolved_url, resolved_source, pinned_workspace = _resolve_server_url(
        server_url,
        configured_source,
        start,
        force_registered=force_registered,
        registered_service_config_path=registered_service_config_path,
    )
    return Config(
        server_url=resolved_url,
        session_token=session_token,
        default_run_mode=_read_default_run_mode(data, path),
        server_url_source=resolved_source,
        workspace_path=_resolved_workspace(resolved_source, start, pinned_workspace),
        catalog_url=catalog_url,
    )


def _read_catalog_url(data: dict, path: Path) -> str | None:
    """Read and validate ``[catalog] url``, or return ``None`` when it is not set."""
    catalog_section = data.get("catalog")
    if not isinstance(catalog_section, dict) or "url" not in catalog_section:
        return None
    return validate_catalog_url(catalog_section["url"], str(path))


def _read_default_run_mode(data: dict, path: Path) -> str | None:
    """Read and validate ``[cli] default_run_mode``, or return ``None``.

    An absent ``[cli]`` table or absent key means this machine expresses no
    opinion and the project layer (or the built-in default) decides.
    """
    cli_section = data.get(_RUN_MODE_SECTION)
    if not isinstance(cli_section, dict) or _RUN_MODE_KEY not in cli_section:
        return None
    raw = cli_section[_RUN_MODE_KEY]
    try:
        return validate_run_mode(raw, str(path))
    except ValueError as exc:
        raise InvalidRunModeConfigError(str(exc)) from exc
