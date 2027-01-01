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

"""Hand-authored server policy config (``.artalized/server.json``).

This file is distinct from ``.artalized/dev.json``: dev.json is server-generated
runtime *state* (port, state_db_path, workspace_path), whereas server.json holds
operator-authored *policy* — bind host, HitL poll interval, the account
allowlist, the workspace owner, no-auth (auth-optional) mode, and remote-access
mode (see ``doc/remote-access.md``).

Every key is optional. Unset keys fall back to the built-in defaults applied by
the caller; CLI flags override whatever server.json provides. The file is located
with the same workspace-bounded anchor discovery used for dev.json so the two
always resolve to the same ``.artalized/`` directory.
"""

import json
import re
from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.server_discovery import find_workspace_root

from .auth_mode import AuthMode, AuthModeError, parse_auth_mode
from .dev_config import find_artalized_dir
from .registration_policy import (
    RegistrationPolicy,
    RegistrationPolicyError,
    parse_registration_policy,
)

_ORIGIN = re.compile(r"https?://[^/\s?#]+/?")

VALID_TUNNEL_PROVIDERS = frozenset({"cloudflare"})

_VALID_KEYS = frozenset(
    {
        "host",
        "hitl_interval",
        "allowed_accounts",
        "allowed_origins",
        "additional_google_client_ids",
        "owner_email",
        "owner_subject",
        "no_auth",
        "auth_mode",
        "registration_policy",
        "registration_allowlist",
        "remote_access",
        "tunnel",
        "tunnel_name",
        "tunnel_hostname",
        "tunnel_quick",
        "tunnel_credentials_file",
        "personal_pack_source",
        "watchdog_integration",
        "update_check",
    }
)


class ServerConfigError(ValueError):
    """Raised when server.json is unreadable or invalid.

    Like DevConfigError, the resolver never terminates the process — the CLI
    entry point translates this into a process exit.
    """


@dataclass(frozen=True)
class ServerConfig:
    """Resolved contents of ``.artalized/server.json``.

    ``None`` means "key absent" so the caller can distinguish absent-from-config
    (fall back to default) from an explicit value. ``no_auth`` is the exception: a
    missing key reads as ``False`` (auth required by default). ``auth_mode`` and
    ``registration_policy`` are ``None`` when absent; the caller applies the
    respective built-in default.
    """

    host: str | None = None
    hitl_interval: int | None = None
    allowed_accounts: frozenset[str] | None = None
    # Google client IDs of other apps whose sign-ins count here, beside the Artalized client's.
    additional_google_client_ids: tuple[str, ...] = ()
    allowed_origins: frozenset[str] = frozenset()
    owner_email: str | None = None
    owner_subject: str | None = None
    no_auth: bool = False
    auth_mode: AuthMode | None = None
    registration_policy: RegistrationPolicy | None = None
    registration_allowlist: frozenset[str] | None = None
    # ``remote_access`` mirrors ``no_auth``: a missing key reads as ``False``
    # (loopback trust honoured by default), never ``None`` -- the whole point
    # of the flag is a single, always-resolved boolean the startup guards can
    # check unconditionally.
    remote_access: bool = False
    # Managed-tunnel keys (REQ-PLATFORM-050). ``tunnel`` is the provider
    # ("cloudflare" is the only accepted value); the rest tune that tunnel.
    tunnel: str | None = None
    tunnel_name: str | None = None
    tunnel_hostname: str | None = None
    tunnel_quick: bool = False
    tunnel_credentials_file: str | None = None
    # The operator's personal pack source (REQ-PACK-022): an absolute path, with a
    # leading `~` already expanded. ``None`` when absent, so the environment
    # variable and then the built-in default apply.
    personal_pack_source: Path | None = None
    # Operator opt-in for starting a pipeline's watchdog integration pipeline for a proven repair
    # (REQ-PIPELINE-123). Off by default: the integration merges without a pull request, which
    # needs branch protection that admits its identity, so only the operator can turn it on.
    watchdog_integration: bool = False
    # Whether the update check may reach the package index and artalized.com (REQ-PLATFORM-081).
    # Validated here; the check reads the file itself each time, also when no server runs
    # (``artalized_pipeline.update_setting``).
    update_check: bool = True


def find_server_config_path(cwd: Path, config_dir: Path | None = None) -> Path | None:
    """The path of ``.artalized/server.json``, or None when there is no such file."""
    location = server_config_location(cwd, config_dir)
    return location if location is not None and location.is_file() else None


def server_config_location(cwd: Path, config_dir: Path | None = None) -> Path | None:
    """Where ``.artalized/server.json`` belongs, found by the anchor discovery of dev.json.

    The file need not exist. When ``config_dir`` is given it is the (unbounded) anchor;
    otherwise the search is bounded by the git workspace root, mirroring
    ``resolve_dev_config``.
    """
    if config_dir is not None:
        project_root = find_artalized_dir(config_dir)
    else:
        workspace_root = find_workspace_root(cwd.resolve())
        project_root = (
            find_artalized_dir(cwd, workspace_root) if workspace_root is not None else None
        )
    return project_root / ".artalized" / "server.json" if project_root is not None else None


def load_server_config(path: Path | None) -> ServerConfig:
    """Load and validate server.json, returning built-in defaults when ``path`` is None."""
    if path is None:
        return ServerConfig()
    try:
        text = path.read_text()
    except OSError as exc:
        raise ServerConfigError(f"Cannot read {path}: {exc}") from exc
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ServerConfigError(f"{path} is not valid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise ServerConfigError(f"{path} must contain a JSON object")
    unknown = set(data) - _VALID_KEYS
    if unknown:
        raise ServerConfigError(
            f"{path} has unknown key(s): {', '.join(sorted(unknown))}. "
            f"Valid keys: {', '.join(sorted(_VALID_KEYS))}"
        )

    host = data.get("host")
    if host is not None and not isinstance(host, str):
        raise ServerConfigError(f"{path}: 'host' must be a string")

    hitl_interval = data.get("hitl_interval")
    # bool is a subclass of int — reject it explicitly so `true` is not read as 1.
    if hitl_interval is not None and (
        isinstance(hitl_interval, bool) or not isinstance(hitl_interval, int)
    ):
        raise ServerConfigError(f"{path}: 'hitl_interval' must be an integer")

    accounts_raw = data.get("allowed_accounts")
    allowed_accounts: frozenset[str] | None = None
    if accounts_raw is not None:
        if not isinstance(accounts_raw, list) or not all(isinstance(a, str) for a in accounts_raw):
            raise ServerConfigError(f"{path}: 'allowed_accounts' must be a list of strings")
        # An empty list admits nobody but the owner. An absent key means that nobody
        # decided, which `WebSocketAPI._may_sign_in` answers.
        allowed_accounts = frozenset(a.strip() for a in accounts_raw if a.strip())

    origins_raw = data.get("allowed_origins", [])
    if not isinstance(origins_raw, list) or not all(
        isinstance(origin, str) and _ORIGIN.fullmatch(origin.strip()) for origin in origins_raw
    ):
        raise ServerConfigError(
            f"{path}: 'allowed_origins' must be a list of website addresses such as "
            '"https://app.example.com", without a path'
        )

    client_ids_raw = data.get("additional_google_client_ids", [])
    if not isinstance(client_ids_raw, list) or not all(
        isinstance(client_id, str) and client_id.strip() for client_id in client_ids_raw
    ):
        raise ServerConfigError(
            f"{path}: 'additional_google_client_ids' must be a list of non-empty strings"
        )

    owner_email = data.get("owner_email")
    if owner_email is not None and not isinstance(owner_email, str):
        raise ServerConfigError(f"{path}: 'owner_email' must be a string")

    owner_subject = data.get("owner_subject")
    if owner_subject is not None and not isinstance(owner_subject, str):
        raise ServerConfigError(f"{path}: 'owner_subject' must be a string")

    no_auth = data.get("no_auth", False)
    if not isinstance(no_auth, bool):
        raise ServerConfigError(f"{path}: 'no_auth' must be a boolean")

    remote_access = data.get("remote_access", False)
    if not isinstance(remote_access, bool):
        raise ServerConfigError(f"{path}: 'remote_access' must be a boolean")

    tunnel = data.get("tunnel")
    if tunnel is not None:
        if not isinstance(tunnel, str):
            raise ServerConfigError(f"{path}: 'tunnel' must be a string")
        if tunnel not in VALID_TUNNEL_PROVIDERS:
            raise ServerConfigError(
                f"{path}: 'tunnel' must be one of: {', '.join(sorted(VALID_TUNNEL_PROVIDERS))}"
            )
    tunnel_strings: dict[str, str | None] = {}
    for key in ("tunnel_name", "tunnel_hostname", "tunnel_credentials_file"):
        value = data.get(key)
        if value is not None and not isinstance(value, str):
            raise ServerConfigError(f"{path}: '{key}' must be a string")
        tunnel_strings[key] = value
    tunnel_quick = data.get("tunnel_quick", False)
    if not isinstance(tunnel_quick, bool):
        raise ServerConfigError(f"{path}: 'tunnel_quick' must be a boolean")

    auth_mode_raw = data.get("auth_mode")
    auth_mode: AuthMode | None = None
    if auth_mode_raw is not None:
        if not isinstance(auth_mode_raw, str):
            raise ServerConfigError(f"{path}: 'auth_mode' must be a string")
        try:
            auth_mode = parse_auth_mode(auth_mode_raw)
        except AuthModeError as exc:
            raise ServerConfigError(f"{path}: {exc}") from exc

    registration_policy_raw = data.get("registration_policy")
    registration_policy: RegistrationPolicy | None = None
    if registration_policy_raw is not None:
        if not isinstance(registration_policy_raw, str):
            raise ServerConfigError(f"{path}: 'registration_policy' must be a string")
        try:
            registration_policy = parse_registration_policy(registration_policy_raw)
        except RegistrationPolicyError as exc:
            raise ServerConfigError(f"{path}: {exc}") from exc

    registration_allowlist_raw = data.get("registration_allowlist")
    registration_allowlist: frozenset[str] | None = None
    if registration_allowlist_raw is not None:
        if not isinstance(registration_allowlist_raw, list) or not all(
            isinstance(a, str) for a in registration_allowlist_raw
        ):
            raise ServerConfigError(f"{path}: 'registration_allowlist' must be a list of strings")
        # An empty list (or one of only blank strings) reads the same as an
        # absent key — coerce to None — mirroring 'allowed_accounts'. A non-empty
        # allowlist is honoured as-is.
        registration_allowlist = (
            frozenset(a.strip() for a in registration_allowlist_raw if a.strip()) or None
        )

    personal_pack_source_raw = data.get("personal_pack_source")
    personal_pack_source: Path | None = None
    if personal_pack_source_raw is not None:
        if not isinstance(personal_pack_source_raw, str) or not personal_pack_source_raw.strip():
            raise ServerConfigError(f"{path}: 'personal_pack_source' must be a non-empty string")
        try:
            personal_pack_source = Path(personal_pack_source_raw.strip()).expanduser()
        except RuntimeError as exc:
            raise ServerConfigError(f"{path}: 'personal_pack_source' {exc}") from exc
        if not personal_pack_source.is_absolute():
            raise ServerConfigError(
                f"{path}: 'personal_pack_source' must be an absolute path "
                f"(or start with ~): {personal_pack_source_raw!r}"
            )

    watchdog_integration = data.get("watchdog_integration", False)
    if not isinstance(watchdog_integration, bool):
        raise ServerConfigError(f"{path}: 'watchdog_integration' must be a boolean")

    update_check = data.get("update_check", True)
    if not isinstance(update_check, bool):
        raise ServerConfigError(f"{path}: 'update_check' must be a boolean")

    return ServerConfig(
        host=host,
        hitl_interval=hitl_interval,
        allowed_accounts=allowed_accounts,
        allowed_origins=frozenset(origin.strip() for origin in origins_raw),
        additional_google_client_ids=tuple(client_id.strip() for client_id in client_ids_raw),
        owner_email=owner_email,
        owner_subject=owner_subject,
        no_auth=no_auth,
        auth_mode=auth_mode,
        registration_policy=registration_policy,
        registration_allowlist=registration_allowlist,
        remote_access=remote_access,
        tunnel=tunnel,
        tunnel_name=tunnel_strings["tunnel_name"],
        tunnel_hostname=tunnel_strings["tunnel_hostname"],
        tunnel_quick=tunnel_quick,
        tunnel_credentials_file=tunnel_strings["tunnel_credentials_file"],
        personal_pack_source=personal_pack_source,
        watchdog_integration=watchdog_integration,
        update_check=update_check,
    )
