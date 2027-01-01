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

"""Managed-tunnel settings, policy validation and prerequisite preflight.

Everything here runs before the server binds a socket (REQ-PLATFORM-050): it only
reads configuration and looks files up on disk / PATH. Nothing is executed,
downloaded or installed.
"""

import os
import shutil
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from .server_config import ServerConfig

_DOC = "doc/remote-access.md"
_INSTALL_URL = (
    "https://developers.cloudflare.com/cloudflare-one/connections/connect-networks/downloads/"
)
_CERT_DIRS = (
    "~/.cloudflared",
    "~/.cloudflare-warp",
    "~/cloudflare-warp",
    "/etc/cloudflared",
    "/usr/local/etc/cloudflared",
)


class TunnelConfigError(ValueError):
    """Raised when the managed-tunnel configuration or environment is unusable."""


@dataclass(frozen=True)
class TunnelSettings:
    provider: str
    name: str | None
    hostname: str | None
    quick: bool
    credentials_file: Path | None


def resolve_tunnel_settings(
    config: ServerConfig,
    *,
    cli_tunnel: str | None = None,
    cli_name: str | None = None,
    cli_hostname: str | None = None,
    cli_quick: bool | None = None,
    cli_credentials_file: str | None = None,
) -> TunnelSettings | None:
    """Apply CLI > server.json precedence per field; None means tunnel disabled."""
    provider = cli_tunnel if cli_tunnel is not None else config.tunnel
    if provider is None:
        return None
    credentials = (
        cli_credentials_file if cli_credentials_file is not None else config.tunnel_credentials_file
    )
    return TunnelSettings(
        provider=provider,
        name=cli_name if cli_name is not None else config.tunnel_name,
        hostname=cli_hostname if cli_hostname is not None else config.tunnel_hostname,
        quick=cli_quick if cli_quick is not None else config.tunnel_quick,
        credentials_file=Path(credentials).expanduser() if credentials else None,
    )


def validate_tunnel_settings(settings: TunnelSettings, *, remote_access: bool) -> None:
    """Pure policy checks on the resolved settings."""
    if not remote_access:
        raise TunnelConfigError(
            "--tunnel requires --remote-access. A tunnel forwards remote callers to loopback, "
            "so the trust-model change must be explicit: add --remote-access "
            f"(and --owner-subject). See {_DOC}."
        )
    if settings.name and settings.quick:
        raise TunnelConfigError(
            "--tunnel-name and --tunnel-quick are mutually exclusive: choose a persistent "
            "named tunnel or an ephemeral quick tunnel, not both."
        )
    if not settings.name and not settings.quick:
        raise TunnelConfigError(
            "--tunnel cloudflare needs a tunnel name or an explicit quick tunnel. For a "
            "persistent tunnel run: cloudflared tunnel login; "
            "cloudflared tunnel create <name>; "
            "cloudflared tunnel route dns <name> <hostname>; then pass --tunnel-name <name> "
            "--tunnel-hostname <hostname>. For an ephemeral trycloudflare.com tunnel pass "
            f"--tunnel-quick. See {_DOC}."
        )
    if settings.name and not settings.hostname:
        raise TunnelConfigError(
            "--tunnel-name requires --tunnel-hostname: the public hostname of a named tunnel "
            f"comes from its DNS route (cloudflared tunnel route dns). See {_DOC}."
        )


def _origin_cert_present(home: Path) -> bool:
    candidates: list[Path] = []
    env_cert = os.environ.get("TUNNEL_ORIGIN_CERT")
    if env_cert:
        candidates.append(Path(env_cert))
    for directory in _CERT_DIRS:
        expanded = str(home) + directory[1:] if directory.startswith("~") else directory
        candidates.append(Path(expanded) / "cert.pem")
    return any(candidate.is_file() for candidate in candidates)


def preflight_tunnel_prerequisites(
    settings: TunnelSettings,
    *,
    which: Callable[[str], str | None] = shutil.which,
    home: Path,
) -> Path:
    """Return the absolute cloudflared path or raise; filesystem/PATH lookups only."""
    found = which("cloudflared")
    if found is None:
        raise TunnelConfigError(
            "cloudflared was not found on PATH. Install it (never done automatically): "
            f"{_INSTALL_URL} . See {_DOC}."
        )
    if not settings.quick:
        if settings.credentials_file is not None:
            if not settings.credentials_file.is_file():
                raise TunnelConfigError(
                    f"tunnel credentials file not found: {settings.credentials_file}. See {_DOC}."
                )
        elif not _origin_cert_present(home):
            raise TunnelConfigError(
                "no cloudflared credentials found: cert.pem is missing from "
                "$TUNNEL_ORIGIN_CERT and the default cloudflared directories. Run "
                f"'cloudflared tunnel login' or pass --tunnel-credentials-file. See {_DOC}."
            )
    return Path(found).resolve()
