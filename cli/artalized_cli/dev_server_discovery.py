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

"""Discovery of the live dev server through ``.artalized/dev.json``.

The server writes its actual listening port into ``<workspace>/.artalized/dev.json``
every time it starts, so that file — not the static per-user ``~/.artalized/config.toml``
— is the only thing that knows where the server for *this* worktree is listening. The
Flutter UI already resolves its server this way; this module gives the CLI the same
resolution so both clients agree on which server they are talking to.

The walk is deliberately bounded at the git workspace root, matching the server's own
``find_artalized_dir`` semantics rather than the UI's unbounded walk: an unbounded walk
run from a nested directory can surface an unrelated ancestor's — or ``$HOME``'s —
``dev.json`` and silently point the CLI at another project's server.
"""

import json
import socket
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from artalized_pipeline.server_discovery import (
    REGISTERED_SERVICE_RECORD,
    find_dev_config_paths,
    find_workspace_root,
)

_LOOPBACK_HOST = "127.0.0.1"
_MIN_PORT = 1
_MAX_PORT = 65535
_ENDPOINT_PROBE_TIMEOUT_SECONDS = 0.5

# REQ-PLATFORM-049: the per-user record the registered OS service publishes its
# resolved endpoint to. Distinct from any workspace's dev.json -- a client outside
# any project workspace reads this instead, with no environment variable required.
REGISTERED_SERVICE_CONFIG_PATH = Path.home() / REGISTERED_SERVICE_RECORD


def read_dev_server_port(config_path: Path) -> int | None:
    """Return the ``port`` recorded in ``config_path``, or ``None`` when unusable.

    Every failure mode of a file the CLI does not own — unreadable, not JSON, not an
    object, no ``port``, or a ``port`` that is not a valid TCP port number — degrades to
    ``None`` so the caller falls back rather than crashing the CLI.
    """
    try:
        data = json.loads(config_path.read_text())
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict):
        return None
    port = data.get("port")
    # bool is an int subclass, and `True` would otherwise resolve to port 1.
    if not isinstance(port, int) or isinstance(port, bool):
        return None
    if not _MIN_PORT <= port <= _MAX_PORT:
        return None
    return port


def _valid_port(value: object) -> int | None:
    """Return ``value`` when it is a usable TCP port number, else ``None``."""
    # bool is an int subclass, and `True` would otherwise resolve to port 1.
    if not isinstance(value, int) or isinstance(value, bool):
        return None
    if not _MIN_PORT <= value <= _MAX_PORT:
        return None
    return value


def read_registered_service_record(config_path: Path) -> dict | None:
    """Return the registered-service record as an object, or ``None`` when unusable."""
    try:
        data = json.loads(config_path.read_text())
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def read_pinned_workspace(config_path: Path | None = None) -> str | None:
    """Return the workspace a workspace-pinned service published (REQ-PLATFORM-072), if any."""
    resolved = config_path if config_path is not None else REGISTERED_SERVICE_CONFIG_PATH
    record = read_registered_service_record(resolved)
    if record is None:
        return None
    return _workspace_name(record.get("pinned_workspace"))


def is_loopback_port_listening(port: int, timeout: float = _ENDPOINT_PROBE_TIMEOUT_SECONDS) -> bool:
    """Return whether something accepts a TCP connection on ``port`` of the loopback host.

    A refused connect on loopback returns immediately, so a stale port costs no latency.
    """
    try:
        with socket.create_connection((_LOOPBACK_HOST, port), timeout=timeout):
            return True
    except OSError:
        return False


@dataclass(frozen=True)
class RegisteredServiceResolution:
    """The registered-service URL chosen from the record, and the workspace pinned to it.

    ``pinned_workspace`` is ``None`` unless the URL is a workspace-pinned service's
    published endpoint.
    """

    url: str
    pinned_workspace: str | None


def resolve_registered_service(
    config_path: Path | None = None,
    *,
    is_listening: Callable[[int], bool] = is_loopback_port_listening,
) -> RegisteredServiceResolution | None:
    """Resolve the registered-service record to a URL, or ``None`` when unusable.

    A workspace-pinned service publishes its real port as ``endpoint_port`` (its own
    ``port`` key is not what it listens on), so that key wins over ``port`` -- but only
    while something answers on it. A pinned server that was killed cannot withdraw its
    pin, so an ``endpoint_port`` that does not answer is stale and the record's ``port``
    (the registered service) is used instead, without the dead pin's workspace. The
    ``port`` fallback is never probed: a down registered service surfaces as the usual
    connection error. With no ``port`` to fall back to, the stale ``endpoint_port`` is
    still returned so the address in use stays visible.

    Same tolerant degrade-to-``None`` contract as :func:`read_dev_server_port`: any
    failure mode of a file this client does not own (unreadable, not JSON, not an
    object, no usable port) falls back to ``None`` rather than raising, so the caller
    falls through the precedence chain instead of crashing.
    """
    resolved = config_path if config_path is not None else REGISTERED_SERVICE_CONFIG_PATH
    record = read_registered_service_record(resolved)
    if record is None:
        return None
    endpoint_port = _valid_port(record.get("endpoint_port"))
    record_port = _valid_port(record.get("port"))
    pinned_workspace = _workspace_name(record.get("pinned_workspace"))
    if endpoint_port is not None and (record_port is None or is_listening(endpoint_port)):
        return RegisteredServiceResolution(_loopback_url(endpoint_port), pinned_workspace)
    if record_port is not None:
        return RegisteredServiceResolution(_loopback_url(record_port), None)
    return None


def _workspace_name(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def _loopback_url(port: int) -> str:
    return f"ws://{_LOOPBACK_HOST}:{port}"


def discover_registered_service_url(config_path: Path | None = None) -> str | None:
    """Return the ``ws://`` URL of the registered service, or ``None`` when unusable.

    ``config_path`` defaults to :data:`REGISTERED_SERVICE_CONFIG_PATH`; tests pin it
    so discovery never depends on the caller's real home directory. Unlike
    :func:`discover_dev_server_url`, this performs no workspace-bounded walk -- the
    record lives at one fixed per-user location. A published ``endpoint_port`` that
    nothing answers on is stale and yields the record's ``port`` instead (see
    :func:`resolve_registered_service`).
    """
    resolution = resolve_registered_service(config_path)
    return resolution.url if resolution is not None else None


def discover_dev_server_url(start: Path | None = None) -> str | None:
    """Return the ``ws://`` URL of the dev server for ``start``'s workspace.

    ``start`` defaults to the invocation directory. Returns ``None`` when the directory
    is outside any git workspace, or when no readable ``dev.json`` is found within it —
    in both cases the caller keeps its configured URL.

    ``dev.json`` records an HTTP port; the CLI's server client speaks WebSocket, so the
    port is rendered as ``ws://127.0.0.1:<port>``.
    """
    origin = Path.cwd() if start is None else start
    try:
        origin = origin.resolve()
    except OSError:
        return None
    workspace_root = find_workspace_root(origin)
    if workspace_root is None:
        return None
    for config_path in find_dev_config_paths(origin, workspace_root):
        port = read_dev_server_port(config_path)
        if port is not None:
            return f"ws://{_LOOPBACK_HOST}:{port}"
    return None


def read_dev_config_record(start: Path | None = None) -> tuple[Path, dict] | None:
    """Return the nearest parseable ``dev.json`` and its parsed object, else ``None``.

    Same bounded walk and tolerant skipping of unreadable, non-JSON or non-object
    files as :func:`discover_dev_server_url`; the raw keys are returned so callers
    never need to import the server package.
    """
    origin = Path.cwd() if start is None else start
    try:
        origin = origin.resolve()
    except OSError:
        return None
    workspace_root = find_workspace_root(origin)
    if workspace_root is None:
        return None
    for config_path in find_dev_config_paths(origin, workspace_root):
        try:
            data = json.loads(config_path.read_text())
        except (OSError, ValueError):
            continue
        if isinstance(data, dict):
            return config_path, data
    return None


def local_state_db_path(start: Path) -> Path:
    """Return the server state DB the dev config records, else the default location."""
    found = read_dev_config_record(start)
    if found is not None:
        recorded = found[1].get("state_db_path")
        if isinstance(recorded, str) and recorded:
            return Path(recorded)
    return Path.home() / ".artalized" / "state.db"
