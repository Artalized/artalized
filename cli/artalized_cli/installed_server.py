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

"""Whether a running server runs older code than the package installed on disk.

A server records its version, pid and install location in a JSON record when it starts
(``.artalized/dev.json`` for a development or workspace-pinned server, ``registered-service.json``
for the registered service). Comparing that record with the distribution now installed at the same
location is the one stale-server test ``artalized doctor`` and ``artalized server status`` share
(REQ-PLATFORM-078).
"""

import importlib.metadata
import os
import socket

from artalized_pipeline.platform_version import PLATFORM_DISTRIBUTION

_PROBE_TIMEOUT_SECONDS = 0.5
#: A release install carries the server inside the `artalized` distribution; a development
#: checkout installs it as `artalized-server`.
SERVER_DISTRIBUTIONS = (PLATFORM_DISTRIBUTION, "artalized-server")


def is_process_alive(pid: int) -> bool:
    """POSIX liveness probe; never signals on Windows, where ``os.kill`` terminates."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def is_port_listening(port: object) -> bool:
    if not isinstance(port, int) or isinstance(port, bool):
        return False
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=_PROBE_TIMEOUT_SECONDS):
            return True
    except OSError:
        return False


def is_recorded_server_alive(record: dict) -> bool:
    pid = record.get("server_pid")
    if isinstance(pid, int) and not isinstance(pid, bool) and os.name != "nt":
        return is_process_alive(pid)
    return is_port_listening(record.get("port"))


def installed_server_version(install_path: object) -> str | None:
    """Return the server version installed at ``install_path``, else the CLI env's."""
    if isinstance(install_path, str) and install_path:
        try:
            for name in SERVER_DISTRIBUTIONS:
                for dist in importlib.metadata.distributions(name=name, path=[install_path]):
                    return dist.version
        except (OSError, ValueError):
            pass
    for name in SERVER_DISTRIBUTIONS:
        try:
            return importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:
            continue
    return None


def is_older(recorded: str, installed: str) -> bool:
    try:
        from packaging.version import InvalidVersion, Version
    except ImportError:
        return recorded != installed
    try:
        return Version(recorded) < Version(installed)
    except InvalidVersion:
        return recorded != installed


def stale_running_server(record: dict) -> tuple[str, str] | None:
    """``(running version, installed version)`` when the recorded server is alive and older than
    the package installed at its recorded location; None when it is current or cannot be told."""
    recorded = record.get("server_version")
    if not isinstance(recorded, str) or not recorded or not is_recorded_server_alive(record):
        return None
    installed = installed_server_version(record.get("server_install_path"))
    if installed is None or not is_older(recorded, installed):
        return None
    return recorded, installed
