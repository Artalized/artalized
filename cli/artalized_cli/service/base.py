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

"""Shared contract for the per-platform managed-service backends.

`artalized server install|uninstall|status|logs` (REQ-PLATFORM-044) registers the server as an
always-on user service. Three platforms mean three OS-specific mechanisms (systemd user
units on Linux, launchd LaunchAgents on macOS, Task Scheduler tasks on Windows), each with
its own file format and control tool. This module defines the one shape all three share, so
the CLI command layer never needs to know which mechanism is in play -- it only calls
``install``/``uninstall``/``status``/``logs`` (AC-003: "without knowing which service manager
the platform uses").
"""

import re
import subprocess
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from .environment import ServiceEnvironment

# Logical name shared across every backend's unit/plist/task naming, independent of each
# platform's own naming convention (systemd unit filename, launchd reverse-DNS label, Windows
# task name).
SERVICE_LOGICAL_NAME = "artalized-server"

# Restart policy shared by every backend (REQ-BUG-017): a service that fails to start this many
# times in a row is left stopped instead of being restarted forever, so a crash-looping server
# surfaces as a failed service rather than hiding behind an endless restart cycle.
SERVICE_RESTART_DELAY_SECONDS = 5
SERVICE_MAX_CONSECUTIVE_FAILED_STARTS = 5

# A Python crash ends with a line such as ``ModuleNotFoundError: No module named 'x'``.
_ERROR_LINE_PATTERN = re.compile(r"^\s*(?:[\w.]+\.)?\w*(?:Error|Exception)\b")

# The server flag a registered service passes so the server restarts itself onto an upgraded
# package once no run is active (REQ-PLATFORM-078): `uv tool upgrade` runs no artalized code.
RESTART_ON_UPGRADE_FLAG = "--restart-on-upgrade"


class ServiceManagerError(RuntimeError):
    """Raised when a service-manager operation fails.

    The message is written to be displayed to the CLI user directly (via
    ``error[service_failed]: {message}``), so it always names what was attempted and why it
    failed rather than leaking a raw subprocess traceback.
    """


@dataclass(frozen=True)
class ServiceStatus:
    """Result of a ``status()`` call.

    ``failed`` is true when the service stopped after failing to start; ``detail`` then also
    names the failure state and the last error the server produced.

    ``detail`` is the full human-readable line the CLI prints -- it already answers "is it
    installed" and "is it running" in plain English, so the command layer does not need to
    compose its own sentence from the two booleans. ``scripts/install.sh`` matches its wording
    to tell a running, a stopped and a failed service apart;
    ``test_service_status_install_script.py`` ties the two together.
    """

    installed: bool
    running: bool
    detail: str
    failed: bool = False


class ServiceManager(Protocol):
    """Platform-specific mechanism for registering `artalized-server` as a user service.

    ``install`` and ``uninstall`` return a human-readable summary line for the CLI to print;
    both raise :class:`ServiceManagerError` on failure. ``exec_path`` is the resolved absolute
    path to the ``artalized-server`` console script -- resolved by the CLI command layer via
    ``shutil.which`` before this is called, since a service definition cannot rely on the
    shell ``PATH`` a service manager launches processes without. ``workspace`` (REQ-PLATFORM-072)
    is the validated git workspace root to pin the service to: the generated definition then
    starts the server with ``--config-dir <workspace>``. ``environment`` (REQ-PLATFORM-078) is the
    install shell's PATH and the reference to the per-user environment file the definition
    records, so the server resolves the same executables and credentials as a foreground one; the
    Windows backend ignores it (a logon task runs with the user's own environment). Installing
    the same definition again changes nothing; a different ``workspace``, PATH or environment
    file (or none) replaces the previous definition.

    ``restart`` makes the service manager replace the running server process from the current
    definition (REQ-BUG-019) and raises :class:`ServiceManagerError` on failure. ``runs_process``
    says whether ``pid`` is the server this registered service started, which is how the CLI
    tells that the server it reached is the registered service and not a hand-started one.
    """

    def install(
        self,
        exec_path: str,
        workspace: Path | None = None,
        environment: ServiceEnvironment | None = None,
    ) -> str: ...

    def uninstall(self) -> str: ...

    def status(self) -> ServiceStatus: ...

    def logs(self, lines: int) -> str: ...

    def reset_failure(self) -> str: ...

    def restart(self) -> str: ...

    def stop_commands_before_install(self) -> list[list[str]]:
        """The commands that stop the service before its files are replaced; empty where the
        files of a running server can be replaced."""
        ...

    def restart_commands(self, *, force: bool = False) -> list[list[str]]:
        """The commands that start the service whether it runs, has stopped or has failed, for
        the upgrade supervisor, which cannot import this package. A running service is replaced,
        except where `stop_commands_before_install` has stopped it. With `force` they do not wait
        for a server that ignores the request to stop, such as one that hangs in its start.

        Every command has to succeed. ``restart`` runs the same list, so a restart is defined
        once."""
        ...

    def definition_environment(self) -> ServiceEnvironment | None:
        """The PATH and environment-file reference the installed definition records, or None
        when no definition is installed or the backend records none (Windows)."""
        ...

    def definition_workspace(self) -> Path | None:
        """The workspace the installed definition pins the server to, or None. Unlike the
        published record, the definition still names it while the server is stopped."""
        ...

    def runs_process(self, pid: int) -> bool: ...


def run_restart_commands(
    runner: Callable[..., subprocess.CompletedProcess],
    commands: Sequence[list[str]],
    service: str,
) -> None:
    """Run the commands of ``restart_commands`` in order; the first that fails ends the restart."""
    for command in commands:
        result = runner(command, capture_output=True, text=True)
        if result.returncode != 0:
            raise ServiceManagerError(f"restart of {service} failed: {result.stderr.strip()}")


def last_error_line(text: str, ignored_prefixes: tuple[str, ...] = ()) -> str | None:
    """The last error the server produced in ``text``, or None when it produced no output.

    Prefers the last exception line (``SomeError: message``); otherwise the last non-empty
    line. Lines starting with one of ``ignored_prefixes`` (the service manager's own
    bookkeeping, not server output) are skipped.
    """
    candidates = [
        line.strip()
        for line in text.splitlines()
        if line.strip() and not line.strip().startswith(ignored_prefixes)
    ]
    exception_lines = [line for line in candidates if _ERROR_LINE_PATTERN.match(line)]
    if exception_lines:
        return exception_lines[-1]
    return candidates[-1] if candidates else None


def describe_failure(reason: str, last_error: str | None) -> str:
    """The failure sentence ``status()`` appends: the failure state, then the last error."""
    last_error_text = last_error if last_error is not None else "no server output recorded"
    return f" Failed: {reason}. Last error: {last_error_text}"
