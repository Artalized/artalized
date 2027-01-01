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

"""The part of ``artalized server status`` about newer server versions and server upgrades.

It describes the server the command is about: the registered service, or without one the server
started by hand for the current workspace. The shared check of ``artalized_pipeline`` gives the
answer; this module tells it where that server is installed and which files hold its settings, and
prints what it returns. A server need not run for any of it (REQ-PLATFORM-081).
"""

import os
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from artalized_cli import dev_server_discovery
from artalized_cli.installed_server import installed_server_version, is_recorded_server_alive
from artalized_cli.service import ServiceManager, ServiceStatus
from artalized_pipeline.platform_version import installed_platform_version
from artalized_pipeline.server_discovery import DEV_RECORD
from artalized_pipeline.update_check import UpdateCheck, check_for_updates
from artalized_pipeline.upgrade_state import (
    UPGRADE_DIRECTORY,
    LastUpgrade,
    UpgradeInProgress,
    UpgradeOutcome,
    read_last_upgrade,
    read_upgrade_in_progress,
)

__all__ = ["CHECK_TIMEOUT_SECONDS", "update_status_lines"]

#: Shorter than the check's own default: `install.sh` and scripts wait for the whole status.
CHECK_TIMEOUT_SECONDS = 3.0


@dataclass(frozen=True)
class _Server:
    """The server the status is about, from files only."""

    version: str
    #: The environment it is installed in; None for the environment of this command.
    prefix: Path | None
    settings_files: tuple[Path, ...]


def update_status_lines(
    manager: ServiceManager,
    status: ServiceStatus,
    record_path: Path | None = None,
    *,
    start: Path | None = None,
    check: Callable[..., UpdateCheck] = check_for_updates,
) -> list[str]:
    """The lines to print after the service's own status. No failure leaves this function."""
    registered_record = record_path or dev_server_discovery.REGISTERED_SERVICE_CONFIG_PATH
    try:
        upgrades = registered_record.parent / UPGRADE_DIRECTORY
        in_progress = read_upgrade_in_progress(upgrades)
        last_upgrade = read_last_upgrade(upgrades)
        server = _find_server(manager, status, registered_record, start or Path.cwd())
        result = check(
            server.version,
            settings_files=server.settings_files,
            registered_service=status.installed,
            upgrade_in_progress=in_progress is not None,
            prefix=server.prefix,
            environ=_service_environ(manager, status),
            timeout_seconds=CHECK_TIMEOUT_SECONDS,
        )
        lines = [
            *_check_lines(result),
            *_in_progress_lines(in_progress),
            *_last_upgrade_lines(last_upgrade),
        ]
    except Exception as error:  # noqa: BLE001 -- the status itself was found and must succeed
        # The error's own text may quote an index URL, so only its type is shown.
        lines = [f"Update check unavailable: unexpected {type(error).__name__}."]
    return lines


# --- which server ---------------------------------------------------------------------------


def _find_server(
    manager: ServiceManager, status: ServiceStatus, registered_record: Path, start: Path
) -> _Server:
    if status.installed:
        # A stopped pinned service withdraws its published record, its definition stays.
        published = dev_server_discovery.read_pinned_workspace(registered_record)
        workspace = manager.definition_workspace() or (Path(published) if published else None)
    else:
        workspace = _directory_with_settings(start)
    if workspace is not None:
        runtime_file = workspace / DEV_RECORD
        settings_files: tuple[Path, ...] = (
            workspace / ".artalized" / "server.json",
            registered_record,
        )
    else:
        runtime_file = registered_record
        settings_files = (registered_record,)
    runtime = dev_server_discovery.read_registered_service_record(runtime_file) or {}
    install_path = runtime.get("server_install_path")
    recorded_version = runtime.get("server_version")
    if isinstance(recorded_version, str) and is_recorded_server_alive(runtime):
        version = recorded_version
    else:
        version = installed_server_version(install_path) or installed_platform_version(
            "artalized-cli"
        )
    return _Server(version, _environment_of(install_path), settings_files)


def _directory_with_settings(start: Path) -> Path | None:
    """The directory a server started by hand in ``start`` reads its files from, as it finds it."""
    current = start.resolve()
    root = dev_server_discovery.find_workspace_root(current)
    if root is None:
        return None
    candidates = [current, *current.parents]
    within_workspace = candidates[: candidates.index(root) + 1]
    return next((path for path in within_workspace if (path / ".artalized").is_dir()), None)


def _environment_of(install_path: object) -> Path | None:
    """The Python environment that holds the server package at ``install_path``."""
    if not isinstance(install_path, str) or not Path(install_path).is_dir():
        return None
    directory = Path(install_path)
    if directory.name == "site-packages":
        # <environment>/Lib/site-packages on Windows, <environment>/lib/python3.x/site-packages else.
        environment = directory.parents[1 if directory.parent.name == "Lib" else 2]
    elif (directory / ".venv").is_dir():
        environment = directory / ".venv"  # a development checkout of the server
    elif (directory / "pyproject.toml").is_file() and (directory.parent / ".venv").is_dir():
        environment = directory.parent / ".venv"  # the checkout's shared environment (dev-setup.sh)
    else:
        environment = directory
    return None if environment.resolve() == Path(sys.prefix).resolve() else environment


def _service_environ(manager: ServiceManager, status: ServiceStatus) -> dict[str, str]:
    """This shell's variables with the PATH of the service, which finds uv or pipx for it."""
    environ = dict(os.environ)
    recorded = manager.definition_environment() if status.installed else None
    if recorded is not None and recorded.path is not None:
        environ["PATH"] = recorded.path
    return environ


# --- what is printed ------------------------------------------------------------------------


def _check_lines(result: UpdateCheck) -> list[str]:
    lines = [f"Server version {result.running_version} ({result.install_method})."]
    show_steps = True
    if result.switched_off:
        lines.append("The update check is switched off on this server.")
    elif result.unavailable_reason is not None:
        lines.append(f"Update check unavailable: {result.unavailable_reason}.")
    elif result.update_available:
        major = result.newest_public_api_major
        known = f"public API major {major}" if major is not None else "public API major unknown"
        lines.append(f"Newest server version: {result.newest_version} ({known}).")
        if major is None and result.newest_public_api_major_reason is not None:
            lines.append(f"Public API major unknown: {result.newest_public_api_major_reason}.")
        if result.can_upgrade:
            lines.append("Its owner can upgrade it with Check for updates in the client.")
        elif result.cannot_upgrade_message is not None:
            lines.append(f"The client cannot upgrade it: {result.cannot_upgrade_message}.")
    else:
        lines.append("No newer server version is available.")
        show_steps = False
    if show_steps and result.manual_steps:
        lines += ["To upgrade it by hand:", *_indented(result.manual_steps)]
    return lines


def _in_progress_lines(upgrade: UpgradeInProgress | None) -> list[str]:
    if upgrade is None:
        return []
    versions = f"from {upgrade.previous_version} to {upgrade.target_version}"
    return [f"An upgrade {versions} is in progress ({upgrade.phase})."]


def _last_upgrade_lines(upgrade: LastUpgrade | None) -> list[str]:
    if upgrade is None:
        return []
    previous = upgrade.previous_version
    ending = {
        UpgradeOutcome.SUCCEEDED: "succeeded",
        UpgradeOutcome.ROLLED_BACK: f"failed, {previous} was put back",
        UpgradeOutcome.ROLLBACK_FAILED: f"failed, and putting {previous} back failed too",
        UpgradeOutcome.NOT_STARTED: "did not start, nothing was installed",
    }[upgrade.outcome]
    versions = f"{previous} to {upgrade.target_version}"
    lines = [f"Last upgrade: {versions} {ending} ({upgrade.finished_at})."]
    if upgrade.error is not None:
        lines.append(f"  Upgrade error: {upgrade.error}")
    if upgrade.rollback_error is not None:
        lines.append(f"  Rollback error: {upgrade.rollback_error}")
    if upgrade.outcome is UpgradeOutcome.ROLLBACK_FAILED and upgrade.manual_steps:
        lines += ["To repair the server by hand:", *_indented(upgrade.manual_steps)]
    return lines


def _indented(steps: tuple[str, ...]) -> list[str]:
    return [f"  {step}" for step in steps]
