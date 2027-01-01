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

"""Whether this server can upgrade itself, and how to upgrade it by hand.

Both answers come from local facts and from what the update check already found, so nothing here
makes a request.
"""

import os
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum

from artalized_pipeline.update_index import IndexConfigurationError
from artalized_pipeline.update_install import (
    Installation,
    InstallMethod,
    build_install_commands,
)

__all__ = [
    "RESTART_COMMAND",
    "Blocker",
    "UpgradeBlocker",
    "find_blocker",
    "manual_upgrade_steps",
]

RESTART_COMMAND = "artalized server restart"
#: How the CLI's Windows backend stops the service. This package cannot import the CLI, so
#: cli/tests/test_service_windows_task.py compares it with `stop_commands_before_install`.
_WINDOWS_STOP_COMMAND = "schtasks /end /tn ArtalizedServer"


class UpgradeBlocker(StrEnum):
    """Why a server cannot upgrade itself. The server adds `not_owner` for the caller."""

    UPGRADE_IN_PROGRESS = "upgrade_in_progress"
    UPDATE_CHECK_OFF = "update_check_off"
    CHECKOUT_INSTALL = "checkout_install"
    LOCAL_PATH_INSTALL = "local_path_install"
    UNKNOWN_INSTALL = "unknown_install"
    NOT_REGISTERED = "not_registered"
    CHECK_UNAVAILABLE = "check_unavailable"
    INSTALLER_MISSING = "installer_missing"
    NO_NEWER_VERSION = "no_newer_version"
    UNKNOWN_API_MAJOR = "unknown_api_major"


@dataclass(frozen=True)
class Blocker:
    reason: UpgradeBlocker
    message: str


def find_blocker(
    installation: Installation,
    running_version: str,
    newer_version: str | None,
    *,
    registered_service: bool,
    update_check_on: bool = True,
    upgrade_in_progress: bool = False,
    unavailable_reason: str | None = None,
    public_api_major: int | None = None,
    public_api_major_reason: str | None = None,
    environ: Mapping[str, str] | None = None,
) -> Blocker | None:
    """The first thing that keeps this server from upgrading itself to `newer_version`, if any.

    What the user cannot change by waiting for a release comes first.
    """
    method, path = installation.method, installation.source_path
    if upgrade_in_progress:
        found = Blocker(UpgradeBlocker.UPGRADE_IN_PROGRESS, "an upgrade is already in progress")
    elif not update_check_on:
        found = Blocker(
            UpgradeBlocker.UPDATE_CHECK_OFF, "the update check is switched off on this server"
        )
    elif method is InstallMethod.CHECKOUT:
        found = Blocker(
            UpgradeBlocker.CHECKOUT_INSTALL, f"this server runs from the checkout at {path}"
        )
    elif method is InstallMethod.LOCAL_PATH:
        found = Blocker(UpgradeBlocker.LOCAL_PATH_INSTALL, f"this server was installed from {path}")
    elif method is InstallMethod.UNKNOWN:
        found = Blocker(
            UpgradeBlocker.UNKNOWN_INSTALL,
            installation.problem or "it is not known how this server was installed",
        )
    elif not registered_service:
        found = Blocker(
            UpgradeBlocker.NOT_REGISTERED, "this server does not run as the registered service"
        )
    elif unavailable_reason is not None:
        found = Blocker(UpgradeBlocker.CHECK_UNAVAILABLE, unavailable_reason)
    elif not _installer_found(installation, running_version, environ):
        tool = "uv" if method is InstallMethod.UV_TOOL else "pipx"
        found = Blocker(
            UpgradeBlocker.INSTALLER_MISSING, f"{tool} is not on the PATH of this server"
        )
    elif newer_version is None:
        found = Blocker(UpgradeBlocker.NO_NEWER_VERSION, "no newer version is available")
    elif public_api_major is None:
        found = Blocker(
            UpgradeBlocker.UNKNOWN_API_MAJOR,
            public_api_major_reason or f"the public API major of {newer_version} is not known",
        )
    else:
        found = None
    return found


def _installer_found(
    installation: Installation, running_version: str, environ: Mapping[str, str] | None
) -> bool:
    return build_install_commands(
        installation, running_version, environ=environ
    ).upgrade.installer_found


def manual_upgrade_steps(
    installation: Installation,
    running_version: str,
    newer_version: str | None = None,
    *,
    registered_service: bool,
    environ: Mapping[str, str] | None = None,
    windows: bool | None = None,
) -> tuple[str, ...]:
    """What a user does to upgrade this server by hand, in order.

    A step is a command to run exactly as it stands, or a sentence that ends with a period.
    """
    on_windows = os.name == "nt" if windows is None else windows
    if installation.method is InstallMethod.CHECKOUT:
        steps = [f"Update the checkout at {installation.source_path}."]
    elif installation.method is InstallMethod.LOCAL_PATH:
        steps = [f"Update {installation.source_path} and install artalized from it again."]
    elif installation.method is InstallMethod.UNKNOWN:
        steps = ["Upgrade the artalized package with the tool that installed it."]
    else:
        steps = _install_steps(installation, running_version, newer_version, environ, on_windows)
    if on_windows and registered_service:
        # Windows cannot replace the files of a running program.
        steps = [_WINDOWS_STOP_COMMAND, *steps, RESTART_COMMAND]
    elif on_windows:
        steps = ["Stop the server.", *steps, "Start the server again."]
    else:
        steps = [*steps, RESTART_COMMAND]
    return tuple(steps)


def _install_steps(
    installation: Installation,
    running_version: str,
    newer_version: str | None,
    environ: Mapping[str, str] | None,
    windows: bool,
) -> list[str]:
    try:
        command = build_install_commands(
            installation, running_version, newer_version, environ=environ, windows=windows
        ).upgrade
    except IndexConfigurationError as error:
        # A command without the index could install a package of the same name from PyPI.
        return [
            f"Repair the package index configuration: {error}.",
            "Upgrade the artalized package with the tool that installed it.",
        ]
    steps = [command.shown]
    if command.credentials_left_out:
        steps.insert(0, "Add the credentials of the package index to the next command.")
    return steps
