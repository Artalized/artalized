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

"""Platform detection and the `ServiceManager` factory the CLI command layer calls."""

import sys

from .base import ServiceManager, ServiceManagerError
from .launchd import LaunchdServiceManager
from .systemd import SystemdUserServiceManager
from .windows_task import WindowsTaskServiceManager

_LINUX = "linux"
_DARWIN = "darwin"
_WINDOWS = "windows"


def current_platform() -> str:
    """Return one of ``"linux"``, ``"darwin"``, ``"windows"``, or the raw `sys.platform` value
    for anything else (there is no fourth managed-service backend to route to)."""
    if sys.platform.startswith("linux"):
        return _LINUX
    if sys.platform == "darwin":
        return _DARWIN
    if sys.platform.startswith("win"):
        return _WINDOWS
    return sys.platform


def build_service_manager(platform: str | None = None) -> ServiceManager:
    """Return the `ServiceManager` for ``platform`` (default: the running platform).

    Raises :class:`ServiceManagerError` for a platform with no managed-service backend, so the
    CLI command layer surfaces a clear message instead of an import error.
    """
    resolved = platform if platform is not None else current_platform()
    if resolved == _LINUX:
        return SystemdUserServiceManager()
    if resolved == _DARWIN:
        return LaunchdServiceManager()
    if resolved == _WINDOWS:
        return WindowsTaskServiceManager()
    raise ServiceManagerError(
        f"No managed-service backend is available for platform {resolved!r}. "
        "Supported platforms: Linux (systemd user unit), macOS (launchd), Windows (Task "
        "Scheduler)."
    )
