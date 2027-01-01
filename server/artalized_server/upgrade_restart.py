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

"""Restart a registered server onto an upgraded package once no run is active (REQ-PLATFORM-078).

`uv tool upgrade artalized` replaces the installed files and runs no artalized code, so a service
left running keeps executing the replaced version until something restarts it. The registered
service starts the server with ``--restart-on-upgrade``, which makes the server compare the version
it started with against the installed distribution and, when they differ, re-execute itself through
the existing graceful restart path. A run is never interrupted: the restart waits until none is
active.
"""

import asyncio
import logging
from collections.abc import Callable

from artalized_pipeline.platform_version import UNKNOWN_VERSION

logger = logging.getLogger(__name__)

# How often the running server compares its own version with the installed one. An upgrade is
# a rare event and the restart is not urgent, so a minute keeps the cost of watching negligible.
DEFAULT_CHECK_INTERVAL_SECONDS = 60.0


class UpgradeRestartWatcher:
    """Request a restart once the installed version differs from the one this process started on.

    ``read_installed_version``, ``has_active_run`` and ``upgrade_in_progress`` are injected so the
    decision is testable without an upgrade or a running pipeline. ``on_upgrade`` is the graceful-restart request the
    server already uses for ``admin_restart``.
    """

    def __init__(
        self,
        *,
        running_version: str,
        read_installed_version: Callable[[], str],
        has_active_run: Callable[[], bool],
        on_upgrade: Callable[[], None],
        upgrade_in_progress: Callable[[], bool],
        interval_seconds: float = DEFAULT_CHECK_INTERVAL_SECONDS,
    ) -> None:
        self._running_version = running_version
        self._read_installed_version = read_installed_version
        self._has_active_run = has_active_run
        self._on_upgrade = on_upgrade
        self._upgrade_in_progress = upgrade_in_progress
        self._interval_seconds = interval_seconds

    def check_once(self) -> bool:
        """Request the restart when an upgrade is installed and no run is active; True if requested.

        During an upgrade that a supervisor carries out, the supervisor restarts the service.
        """
        installed = self._installed_version()
        upgraded = installed is not None and installed != self._running_version
        if not upgraded or self._upgrade_in_progress() or self._has_active_run():
            return False
        logger.info(
            "Installed version %s replaced the running %s; restarting onto it.",
            installed,
            self._running_version,
        )
        self._on_upgrade()
        return True

    async def run(self) -> None:
        """Poll until a restart has been requested."""
        while True:
            await asyncio.sleep(self._interval_seconds)
            if await asyncio.to_thread(self.check_once):
                return

    def _installed_version(self) -> str | None:
        """The installed version, or None while it cannot be read (an upgrade is mid-way)."""
        try:
            version = self._read_installed_version()
        except (OSError, ValueError):
            return None
        return None if version == UNKNOWN_VERSION else version
