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

"""Whether a run may start now: no run starts while the server is being upgraded (REQ-PLATFORM-081).

The upgrade ends the server, and the owner confirmed only the runs that were active when it began.
`RunMonitorStore` creates and resumes every run inside `starting`, so no way to start a run can miss
the rule. Its callers only decide what a refusal means: what a person asks for is refused with the
reason, and work the server starts by itself waits, so that it is not lost.
"""

import asyncio
import threading
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import TypeVar

from artalized_pipeline.upgrade_state import read_upgrade_in_progress

__all__ = ["RunStartGate", "UpgradeInProgressError"]

_POLL_SECONDS = 1.0

_Started = TypeVar("_Started")


class UpgradeInProgressError(Exception):
    """No run may start, because the server is being upgraded. The message is safe to show."""


class RunStartGate:
    """Closed while the marker of a running upgrade exists; always open without a directory.

    The marker is read on every question, because another process renews and removes it. An expired
    marker is that of a dead upgrade and closes nothing.
    """

    def __init__(self, upgrade_directory: Path | None = None) -> None:
        self._upgrade_directory = upgrade_directory
        self._lock = threading.Lock()

    @contextmanager
    def starting(self) -> Iterator[None]:
        """Hold the gate open while a run is created or resumed.

        Raises:
            UpgradeInProgressError: an upgrade is in progress; nothing may be written.
        """
        with self._lock:
            refusal = self.refusal()
            if refusal is not None:
                raise UpgradeInProgressError(refusal)
            yield

    @contextmanager
    def closing(self) -> Iterator[None]:
        """Keep every start out while an upgrade is marked and the active runs are listed, so that
        a run either is on that list or is refused."""
        with self._lock:
            yield

    def refusal(self) -> str | None:
        """Why no run may start now, naming the upgrade, or None. Reads a file."""
        upgrade = None
        if self._upgrade_directory is not None:
            upgrade = read_upgrade_in_progress(self._upgrade_directory)
        if upgrade is None:
            return None
        return (
            f"an upgrade of this server to version {upgrade.target_version} is in progress; "
            "try again once it has ended"
        )

    async def wait_until_open(self) -> None:
        """Return once no upgrade is in progress."""
        while await asyncio.to_thread(self.refusal) is not None:
            await asyncio.sleep(_POLL_SECONDS)

    async def start_when_open(self, start: Callable[[], Awaitable[_Started]]) -> _Started:
        """Await `start` once no upgrade is in progress, and again when one refused it meanwhile."""
        while True:
            await self.wait_until_open()
            try:
                return await start()
            except UpgradeInProgressError:
                continue
