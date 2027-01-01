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

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timezone

from artalized_pipeline.cron import cron_matches, validate_cron


@dataclass
class ScheduleEntry:
    """A registered schedule: pipeline ID and cron expression."""

    pipeline_id: str
    cron: str


class Scheduler:
    """Cron-based scheduler that triggers pipelines at configured times.

    Evaluates registered cron expressions once per poll interval. When the
    current minute matches a pipeline's cron expression, the trigger callback
    is invoked. Each pipeline fires at most once per matching minute.
    """

    def __init__(
        self,
        poll_interval: int = 30,
        on_trigger: Callable[[str], Awaitable[None]] | None = None,
    ) -> None:
        self._entries: dict[str, ScheduleEntry] = {}
        self._poll_interval = poll_interval
        self._on_trigger = on_trigger
        self._task: asyncio.Task | None = None
        self._last_fired: dict[str, str] = {}

    def register(self, pipeline_id: str, cron: str) -> None:
        """Register a pipeline with a cron schedule.

        Args:
            pipeline_id: Pipeline to trigger on schedule match.
            cron: Cron expression (5 fields: minute hour day-of-month month day-of-week).
                  Supports: numbers, ``*``, ``,`` (lists), ``-`` (ranges), ``/`` (steps).
        """
        validate_cron(cron)
        self._entries[pipeline_id] = ScheduleEntry(
            pipeline_id=pipeline_id,
            cron=cron,
        )

    def unregister(self, pipeline_id: str) -> None:
        """Remove a pipeline from scheduled execution."""
        self._entries.pop(pipeline_id, None)
        self._last_fired.pop(pipeline_id, None)

    def registered_crons(self) -> dict[str, str]:
        """Return the cron expression of every registered pipeline, keyed by pipeline ID."""
        return {entry.pipeline_id: entry.cron for entry in self._entries.values()}

    async def start(self) -> None:
        """Start the scheduling loop."""
        self._task = asyncio.create_task(self._poll_loop())

    async def stop(self) -> None:
        """Stop the scheduling loop."""
        if self._task:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def _poll_loop(self) -> None:
        while True:
            await asyncio.sleep(self._poll_interval)
            await self._check_schedules()

    async def _check_schedules(self) -> None:
        """Evaluate all cron expressions against the current time."""
        now = datetime.now(timezone.utc)
        minute_key = now.strftime("%Y-%m-%d %H:%M")

        for entry in list(self._entries.values()):
            if self._last_fired.get(entry.pipeline_id) == minute_key:
                continue
            if cron_matches(entry.cron, now):
                self._last_fired[entry.pipeline_id] = minute_key
                if self._on_trigger:
                    await self._on_trigger(entry.pipeline_id)
