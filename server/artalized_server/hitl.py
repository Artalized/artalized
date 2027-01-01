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

from .state import HitLItem
from .store import SQLiteStateStore

# Default poll interval. Matches the run-state-change broadcast loop so HITL
# pauses surface in roughly the same wall-clock time as run lifecycle
# transitions. Earlier 60–120 s long-poll semantics are obsolete now that the
# trigger → monitor flow (REQ-SERVER-016) is realtime.
DEFAULT_POLL_INTERVAL = 1


class HitLPoller:
    """Periodically scans the store for pending HitL items and delivers them via callback.

    Pending items are re-delivered on every cycle. The client-side map is
    keyed by stable DAG node id and dedupes idempotently, so repeated
    deliveries cost a single broadcast envelope per item per cycle and keep
    late-connecting UIs in sync without a separate snapshot request.
    """

    def __init__(
        self,
        store: SQLiteStateStore,
        interval_seconds: int = DEFAULT_POLL_INTERVAL,
        on_items: Callable[[list[HitLItem]], Awaitable[None]] | None = None,
    ) -> None:
        self._store = store
        self._interval = interval_seconds
        self._on_items = on_items
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._task = asyncio.create_task(self._poll_loop())

    async def stop(self) -> None:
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
            await asyncio.sleep(self._interval)
            await self._poll_once()

    async def _poll_once(self) -> None:
        items = await asyncio.to_thread(self._store.list_pending_hitl_items)
        if not items:
            return

        if self._on_items:
            await self._on_items(items)
