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

"""Invalidation of the remembered generated-pack key by a file watcher the host process drives.

The remembered key (see `generation_key`) is only trusted after a fingerprint check that stats
every file the key reads. A host that runs for a long time, such as the server, can instead
watch exactly those files and be told when one changes. This module is the pipeline's side of
that arrangement and holds no watcher itself, because the pipeline must not import the server:

* a host installs a :class:`KeyWatchDriver`, which watches directories and reports what it sees
  back through :func:`report_key_input_change` and :func:`report_key_watch_lost`;
* `generation_key` describes what feeds one key as a :class:`KeyWatchPlan` and asks the
  registry to :meth:`GenerationKeyInvalidation.begin` a watch before it reads any file;
* every change that falls inside a plan bumps that entry's epoch, and a remembered key whose
  epoch no longer matches is not served.

Nothing here makes the watcher a correctness dependency. Without a driver, or while an entry's
watch is not healthy, :meth:`GenerationKeyInvalidation.current_epoch` answers None and the
caller falls back to the per-request fingerprint check.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol

# After a driver refused a watch (watch limit reached, unreadable directory), the entry is not
# offered to it again for this long, so a request that cannot be watched pays no repeated cost.
WATCH_RETRY_SECONDS = 30.0

CacheKey = tuple[Path, str]


@dataclass(frozen=True)
class WatchRoot:
    """One directory a driver watches, with every directory below it when *recursive*."""

    path: Path
    recursive: bool


@dataclass(frozen=True)
class KeyWatchPlan:
    """What feeds one remembered key, in the terms a watcher needs.

    *identity* names the declaration the plan was built from, so a remembered key is never
    served for a different generator checkout or a different set of declared inputs.
    *is_relevant* answers whether a changed absolute path can change the key; it is not part
    of the plan's equality.
    """

    identity: tuple
    roots: tuple[WatchRoot, ...]
    is_relevant: Callable[[str], bool] = field(compare=False)


class KeyWatchDriver(Protocol):
    """The host's watcher: what the registry asks of it."""

    def watch(self, cache_key: CacheKey, roots: tuple[WatchRoot, ...]) -> bool:
        """Watch exactly *roots* for the entry; True when every root is watched and healthy."""

    def is_healthy(self, cache_key: CacheKey) -> bool:
        """Whether the entry's watches are all alive."""


@dataclass
class _WatchState:
    plan: KeyWatchPlan
    epoch: int = 0
    healthy: bool = False


class GenerationKeyInvalidation:
    """The registry between the remembered key and the host's watcher.

    All state is guarded by one lock that is never held while calling the driver: the
    driver's observer thread reports changes into the registry, and a driver call made under
    the lock could wait on that thread while it waits on the lock.
    """

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._driver: KeyWatchDriver | None = None
        self._states: dict[CacheKey, _WatchState] = {}
        self._retry_not_before: dict[CacheKey, float] = {}

    def install_driver(self, driver: KeyWatchDriver) -> None:
        """Let *driver* watch from now on; the entries of a previous driver are forgotten."""
        with self._lock:
            self._driver = driver
            self._forget_all()

    def uninstall_driver(self, driver: KeyWatchDriver) -> None:
        """Stop relying on *driver*, unless another driver has replaced it since."""
        with self._lock:
            if self._driver is driver:
                self._driver = None
                self._forget_all()

    def begin(self, cache_key: CacheKey, plan: KeyWatchPlan) -> int | None:
        """Watch what *plan* names and return the epoch to record before reading any file.

        None when no driver is installed or the driver cannot watch the entry now; the
        caller then keeps today's per-request check. The watch is live before this returns,
        so a change made after the returned epoch was read bumps the epoch.
        """
        with self._lock:
            driver = self._driver
            if driver is None or self._clock() < self._retry_not_before.get(cache_key, 0.0):
                return None
            state = self._states.get(cache_key)
            if state is None:
                state = self._states[cache_key] = _WatchState(plan)
            else:
                state.plan = plan
        watched = driver.watch(cache_key, plan.roots)
        with self._lock:
            state = self._states.get(cache_key)
            if self._driver is not driver or state is None:
                return None
            if watched:
                if not state.healthy:
                    state.epoch += 1
                state.healthy = True
                self._retry_not_before.pop(cache_key, None)
                return state.epoch
            self._lose(state)
            self._retry_not_before[cache_key] = self._clock() + WATCH_RETRY_SECONDS
            return None

    def current_epoch(self, cache_key: CacheKey, identity: tuple) -> int | None:
        """Return the entry's epoch while its watch is healthy and built for *identity*, else None."""
        with self._lock:
            driver = self._driver
            state = self._states.get(cache_key)
            if driver is None or state is None or not state.healthy:
                return None
            if state.plan.identity != identity:
                return None
            epoch = state.epoch
        if driver.is_healthy(cache_key):
            return epoch
        with self._lock:
            state = self._states.get(cache_key)
            if state is not None:
                self._lose(state)
        return None

    def report_change(self, changed_path: str) -> None:
        """Invalidate every entry whose plan finds *changed_path* relevant."""
        with self._lock:
            watched = list(self._states.values())
        # Relevance may stat the disk, so it is decided outside the lock.
        affected = [state for state in watched if state.plan.is_relevant(changed_path)]
        with self._lock:
            for state in affected:
                state.epoch += 1

    def report_lost(self) -> None:
        """Take every entry off its watch: events were lost, so nothing seen can be trusted."""
        with self._lock:
            for state in self._states.values():
                self._lose(state)

    @staticmethod
    def _lose(state: _WatchState) -> None:
        state.healthy = False
        state.epoch += 1

    def _forget_all(self) -> None:
        self._states.clear()
        self._retry_not_before.clear()


KEY_INVALIDATION = GenerationKeyInvalidation()


def install_key_watch_driver(driver: KeyWatchDriver) -> None:
    """Install the host's watcher; called when a long-running host starts."""
    KEY_INVALIDATION.install_driver(driver)


def uninstall_key_watch_driver(driver: KeyWatchDriver) -> None:
    """Remove the host's watcher; called when that host stops."""
    KEY_INVALIDATION.uninstall_driver(driver)


def report_key_input_change(changed_path: str) -> None:
    """Report that *changed_path* was created, modified, moved or deleted."""
    KEY_INVALIDATION.report_change(changed_path)


def report_key_watch_lost() -> None:
    """Report that the watcher lost events or died, so no remembered key may rest on it."""
    KEY_INVALIDATION.report_lost()
