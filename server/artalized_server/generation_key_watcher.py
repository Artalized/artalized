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

"""The server's file watcher behind the remembered generated-pack key.

A listing asks for the content key of every generated pack it resolves. The pipeline checks a
fingerprint of everything the key reads on each request, which costs a `git ls-files` and a
stat of about two thousand generator files. While this watcher runs, the pipeline instead asks
it to watch those files and serves the remembered key until it is told one changed.

:class:`GenerationKeyWatcher` is the driver the pipeline's registry
(`artalized_pipeline.generation_key_watch`) calls. It owns one ``watchdog`` observer, schedules
the directories a key reads when the pipeline first remembers that key, and forwards what the
observer sees to the registry, which decides what each path means for each key. It never
decides correctness: a watch that cannot be set up, that the platform limits, or that dies makes
the pipeline fall back to its per-request check, which is what runs without this watcher.

The watcher exists only inside the server. The engine process and the command-line tools never
start it and keep the per-request check.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from typing import Any

from watchdog.events import FileSystemEvent, FileSystemEventHandler
from watchdog.observers import Observer
from watchdog.observers.api import ObservedWatch

from artalized_pipeline.generation_key_watch import (
    KEY_INVALIDATION,
    CacheKey,
    GenerationKeyInvalidation,
    WatchRoot,
)

logger = logging.getLogger(__name__)

# Each scheduled root costs an operating-system watch of every directory under it, and on some
# systems a notification handle of its own, which the user account shares with every other
# program. Beyond this many roots a new entry is left to the per-request check.
MAX_WATCHED_ROOTS = 32

# Events that report a read, not a change. The pipeline's own reads of the files while it
# computes a key would otherwise invalidate the key it just remembered.
_READ_ONLY_EVENT_TYPES = frozenset({"opened", "closed_no_write"})
_EVENTS_LOST_EVENT_TYPE = "events_lost"
_MODIFIED_EVENT_TYPE = "modified"


class _ChangeHandler(FileSystemEventHandler):
    """Forward every event that can change a file to the registry."""

    def __init__(self, invalidation: GenerationKeyInvalidation) -> None:
        self._invalidation = invalidation

    def on_any_event(self, event: FileSystemEvent) -> None:
        if event.event_type == _EVENTS_LOST_EVENT_TYPE:
            self._invalidation.report_lost()
        elif not self._reports_no_change(event):
            for path in (event.src_path, getattr(event, "dest_path", "")):
                if path:
                    self._invalidation.report_change(_as_text(path))

    @staticmethod
    def _reports_no_change(event: FileSystemEvent) -> bool:
        # A directory's own modification is the shadow of a change to an entry in it, which is
        # reported on its own path.
        return event.event_type in _READ_ONLY_EVENT_TYPES or (
            event.is_directory and event.event_type == _MODIFIED_EVENT_TYPE
        )


def _as_text(path: str | bytes) -> str:
    return path.decode("utf-8", "surrogateescape") if isinstance(path, bytes) else path


class GenerationKeyWatcher:
    """Watch the directories the remembered generated-pack keys read, on request."""

    def __init__(
        self,
        invalidation: GenerationKeyInvalidation = KEY_INVALIDATION,
        observer_factory: Callable[[], Any] = Observer,
        max_watched_roots: int = MAX_WATCHED_ROOTS,
    ) -> None:
        self._invalidation = invalidation
        self._observer = observer_factory()
        self._max_watched_roots = max_watched_roots
        self._handler = _ChangeHandler(invalidation)
        self._lock = threading.Lock()
        self._scheduled: dict[WatchRoot, ObservedWatch] = {}
        self._roots_of_entry: dict[CacheKey, frozenset[WatchRoot]] = {}
        self._started = False

    def start(self) -> None:
        """Start observing and take over the pipeline's invalidation registry."""
        try:
            self._observer.start()
        except Exception:
            logger.warning(
                "generated-pack key watcher did not start; keys are checked per request",
                exc_info=True,
            )
            return
        self._started = True
        self._invalidation.install_driver(self)

    def stop(self) -> None:
        """Hand the registry back and stop the observer; every key is checked per request again."""
        if not self._started:
            return
        self._started = False
        self._invalidation.uninstall_driver(self)
        self._observer.stop()
        self._observer.join()
        with self._lock:
            self._scheduled.clear()
            self._roots_of_entry.clear()

    def watch(self, cache_key: CacheKey, roots: tuple[WatchRoot, ...]) -> bool:
        """Watch exactly *roots* for the entry; True when every one is scheduled and alive."""
        with self._lock:
            if not self._started or not self._observer.is_alive():
                return False
            wanted = frozenset(roots)
            previous = self._roots_of_entry.get(cache_key, frozenset())
            self._roots_of_entry[cache_key] = wanted
            watched = all(self._ensure_scheduled(root, wanted) for root in roots)
            self._release_unused(previous - wanted)
            return watched

    def is_healthy(self, cache_key: CacheKey) -> bool:
        """Whether the observer and the emitter of every root of the entry are alive."""
        with self._lock:
            roots = self._roots_of_entry.get(cache_key)
            return bool(
                self._started
                and roots
                and self._observer.is_alive()
                and all(self._is_alive(root) for root in roots)
            )

    def _is_alive(self, root: WatchRoot) -> bool:
        watch = self._scheduled.get(root)
        return watch is not None and any(
            emitter.watch == watch and emitter.is_alive() for emitter in self._observer.emitters
        )

    def _ensure_scheduled(self, root: WatchRoot, wanted: frozenset[WatchRoot]) -> bool:
        if self._is_alive(root):
            return True
        self._unschedule(root)
        if len(self._scheduled) >= self._max_watched_roots:
            logger.info(
                "generated-pack key watcher is at its limit; %s is checked per request", root.path
            )
            return False
        try:
            self._scheduled[root] = self._observer.schedule(
                self._handler, str(root.path), recursive=root.recursive
            )
        except OSError as problem:
            logger.warning(
                "generated-pack key watcher cannot watch %s (%s); it is checked per request",
                root.path,
                problem,
            )
            return False
        return True

    def _release_unused(self, candidates: frozenset[WatchRoot]) -> None:
        in_use = set().union(*self._roots_of_entry.values()) if self._roots_of_entry else set()
        for root in candidates - in_use:
            self._unschedule(root)

    def _unschedule(self, root: WatchRoot) -> None:
        watch = self._scheduled.pop(root, None)
        if watch is not None:
            try:
                self._observer.unschedule(watch)
            except (KeyError, OSError, RuntimeError):
                logger.debug("generated-pack key watch of %s was already gone", root.path)
