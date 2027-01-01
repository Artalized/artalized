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

"""Source-change hot-reload for local development (REQ-SERVER-003).

Opt-in via the server ``--reload`` flag. A :class:`SourceReloadWatcher` uses
``watchdog`` to observe the server source tree and, on any ``.py`` change,
invokes a caller-supplied reload callback. The server wires that callback to
the same graceful-restart path used by the admin ``restart`` endpoint
(REQ-CLI-011): the running process shuts down cleanly — closing active
WebSocket connections with a proper close frame — and re-executes itself with
the original argv (which still carries ``--reload``, so hot-reload survives the
restart).

The watcher is instantiated only when ``--reload`` is supplied, so a production
start neither observes the filesystem nor ever reloads.
"""

import logging
import threading
from collections.abc import Callable
from pathlib import Path

from watchdog.events import FileSystemEvent, FileSystemEventHandler
from watchdog.observers import Observer

logger = logging.getLogger(__name__)

# Editors emit a burst of filesystem events for a single save (write, attribute
# change, atomic rename). A short debounce coalesces the burst into one reload
# so the server is not restarted several times for one keystroke of Ctrl-S. The
# window is far below the 3-second reload budget (AC-002).
_DEBOUNCE_SECONDS = 0.3

_PYTHON_SUFFIX = ".py"


def server_source_root() -> Path:
    """Return the server source directory watched for hot-reload.

    Resolves to the ``artalized_server`` package directory — the tree that holds
    every server ``.py`` source file. Deriving it from ``__file__`` keeps the
    watch root correct regardless of the checkout location and avoids hardcoding
    a repository-relative path that would break outside a source checkout.
    """
    return Path(__file__).resolve().parent


def _event_touches_python_source(event: FileSystemEvent) -> bool:
    """Return whether a filesystem event concerns a ``.py`` file.

    Directory events never carry source content. For a move (atomic-save rename)
    the destination path is the file that now exists, so it — not the source
    path — decides relevance.
    """
    if event.is_directory:
        return False
    candidate = getattr(event, "dest_path", "") or event.src_path
    return str(candidate).endswith(_PYTHON_SUFFIX)


class _PySourceChangeHandler(FileSystemEventHandler):
    """Forward every ``.py`` create/modify/move event to a single callback."""

    def __init__(self, on_python_change: Callable[[], None]) -> None:
        self._on_python_change = on_python_change

    def _dispatch(self, event: FileSystemEvent) -> None:
        if _event_touches_python_source(event):
            self._on_python_change()

    def on_created(self, event: FileSystemEvent) -> None:
        self._dispatch(event)

    def on_modified(self, event: FileSystemEvent) -> None:
        self._dispatch(event)

    def on_moved(self, event: FileSystemEvent) -> None:
        self._dispatch(event)


class SourceReloadWatcher:
    """Watch the server source tree and fire a reload on any ``.py`` change.

    The reload callback is debounced so an editor's multi-event save triggers a
    single reload. ``watchdog`` runs its observer on a background thread and the
    debounce timer fires on a timer thread, so ``on_reload`` must be
    thread-safe — the server passes a callback that hands control back to the
    event loop via ``loop.call_soon_threadsafe``.
    """

    def __init__(
        self,
        on_reload: Callable[[], None],
        watch_path: Path | None = None,
        debounce_seconds: float = _DEBOUNCE_SECONDS,
    ) -> None:
        self._on_reload = on_reload
        self._watch_path = watch_path if watch_path is not None else server_source_root()
        self._debounce_seconds = debounce_seconds
        self._observer = Observer()
        self._observer.schedule(
            _PySourceChangeHandler(self._schedule_reload),
            str(self._watch_path),
            recursive=True,
        )
        self._timer_lock = threading.Lock()
        self._pending_timer: threading.Timer | None = None
        self._stopped = False

    @property
    def watch_path(self) -> Path:
        return self._watch_path

    def start(self) -> None:
        logger.info(
            "Hot-reload enabled: watching %s for .py changes (--reload)",
            self._watch_path,
        )
        self._observer.start()

    def stop(self) -> None:
        self._observer.stop()
        self._observer.join()
        with self._timer_lock:
            self._stopped = True
            if self._pending_timer is not None:
                self._pending_timer.cancel()
                self._pending_timer = None

    def _schedule_reload(self) -> None:
        """(Re)arm the debounce timer; the last event in a burst wins."""
        with self._timer_lock:
            if self._pending_timer is not None:
                self._pending_timer.cancel()
            timer = threading.Timer(self._debounce_seconds, self._fire_reload)
            timer.daemon = True
            self._pending_timer = timer
            timer.start()

    def _fire_reload(self) -> None:
        # A timer that already elapsed when stop() ran still lands here; suppress
        # it so the watcher never fires a reload after shutdown (the flag and the
        # pending-timer clear are both taken under the lock, then on_reload runs
        # outside it to avoid holding the lock across the callback).
        with self._timer_lock:
            if self._stopped:
                return
            self._pending_timer = None
        logger.info("Server source change detected — reloading")
        self._on_reload()
