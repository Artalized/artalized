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

import threading
from dataclasses import dataclass
from typing import Callable, Literal

StreamSubscription = Callable[["OutputChunk"], None]


@dataclass(frozen=True)
class OutputChunk:
    """A single line of node output emitted during a pipeline node run.

    ``stream`` distinguishes raw subprocess output (``stdout``/``stderr``)
    from ``headline`` — a concise progress line a node emits for clients that
    render per-node progress. Clients that do not recognise a stream value
    ignore it.
    """

    run_id: str
    node_run_id: str
    text: str
    stream: Literal["stdout", "stderr", "headline"]


class StreamRegistry:
    """Thread-safe producer/subscriber registry for node output streams.

    Producers (script nodes) call :meth:`emit`; subscribers (server layer)
    register synchronous callbacks via :meth:`subscribe`. Callbacks are
    invoked synchronously from the producer thread, so server-side callers
    must use ``loop.call_soon_threadsafe`` to forward chunks into an asyncio
    event loop without blocking the producer.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subscribers: dict[tuple[str, str], list[StreamSubscription]] = {}

    def subscribe(
        self,
        run_id: str,
        node_run_id: str,
        callback: StreamSubscription,
    ) -> Callable[[], None]:
        """Register a callback for a specific (run_id, node_run_id) pair.

        Returns an unsubscribe callable that removes this callback. Callers
        must invoke it when done (process exited, connection closed, etc.)
        to prevent stale entries from accumulating.
        """
        key = (run_id, node_run_id)
        with self._lock:
            if key not in self._subscribers:
                self._subscribers[key] = []
            self._subscribers[key].append(callback)

        def _unsubscribe() -> None:
            with self._lock:
                subs = self._subscribers.get(key)
                if subs is None:
                    return
                try:
                    subs.remove(callback)
                except ValueError:
                    pass
                if not subs:
                    self._subscribers.pop(key, None)

        return _unsubscribe

    def emit(self, chunk: OutputChunk) -> None:
        """Deliver a chunk to all subscribers registered for its (run_id, node_run_id) pair.

        Acquires the lock only long enough to snapshot the subscriber list;
        callbacks are invoked outside the lock to prevent deadlocks.
        """
        key = (chunk.run_id, chunk.node_run_id)
        with self._lock:
            handlers = list(self._subscribers.get(key, []))
        for handler in handlers:
            handler(chunk)

    def clear(self, run_id: str, node_run_id: str) -> None:
        """Remove all subscribers for a (run_id, node_run_id) pair."""
        with self._lock:
            self._subscribers.pop((run_id, node_run_id), None)
