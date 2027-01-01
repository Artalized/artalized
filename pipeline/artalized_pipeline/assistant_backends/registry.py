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

"""Registry of assistant backends, keyed by the ``ai_tool`` name."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager

from .base import AssistantBackend

_BACKENDS: dict[str, AssistantBackend] = {}
_execution_fallback: Callable[[str], AssistantBackend] | None = None


class UnknownAssistantBackendError(LookupError):
    """Raised when an ``ai_tool`` names no registered backend."""

    def __init__(self, name: str, registered: tuple[str, ...]) -> None:
        self.name = name
        self.registered = registered
        super().__init__(
            f"ai_tool '{name}' names no registered assistant backend; "
            f"registered backends: {', '.join(sorted(registered)) or '(none)'}"
        )


def register_backend(backend: AssistantBackend, *, replace: bool = False) -> None:
    """Register ``backend`` under its name; refuse a duplicate unless ``replace``."""
    if backend.name in _BACKENDS and not replace:
        raise ValueError(f"assistant backend '{backend.name}' is already registered")
    _BACKENDS[backend.name] = backend


def unregister_backend(name: str) -> None:
    """Remove a backend; unknown names are ignored."""
    _BACKENDS.pop(name, None)


def registered_backend_names() -> tuple[str, ...]:
    """Return the registered names in sorted order."""
    return tuple(sorted(_BACKENDS))


def get_backend(name: str) -> AssistantBackend:
    """Return the backend for ``name`` or raise :class:`UnknownAssistantBackendError`."""
    backend = _BACKENDS.get(name)
    if backend is None:
        raise UnknownAssistantBackendError(name, registered_backend_names())
    return backend


def set_execution_fallback(factory: Callable[[str], AssistantBackend] | None) -> None:
    """Install the factory used for names nobody registered at execution time."""
    global _execution_fallback
    _execution_fallback = factory


def resolve_backend_for_execution(name: str) -> AssistantBackend:
    """Return the registered backend, else the runtime fallback.

    Direct runner calls in unit tests use names that never pass startup
    validation; production validation uses the strict :func:`get_backend`.
    """
    backend = _BACKENDS.get(name)
    if backend is None and _execution_fallback is not None:
        backend = _execution_fallback(name)
    if backend is None:
        raise UnknownAssistantBackendError(name, registered_backend_names())
    return backend


@contextmanager
def registered_backend(backend: AssistantBackend) -> Iterator[AssistantBackend]:
    """Register ``backend`` for the duration of a ``with`` block."""
    register_backend(backend)
    try:
        yield backend
    finally:
        unregister_backend(backend.name)
