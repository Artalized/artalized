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

"""A memo of what one start derivation reads, so each pipeline file is read once.

Deriving the entry plan of a start validates the pipeline and then every pipeline it
calls, and each validation walks the called pipelines of its own subtree again. A
pipeline that calls implement, verify and finalize several times therefore parsed the
same files dozens of times (about 20 s for a long lifecycle pipeline).

The memo lives for one derivation only (`startup_memo_scope`). A request that starts
another derivation starts with an empty memo, so a file or a pack that changed between
two requests is read again. Inside a derivation the memo is keyed by the file's path,
modification time and size, and it hands out a private copy every time: startup validation
writes the binding profile, the resolved tool, the parallel levels and more onto the
config it returns, and none of that may reach another caller.

Only a successful result is kept, so a configuration error is raised again by every
call that meets it and refuses the start exactly as before.
"""

import copy
import functools
import pickle
from collections.abc import Callable, Hashable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import ParamSpec, TypeVar

from artalized_pipeline.pack_resolution import remembered_pack_roots_scope
from artalized_pipeline.script_interpreter import ProbeCache

_Value = TypeVar("_Value")
_Parameters = ParamSpec("_Parameters")


def file_version(path: Path) -> tuple[int, int] | None:
    """Return `(modification time in ns, size)` of *path*, or `None` when it cannot be read."""
    try:
        stat = path.stat()
    except OSError:
        return None
    return stat.st_mtime_ns, stat.st_size


class StartupMemo:
    """The parsed and validated pipeline configs of one start derivation."""

    def __init__(self) -> None:
        self._parsed: dict[Hashable, object] = {}
        self._validated: dict[Hashable, object] = {}
        self._resolved: dict[Hashable, object] = {}
        # The outcome of a probe of an interpreter importing a platform module does not
        # depend on the pipeline that asked, so every validation of a derivation shares it.
        self.import_probes: ProbeCache = {}

    def resolved(self, key: Hashable, resolve: Callable[[], _Value]) -> _Value:
        """Return the answer under *key*, resolving it on the first ask; for immutable answers only."""
        if key not in self._resolved:
            self._resolved[key] = resolve()
        return self._resolved[key]  # type: ignore[return-value]

    def parsed(self, key: Hashable, load: Callable[[], _Value]) -> _Value:
        """Return a private copy of the parsed config under *key*, loading it on the first ask."""
        return _private_copy(self._parsed, key, load)

    def validated(self, key: Hashable, validate: Callable[[], _Value]) -> _Value:
        """Return a private copy of the validated config under *key*, validating it on the first ask."""
        return _private_copy(self._validated, key, validate)


def _private_copy(
    table: dict[Hashable, object], key: Hashable, build: Callable[[], _Value]
) -> _Value:
    """Return a new object equal to what *build* made for *key*; *build* runs on the first ask.

    The value is frozen as pickle bytes, so every ask, the first included, gets its own
    unpickled copy, which is several times cheaper than a deep copy of a config. A value
    that cannot be pickled is kept as itself and deep-copied on every ask.
    """
    if key not in table:
        value = build()
        try:
            table[key] = pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)
        except (pickle.PicklingError, TypeError, AttributeError):
            table[key] = value
    frozen = table[key]
    if isinstance(frozen, bytes):
        return pickle.loads(frozen)  # noqa: S301 -- bytes this process froze a moment ago
    return copy.deepcopy(frozen)  # type: ignore[return-value]


_ACTIVE_MEMO: ContextVar[StartupMemo | None] = ContextVar("startup_memo", default=None)


def active_startup_memo() -> StartupMemo | None:
    """Return the memo of the derivation in progress, or `None` outside one."""
    return _ACTIVE_MEMO.get()


@contextmanager
def startup_memo_scope() -> Iterator[StartupMemo]:
    """Open the memo of one start derivation; a scope opened inside another joins it."""
    existing = _ACTIVE_MEMO.get()
    if existing is not None:
        yield existing
        return
    memo = StartupMemo()
    token = _ACTIVE_MEMO.set(memo)
    try:
        # The layers a pack resolves through are read once per derivation as well.
        with remembered_pack_roots_scope():
            yield memo
    finally:
        _ACTIVE_MEMO.reset(token)


def derivation_scoped(function: Callable[_Parameters, _Value]) -> Callable[_Parameters, _Value]:
    """Run *function* as one start derivation: it reads each pipeline file once."""

    @functools.wraps(function)
    def run_in_scope(*args: _Parameters.args, **kwargs: _Parameters.kwargs) -> _Value:
        with startup_memo_scope():
            return function(*args, **kwargs)

    return run_in_scope
