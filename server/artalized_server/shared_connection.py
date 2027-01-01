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

"""One sqlite3 connection that many threads share (REQ-BUG-042).

`sqlite3` guards each single call on a shared connection, not a sequence of calls. Without
a lock, two threads interleave inside one transaction, and an exception between the write
and its commit leaves the implicit transaction open. That transaction keeps the database's
write lock, so every other connection to the file fails with "database is locked".

`SharedConnectionStore` closes both holes for a store that builds on it: a write runs in
`_writing()`, a read is decorated with `serialised_read`, and both hold the same lock.
"""

import functools
import sqlite3
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Concatenate, ParamSpec, TypeVar

_Store = TypeVar("_Store", bound="SharedConnectionStore")
_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


class SharedConnectionStore:
    """Base of a store whose methods run on one connection from any thread."""

    _not_open_message = "Store is not open"

    def __init__(self) -> None:
        self._conn: sqlite3.Connection | None = None
        # Re-entrant, so a write unit can call the store's own reads and writes.
        self._lock = threading.RLock()
        self._write_depth = 0

    def close(self) -> None:
        with self._lock:
            if self._conn:
                self._conn.close()
                self._conn = None

    def _require_open(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError(self._not_open_message)
        return self._conn

    @contextmanager
    def _writing(self) -> Iterator[sqlite3.Connection]:
        """Run one write unit: commit when the block ends, roll back when it raises.

        `BEGIN IMMEDIATE` takes the write lock first, so what the block reads is still true
        when it writes. A nested unit joins the outermost one, which alone commits or rolls
        back; an exception out of a nested unit must therefore not be swallowed inside the
        outer block.
        """
        with self._lock:
            conn = self._require_open()
            is_outermost = self._write_depth == 0
            if is_outermost and not conn.in_transaction:
                conn.execute("BEGIN IMMEDIATE")
            self._write_depth += 1
            try:
                yield conn
                if is_outermost:
                    conn.commit()
            except BaseException:
                if is_outermost:
                    conn.rollback()
                raise
            finally:
                self._write_depth -= 1


def serialised_read(
    method: Callable[Concatenate[_Store, _Parameters], _Result],
) -> Callable[Concatenate[_Store, _Parameters], _Result]:
    """Hold the store's lock for the whole read, so it never sees a half-written unit.

    The method must return fetched rows, not a cursor: a cursor would be read after the
    lock is released.
    """

    @functools.wraps(method)
    def locked(self: _Store, *args: _Parameters.args, **kwargs: _Parameters.kwargs) -> _Result:
        with self._lock:
            return method(self, *args, **kwargs)

    return locked
