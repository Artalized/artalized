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

"""Exclusive execution lock for git worktrees (REQ-PLATFORM-022).

Concurrent pipeline runs must not mutate the same git worktree at once. This
module provides `WorktreeLockStore`, an exclusive lock keyed by the worktree's
canonical filesystem path, recording the owning run id and acquisition time
(AC-001). A second run that attempts to acquire an already-held, still-active
lock is refused immediately with `WorktreeLockHeld`, which names the holding
run (AC-002). `release` is idempotent and safe to call unconditionally from a
`finally` block on every exit path -- success, failure, abort, or cancel -- so
no lock is ever leaked (AC-003). A lock whose owning run is no longer active
is stale and is reclaimed transparently by the next `acquire` call (AC-004).

Occupancy reporting (REQ-PLATFORM-058): `list_active_locks` lists every lock
whose owning run is still active (stale rows are skipped, never deleted), and
`acquire` reports the stale holder it overwrote via `reclaimed_run_id` and
whether the caller already held the lock via `already_held`, so a caller can
emit exactly one change event per real transition.

Persistence model: the lock table lives in the same physical state database
(`~/.artalized/state.db`) as `IdentityStore`'s `runs` table -- the two-writer
convention already governing that file (arch-003, `identity.py`) -- but this
module owns its own table and connection, mirroring the pattern
`SQLiteStateStore` and `IdentityStore` already use for sharing that file.
Staleness is judged by delegating to `IdentityStore.get_run`: per the spec's
recommended default, a lock is stale when its recorded owning run's status is
no longer `running` or `paused`, or the run record itself is gone.
"""

import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.timestamps import now_iso8601

# Matches the busy-timeout convention shared by `identity.py` / `state.py` --
# all writers of `~/.artalized/state.db` wait the same span for the SQLite
# WAL lock before raising `sqlite3.OperationalError`.
_BUSY_TIMEOUT_SECONDS = 30.0

# A run holding a worktree lock is still active while its status is one of
# these (identity.py `RunStatus`); any other status -- or no run record at
# all -- means the lock it left behind is stale (spec Notes recommended
# default for AC-004).
_ACTIVE_RUN_STATUSES = frozenset({RunStatus.RUNNING.value, RunStatus.PAUSED.value})

_SCHEMA_DDL = """
    PRAGMA journal_mode = WAL;

    CREATE TABLE IF NOT EXISTS worktree_locks (
        worktree_path TEXT PRIMARY KEY,
        run_id        TEXT NOT NULL,
        acquired_at   TEXT NOT NULL
    );
"""


class WorktreeLockHeld(RuntimeError):
    """Raised when a worktree lock is held by a different, still-active run."""

    def __init__(self, worktree_path: str, holding_run_id: str, acquired_at: str) -> None:
        self.worktree_path = worktree_path
        self.holding_run_id = holding_run_id
        self.acquired_at = acquired_at
        super().__init__(
            f"worktree '{worktree_path}' is locked by run '{holding_run_id}' "
            f"(acquired at {acquired_at}); refusing to operate on it concurrently"
        )


class WorktreeLockStore:
    """SQLite-backed exclusive lock keyed by worktree path."""

    def __init__(self, db_path: Path, identity_store: IdentityStore | None = None) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._db_path = db_path
        self._lock = threading.Lock()
        self._identity_store = (
            identity_store if identity_store is not None else IdentityStore(db_path)
        )
        self._init_schema()

    # ------------------------------------------------------------------
    # Connection / schema
    # ------------------------------------------------------------------

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self._db_path, check_same_thread=False, timeout=_BUSY_TIMEOUT_SECONDS
        )
        conn.row_factory = sqlite3.Row
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(_SCHEMA_DDL)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _normalize(worktree_path: str | Path) -> str:
        """Return the canonical path string a lock is keyed by.

        Resolving symlinks and relative segments means two callers naming the
        same worktree by different spellings (relative vs. absolute, through
        a symlink or not) contend for the same lock row rather than silently
        acquiring two independent ones.
        """
        return str(Path(worktree_path).resolve())

    def _owning_run_is_active(self, run_id: str) -> bool:
        run = self._identity_store.get_run(run_id)
        if run is None:
            return False
        return run["status"] in _ACTIVE_RUN_STATUSES

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def acquire(self, worktree_path: str | Path, run_id: str) -> dict:
        """Acquire the exclusive lock on `worktree_path` for `run_id`.

        Idempotent when `run_id` already holds the lock -- the existing
        record is returned unchanged (plus `reclaimed_run_id: None` and
        `already_held: True`). A fresh acquire carries `already_held: False`
        and `reclaimed_run_id` naming the stale holder it overwrote, if any. A lock held by a different, still-active
        run raises `WorktreeLockHeld` (AC-002). A lock held by a different run
        that is no longer active is stale and is reclaimed in place for
        `run_id` (AC-004).

        Raises:
            WorktreeLockHeld: the worktree is locked by a different run that
                is still `running` or `paused`.
        """
        normalized = self._normalize(worktree_path)
        acquired_at = now_iso8601()
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                existing = conn.execute(
                    "SELECT * FROM worktree_locks WHERE worktree_path = ?",
                    (normalized,),
                ).fetchone()
                if existing is not None and existing["run_id"] == run_id:
                    conn.rollback()
                    return {**dict(existing), "reclaimed_run_id": None, "already_held": True}
                if existing is not None and self._owning_run_is_active(existing["run_id"]):
                    holding_run_id = existing["run_id"]
                    holding_acquired_at = existing["acquired_at"]
                    conn.rollback()
                    raise WorktreeLockHeld(normalized, holding_run_id, holding_acquired_at)
                reclaimed_run_id = existing["run_id"] if existing is not None else None
                conn.execute(
                    "INSERT INTO worktree_locks (worktree_path, run_id, acquired_at) "
                    "VALUES (?, ?, ?) "
                    "ON CONFLICT(worktree_path) DO UPDATE SET "
                    "run_id = excluded.run_id, acquired_at = excluded.acquired_at",
                    (normalized, run_id, acquired_at),
                )
                conn.commit()
            except WorktreeLockHeld:
                raise
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        return {
            "worktree_path": normalized,
            "run_id": run_id,
            "acquired_at": acquired_at,
            "reclaimed_run_id": reclaimed_run_id,
            "already_held": False,
        }

    def release(self, worktree_path: str | Path, run_id: str) -> bool:
        """Release the lock on `worktree_path` if held by `run_id`.

        A no-op (returns `False`) when the lock is absent or held by a
        different run, so this is always safe to call unconditionally from a
        `finally` block on every exit path -- success, failure, abort, or
        cancel -- without leaking a lock or raising on a caller that never
        held it (AC-003).
        """
        normalized = self._normalize(worktree_path)
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                cursor = conn.execute(
                    "DELETE FROM worktree_locks WHERE worktree_path = ? AND run_id = ?",
                    (normalized, run_id),
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()
        return cursor.rowcount > 0

    def get_lock(self, worktree_path: str | Path) -> dict | None:
        """Return the raw lock record for `worktree_path`, or `None` if unlocked."""
        normalized = self._normalize(worktree_path)
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM worktree_locks WHERE worktree_path = ?",
                (normalized,),
            ).fetchone()
        return dict(row) if row is not None else None

    def list_active_locks(self) -> list[dict]:
        """Return every lock whose owning run is active, sorted by worktree path.

        Stale rows are skipped rather than deleted: reclaiming stays the job
        of `acquire`. Staleness uses `_owning_run_is_active`, the single
        definition shared with reclaim.
        """
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT worktree_path, run_id, acquired_at FROM worktree_locks "
                "ORDER BY worktree_path"
            ).fetchall()
        return [dict(row) for row in rows if self._owning_run_is_active(row["run_id"])]

    def is_stale(self, worktree_path: str | Path) -> bool:
        """Return whether `worktree_path` carries a lock whose owning run is inactive.

        `False` when the path is unlocked -- there is nothing to be stale.
        """
        lock = self.get_lock(worktree_path)
        if lock is None:
            return False
        return not self._owning_run_is_active(lock["run_id"])

    @contextmanager
    def hold(self, worktree_path: str | Path, run_id: str) -> Iterator[dict]:
        """Acquire the lock, yield its record, and release it on any exit.

        Convenience wrapper for callers that want AC-003's
        acquire/release-on-every-path guarantee without writing their own
        try/finally: the release happens whether the `with` body completes,
        raises, or is cancelled.
        """
        record = self.acquire(worktree_path, run_id)
        try:
            yield record
        finally:
            self.release(worktree_path, run_id)
