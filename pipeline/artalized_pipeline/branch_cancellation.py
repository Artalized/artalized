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

"""Cancellation of one parallel fan-out branch (REQ-PIPELINE-138).

A concurrent fan-out dispatches its branches on worker threads. When one branch
fails under ``fail_fast`` the siblings still running must stop: each branch carries a
:class:`BranchCancellation` token in a context variable, so every blocking wait inside
the branch (a review gate, a dialogue turn) and every terminal write observes it, and
:func:`cancel_branch` ends the branch's in-flight node runs and its tool processes.
"""

from __future__ import annotations

import contextvars
import os
import signal
import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from .identity import IdentityStore, InvalidStateTransition, NodeRunStatus

_BUSY_TIMEOUT_SECONDS = 30.0

_CANCELLABLE_STATUSES: tuple[str, ...] = (
    NodeRunStatus.RUNNING.value,
    NodeRunStatus.HITL_NEEDED.value,
    NodeRunStatus.PAUSED.value,
    NodeRunStatus.RECOVERING.value,
)

CANCELLED_FAILURE_REASON = "cancelled: a sibling fan-out branch failed under fail_fast"


class BranchCancelled(Exception):
    """Raised inside a branch whose cancellation token was set."""


class BranchCancellation:
    """A thread-safe cancel flag, chained to the enclosing branch's flag.

    A nested fan-out creates its tokens with the enclosing branch's token as ``parent``,
    so cancelling the outer branch cancels the inner workers too.
    """

    def __init__(self, parent: BranchCancellation | None = None) -> None:
        self.parent = parent
        self._event = threading.Event()

    def cancel(self) -> None:
        self._event.set()

    def is_cancelled(self) -> bool:
        return self._event.is_set() or (self.parent is not None and self.parent.is_cancelled())

    def wait(self, timeout: float) -> bool:
        """Block up to ``timeout`` seconds; return whether the token is cancelled."""
        if self.parent is None:
            return self._event.wait(timeout)
        # A chained token has two events; poll in short slices so either one wakes the wait.
        remaining = timeout
        while remaining > 0 and not self.is_cancelled():
            slice_seconds = min(remaining, 0.05)
            self._event.wait(slice_seconds)
            remaining -= slice_seconds
        return self.is_cancelled()


_ACTIVE: contextvars.ContextVar[BranchCancellation | None] = contextvars.ContextVar(
    "artalized_branch_cancellation", default=None
)


def active_cancellation() -> BranchCancellation | None:
    """The token of the enclosing parallel branch, or ``None`` outside any."""
    return _ACTIVE.get()


@contextmanager
def branch_cancellation_scope(token: BranchCancellation) -> Iterator[BranchCancellation]:
    """Make ``token`` the active token for the duration of the block."""
    reset_token = _ACTIVE.set(token)
    try:
        yield token
    finally:
        _ACTIVE.reset(reset_token)


def raise_if_cancelled() -> None:
    """Raise :class:`BranchCancelled` when the enclosing branch was cancelled."""
    token = _ACTIVE.get()
    if token is not None and token.is_cancelled():
        raise BranchCancelled("fan-out branch cancelled")


def cancel_aware_sleep(seconds: float) -> None:
    """Sleep ``seconds``, raising :class:`BranchCancelled` as soon as the branch is cancelled."""
    token = _ACTIVE.get()
    if token is None:
        threading.Event().wait(seconds)
        return
    if token.wait(seconds):
        raise BranchCancelled("fan-out branch cancelled")


def _terminate_process(pid: int | None) -> None:
    """Send SIGTERM to a recorded tool process, never to the engine's own process group."""
    if not pid or pid == os.getpid():
        return
    try:
        group = os.getpgid(pid)
        if group != os.getpgrp():
            os.killpg(group, signal.SIGTERM)
        else:
            os.kill(pid, signal.SIGTERM)
    except OSError:
        pass


def _select_cancellable_node_runs(
    db_path: Path, run_id: str, storage_key_prefix: str, item_key: str | None
) -> list[tuple[str, int | None]]:
    """The ``(id, pid)`` of every in-flight node run that belongs to the branch.

    A node run belongs to the branch when its storage key starts with the branch's prefix
    (the interior nodes) or, for the node runs of a pipeline called from the branch, whose
    storage keys carry no branch prefix, when its ``item_key`` is the branch's item key or
    one nested beneath it.
    """
    placeholders = ",".join("?" for _ in _CANCELLABLE_STATUSES)
    belongs = "substr(node_id, 1, ?) = ?"
    parameters: list[object] = [run_id, len(storage_key_prefix), storage_key_prefix]
    if item_key:
        belongs += " OR item_key = ? OR substr(item_key, 1, ?) = ?"
        parameters.extend([item_key, len(item_key) + 1, f"{item_key}/"])
    conn = sqlite3.connect(str(db_path), timeout=_BUSY_TIMEOUT_SECONDS)
    try:
        rows = conn.execute(
            f"SELECT id, pid FROM node_runs WHERE run_id = ? AND ({belongs}) "
            f"AND status IN ({placeholders})",
            (*parameters, *_CANCELLABLE_STATUSES),
        ).fetchall()
    finally:
        conn.close()
    return [(row[0], row[1]) for row in rows]


def _close_pending_hitl_items(db_path: Path, node_run_ids: list[str]) -> None:
    """Resolve the still-pending human-interaction items the cancelled node runs opened.

    The server closes every open item of a cancelled run the same way (it marks the item
    ``resolved``), so no client keeps showing a gate whose branch is gone. A database
    without the server's ``hitl_items`` table has nothing to close.
    """
    if not node_run_ids:
        return
    placeholders = ",".join("?" for _ in node_run_ids)
    conn = sqlite3.connect(str(db_path), timeout=_BUSY_TIMEOUT_SECONDS)
    try:
        conn.execute(
            f"UPDATE hitl_items SET status = 'resolved', updated_at = ? "
            f"WHERE status = 'pending' AND node_run_id IN ({placeholders})",
            (datetime.now(timezone.utc).isoformat(), *node_run_ids),
        )
        conn.commit()
    except sqlite3.OperationalError:
        pass
    finally:
        conn.close()


def _was_cancelled_with_its_branch(identity_store: IdentityStore, node_run_id: str) -> bool:
    """True when the node run is already ``cancelled``: its own worker, woken by the token, ended it.

    The token is set before the node runs are ended, so a worker that polls it can move its node
    run to ``cancelled`` first. The node's process and the human-interaction items it opened still
    have to be closed then. Any other terminal state means the node finished by itself, and its
    process id may already belong to an unrelated process.
    """
    node_run = identity_store.get_node_run(node_run_id)
    return node_run is not None and node_run["status"] == NodeRunStatus.CANCELLED.value


def cancel_branch(
    token: BranchCancellation,
    db_path: Path,
    run_id: str,
    storage_key_prefix: str,
    item_key: str | None = None,
) -> list[str]:
    """Cancel one branch: set its token, end its in-flight node runs, stop its processes.

    ``storage_key_prefix`` is the branch's qualified storage-key prefix (for example
    ``fan.branches.2.``) and ``item_key`` its fan-out item key (``fan/2``); every node
    run of ``run_id`` that carries either (a called pipeline's node runs carry only the
    item key) and is still running, awaiting a human, paused or recovering moves to
    ``cancelled``, and the human-interaction items it opened are closed. The state change
    comes first so the worker, seeing its process exit, finds the node run already
    terminal. A node run that finished by itself after the selection is skipped, so one finishing
    sibling never stops the others from being cancelled; one its own worker already cancelled
    still has its process stopped and its items closed. Returns the
    cancelled node-run ids.
    """
    # A worker that polls the token moves its own node run to `cancelled` as soon as the token is
    # set, which would hide the node run from a selection made afterwards. The selection before
    # the token catches every node run in flight when the cancellation was requested, the one
    # after it any node run created in between.
    in_flight = _select_cancellable_node_runs(db_path, run_id, storage_key_prefix, item_key)
    token.cancel()
    created_since = _select_cancellable_node_runs(db_path, run_id, storage_key_prefix, item_key)
    rows = list(dict(in_flight + created_since).items())
    identity_store = IdentityStore(db_path)
    cancelled: list[str] = []
    for node_run_id, pid in rows:
        try:
            identity_store.transition_node_run(
                node_run_id, NodeRunStatus.CANCELLED, failure_reason=CANCELLED_FAILURE_REASON
            )
        except InvalidStateTransition:
            if not _was_cancelled_with_its_branch(identity_store, node_run_id):
                continue
        cancelled.append(node_run_id)
        _terminate_process(pid)
    _close_pending_hitl_items(db_path, cancelled)
    return cancelled
