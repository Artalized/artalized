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

"""Tests for `worktree_lock.py` (REQ-PLATFORM-022).

Covers AC-005's four required cases -- acquire/release on success, release on
failure, a second concurrent run refused, and a stale lock reclaimed -- plus
the supporting primitives (idempotent re-acquire, path normalization,
`is_stale`, the `hold` context manager).
"""

import itertools
from pathlib import Path

import pytest

from artalized_pipeline.identity import IdentityStore, RunStatus, TriggerSource
from artalized_pipeline.worktree_lock import WorktreeLockHeld, WorktreeLockStore

_branch_name_counter = itertools.count()


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def identity_store(tmp_path: Path) -> IdentityStore:
    return IdentityStore(tmp_path / "state.db")


@pytest.fixture
def lock_store(tmp_path: Path, identity_store: IdentityStore) -> WorktreeLockStore:
    return WorktreeLockStore(tmp_path / "state.db", identity_store=identity_store)


@pytest.fixture
def worktree(tmp_path: Path) -> Path:
    path = tmp_path / "worktree"
    path.mkdir()
    return path


def _make_run(identity_store: IdentityStore, status: RunStatus) -> str:
    """Create a run and drive it to `status`, returning its id.

    `status` must be reachable from `pending` via the state machine
    (`running`, `paused`, `completed`, `failed`, `cancelled`); `pending`
    itself is returned as-created with no transition.
    """
    branch = identity_store.create_branch(
        "pipeline-1", f"branch-{status.value}-{next(_branch_name_counter)}"
    )
    run = identity_store.create_run(
        pipeline_id="pipeline-1",
        branch_id=branch["id"],
        trigger_source=TriggerSource.API,
        dag_snapshot_id="snapshot-1",
    )
    if status is RunStatus.PENDING:
        return run["id"]
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    if status is not RunStatus.RUNNING:
        identity_store.transition_run(run["id"], status)
    return run["id"]


# ---------------------------------------------------------------------------
# AC-001 / AC-005: acquire records owning run id + acquisition time
# ---------------------------------------------------------------------------


def test_acquire_records_owning_run_and_timestamp(
    lock_store: WorktreeLockStore, identity_store: IdentityStore, worktree: Path
) -> None:
    run_id = _make_run(identity_store, RunStatus.RUNNING)

    record = lock_store.acquire(worktree, run_id)

    assert record["run_id"] == run_id
    assert record["worktree_path"] == str(worktree.resolve())
    assert record["acquired_at"]
    stored = lock_store.get_lock(worktree)
    assert stored == {key: record[key] for key in stored}


def test_acquire_normalizes_relative_and_absolute_paths_to_the_same_lock(
    lock_store: WorktreeLockStore, identity_store: IdentityStore, worktree: Path, tmp_path: Path
) -> None:
    holder = _make_run(identity_store, RunStatus.RUNNING)
    contender = _make_run(identity_store, RunStatus.RUNNING)
    lock_store.acquire(worktree, holder)

    relative_spelling = Path(worktree.name)
    with pytest.MonkeyPatch.context() as mp:
        mp.chdir(tmp_path)
        with pytest.raises(WorktreeLockHeld):
            lock_store.acquire(relative_spelling, contender)


# ---------------------------------------------------------------------------
# AC-005 case 1: acquired and released on success
# ---------------------------------------------------------------------------


def test_lock_acquired_and_released_on_success(
    lock_store: WorktreeLockStore, identity_store: IdentityStore, worktree: Path
) -> None:
    run_id = _make_run(identity_store, RunStatus.RUNNING)

    with lock_store.hold(worktree, run_id) as record:
        assert record["run_id"] == run_id
        assert lock_store.get_lock(worktree) is not None

    assert lock_store.get_lock(worktree) is None


# ---------------------------------------------------------------------------
# AC-003 / AC-005 case 2: released on failure
# ---------------------------------------------------------------------------


def test_lock_released_on_failure(
    lock_store: WorktreeLockStore, identity_store: IdentityStore, worktree: Path
) -> None:
    run_id = _make_run(identity_store, RunStatus.RUNNING)

    with pytest.raises(ValueError, match="boom"), lock_store.hold(worktree, run_id):
        raise ValueError("boom")

    assert lock_store.get_lock(worktree) is None


def test_release_is_a_no_op_for_a_lock_never_held_or_already_released(
    lock_store: WorktreeLockStore, identity_store: IdentityStore, worktree: Path
) -> None:
    run_id = _make_run(identity_store, RunStatus.RUNNING)

    assert lock_store.release(worktree, run_id) is False

    lock_store.acquire(worktree, run_id)
    assert lock_store.release(worktree, run_id) is True
    assert lock_store.release(worktree, run_id) is False


def test_release_by_a_non_holding_run_does_not_remove_the_lock(
    lock_store: WorktreeLockStore, identity_store: IdentityStore, worktree: Path
) -> None:
    holder = _make_run(identity_store, RunStatus.RUNNING)
    other = _make_run(identity_store, RunStatus.RUNNING)
    lock_store.acquire(worktree, holder)

    released = lock_store.release(worktree, other)

    assert released is False
    assert lock_store.get_lock(worktree)["run_id"] == holder


# ---------------------------------------------------------------------------
# AC-002 / AC-005 case 3: second concurrent run refused
# ---------------------------------------------------------------------------


def test_second_concurrent_run_is_refused_naming_the_holding_run(
    lock_store: WorktreeLockStore, identity_store: IdentityStore, worktree: Path
) -> None:
    holder = _make_run(identity_store, RunStatus.RUNNING)
    contender = _make_run(identity_store, RunStatus.RUNNING)
    lock_store.acquire(worktree, holder)

    with pytest.raises(WorktreeLockHeld) as excinfo:
        lock_store.acquire(worktree, contender)

    assert excinfo.value.holding_run_id == holder
    assert holder in str(excinfo.value)
    # The contender never acquired -- the holder's record is untouched.
    assert lock_store.get_lock(worktree)["run_id"] == holder


def test_paused_holder_still_refuses_a_concurrent_acquire(
    lock_store: WorktreeLockStore, identity_store: IdentityStore, worktree: Path
) -> None:
    holder = _make_run(identity_store, RunStatus.PAUSED)
    contender = _make_run(identity_store, RunStatus.RUNNING)
    lock_store.acquire(worktree, holder)

    with pytest.raises(WorktreeLockHeld):
        lock_store.acquire(worktree, contender)


def test_reacquiring_by_the_same_run_is_idempotent(
    lock_store: WorktreeLockStore, identity_store: IdentityStore, worktree: Path
) -> None:
    run_id = _make_run(identity_store, RunStatus.RUNNING)
    first = lock_store.acquire(worktree, run_id)

    second = lock_store.acquire(worktree, run_id)

    assert second["already_held"] is True
    assert second["reclaimed_run_id"] is None
    assert second["acquired_at"] == first["acquired_at"]
    assert first["already_held"] is False


# ---------------------------------------------------------------------------
# AC-004 / AC-005 case 4: stale lock detected and reclaimed
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("status", [RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED])
def test_stale_lock_from_a_terminal_run_is_detected_and_reclaimed(
    lock_store: WorktreeLockStore,
    identity_store: IdentityStore,
    worktree: Path,
    status: RunStatus,
) -> None:
    crashed = _make_run(identity_store, status)
    lock_store.acquire(worktree, crashed)
    assert lock_store.is_stale(worktree) is True

    rescuer = _make_run(identity_store, RunStatus.RUNNING)
    record = lock_store.acquire(worktree, rescuer)

    assert record["run_id"] == rescuer
    assert lock_store.get_lock(worktree)["run_id"] == rescuer
    assert lock_store.is_stale(worktree) is False


def test_lock_whose_run_record_no_longer_exists_is_stale_and_reclaimable(
    lock_store: WorktreeLockStore, identity_store: IdentityStore, worktree: Path
) -> None:
    lock_store.acquire(worktree, "run-that-was-never-persisted")

    assert lock_store.is_stale(worktree) is True

    rescuer = _make_run(identity_store, RunStatus.RUNNING)
    record = lock_store.acquire(worktree, rescuer)
    assert record["run_id"] == rescuer


def test_is_stale_is_false_for_an_active_lock_and_for_no_lock_at_all(
    lock_store: WorktreeLockStore, identity_store: IdentityStore, worktree: Path
) -> None:
    assert lock_store.is_stale(worktree) is False

    run_id = _make_run(identity_store, RunStatus.RUNNING)
    lock_store.acquire(worktree, run_id)

    assert lock_store.is_stale(worktree) is False


# ---------------------------------------------------------------------------
# REQ-PLATFORM-058: active-lock listing and reclaim reporting
# ---------------------------------------------------------------------------


def test_list_active_locks_returns_only_active_holders_sorted_by_path(
    lock_store: WorktreeLockStore, identity_store: IdentityStore, tmp_path: Path
) -> None:
    paths = []
    for name in ("b", "a", "c"):
        path = tmp_path / name
        path.mkdir()
        paths.append(path)
    running = _make_run(identity_store, RunStatus.RUNNING)
    paused = _make_run(identity_store, RunStatus.PAUSED)
    lock_store.acquire(paths[0], running)
    lock_store.acquire(paths[1], paused)

    listed = lock_store.list_active_locks()

    assert [row["worktree_path"] for row in listed] == [
        str(paths[1].resolve()),
        str(paths[0].resolve()),
    ]
    assert {row["run_id"] for row in listed} == {running, paused}
    assert set(listed[0]) == {"worktree_path", "run_id", "acquired_at"}


@pytest.mark.parametrize("status", [RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED])
def test_list_active_locks_skips_stale_rows_without_deleting_them(
    lock_store: WorktreeLockStore,
    identity_store: IdentityStore,
    worktree: Path,
    status: RunStatus,
) -> None:
    lock_store.acquire(worktree, _make_run(identity_store, status))

    assert lock_store.list_active_locks() == []
    assert lock_store.get_lock(worktree) is not None


def test_list_active_locks_skips_lock_whose_run_is_missing(
    lock_store: WorktreeLockStore, worktree: Path
) -> None:
    lock_store.acquire(worktree, "never-persisted")

    assert lock_store.list_active_locks() == []


def test_list_active_locks_is_empty_when_nothing_is_locked(
    lock_store: WorktreeLockStore,
) -> None:
    assert lock_store.list_active_locks() == []


def test_acquire_reports_the_stale_holder_it_reclaimed(
    lock_store: WorktreeLockStore, identity_store: IdentityStore, worktree: Path
) -> None:
    crashed = _make_run(identity_store, RunStatus.FAILED)
    lock_store.acquire(worktree, crashed)
    rescuer = _make_run(identity_store, RunStatus.RUNNING)

    record = lock_store.acquire(worktree, rescuer)

    assert record["reclaimed_run_id"] == crashed
    assert record["already_held"] is False


def test_fresh_acquire_reports_no_reclaim(
    lock_store: WorktreeLockStore, identity_store: IdentityStore, worktree: Path
) -> None:
    record = lock_store.acquire(worktree, _make_run(identity_store, RunStatus.RUNNING))

    assert record["reclaimed_run_id"] is None
    assert record["already_held"] is False
