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

import sqlite3
import threading
import uuid
from pathlib import Path

import pytest

from artalized_pipeline.identity import (
    _VALID_NODE_RUN_TRANSITIONS,
    _VALID_RUN_TRANSITIONS,
    EntityNotFound,
    IdentityStore,
    InvalidStateTransition,
    NodeRunStatus,
    OnCapReached,
    RunFailureKind,
    RunStatus,
    TriggerSource,
)

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def store(tmp_path: Path) -> IdentityStore:
    return IdentityStore(tmp_path / "state.db")


def _table_columns(store: IdentityStore, table: str) -> set[str]:
    conn = sqlite3.connect(store._db_path)
    try:
        return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Schema scaffold tests
# ---------------------------------------------------------------------------


def test_schema_creates_three_tables(store: IdentityStore) -> None:
    with store._connect() as conn:
        tables = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
    assert {"branches", "runs", "node_runs"}.issubset(tables)


def test_schema_rejects_invalid_run_status(store: IdentityStore) -> None:
    # Insert a branch directly to satisfy the FK, then attempt an invalid status.
    with store._connect() as conn:
        conn.execute(
            "INSERT INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, "
            "on_cap_reached, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            ("b-1", "pipe-A", "main", 1, "queue", "2026-04-19T15:00:00Z"),
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO runs (id, pipeline_id, branch_id, run_number, "
                "trigger_source, dag_snapshot_id, status, start_timestamp) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    "r-1",
                    "pipe-A",
                    "b-1",
                    1,
                    "api",
                    "snap-1",
                    "bogus-status",
                    "2026-04-19T15:00:00Z",
                ),
            )


def test_schema_rejects_invalid_trigger_source(store: IdentityStore) -> None:
    with store._connect() as conn:
        conn.execute(
            "INSERT INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, "
            "on_cap_reached, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            ("b-1", "pipe-A", "main", 1, "queue", "2026-04-19T15:00:00Z"),
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO runs (id, pipeline_id, branch_id, run_number, "
                "trigger_source, dag_snapshot_id, status, start_timestamp) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                ("r-1", "pipe-A", "b-1", 1, "manual", "snap-1", "pending", "2026-04-19T15:00:00Z"),
            )


def test_schema_rejects_invalid_node_run_status(store: IdentityStore) -> None:
    with store._connect() as conn:
        conn.execute(
            "INSERT INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, "
            "on_cap_reached, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            ("b-1", "pipe-A", "main", 1, "queue", "2026-04-19T15:00:00Z"),
        )
        conn.execute(
            "INSERT INTO runs (id, pipeline_id, branch_id, run_number, "
            "trigger_source, dag_snapshot_id, status, start_timestamp) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            ("r-1", "pipe-A", "b-1", 1, "api", "snap-1", "pending", "2026-04-19T15:00:00Z"),
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
                "VALUES (?, ?, ?, ?, ?)",
                ("nr-1", "r-1", "scan", "pending", "2026-04-19T15:00:00Z"),
            )


def test_schema_enforces_fk_on_run_to_branch(store: IdentityStore) -> None:
    with store._connect() as conn:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO runs (id, pipeline_id, branch_id, run_number, "
                "trigger_source, dag_snapshot_id, status, start_timestamp) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    "r-1",
                    "pipe-A",
                    "nonexistent-branch",
                    1,
                    "api",
                    "snap-1",
                    "pending",
                    "2026-04-19T15:00:00Z",
                ),
            )


def test_schema_enforces_fk_on_node_run_to_run(store: IdentityStore) -> None:
    with store._connect() as conn:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
                "VALUES (?, ?, ?, ?, ?)",
                ("nr-1", "nonexistent-run", "scan", "running", "2026-04-19T15:00:00Z"),
            )


def test_schema_enforces_branch_uniqueness(store: IdentityStore) -> None:
    with store._connect() as conn:
        conn.execute(
            "INSERT INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, "
            "on_cap_reached, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            ("b-1", "pipe-A", "main", 1, "queue", "2026-04-19T15:00:00Z"),
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, "
                "on_cap_reached, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                ("b-2", "pipe-A", "main", 2, "drop", "2026-04-19T15:01:00Z"),
            )


def test_schema_enforces_run_number_uniqueness(store: IdentityStore) -> None:
    with store._connect() as conn:
        conn.execute(
            "INSERT INTO branches (id, pipeline_id, branch_name, max_concurrent_runs, "
            "on_cap_reached, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            ("b-1", "pipe-A", "main", 1, "queue", "2026-04-19T15:00:00Z"),
        )
        conn.execute(
            "INSERT INTO runs (id, pipeline_id, branch_id, run_number, "
            "trigger_source, dag_snapshot_id, status, start_timestamp) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            ("r-1", "pipe-A", "b-1", 1, "api", "snap-1", "pending", "2026-04-19T15:00:00Z"),
        )
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO runs (id, pipeline_id, branch_id, run_number, "
                "trigger_source, dag_snapshot_id, status, start_timestamp) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                ("r-2", "pipe-A", "b-1", 1, "api", "snap-1", "pending", "2026-04-19T15:00:00Z"),
            )


# ---------------------------------------------------------------------------
# Enum value contract (D4, D5)
# ---------------------------------------------------------------------------


def test_trigger_source_enum_values() -> None:
    assert {e.value for e in TriggerSource} == {"api", "scheduler", "watch_event", "edge"}


def test_run_status_enum_values() -> None:
    assert {e.value for e in RunStatus} == {
        "pending",
        "running",
        "paused",
        "completed",
        "failed",
        "cancelled",
        "incomplete",
        "waiting",
    }


def test_node_run_status_enum_values() -> None:
    assert {e.value for e in NodeRunStatus} == {
        "running",
        "hitl_needed",
        "completed",
        "failed",
        "cancelled",
        "skipped",
        "paused",
        "recovering",
        "waiting_for_batch",
    }


def test_on_cap_reached_enum_values() -> None:
    assert {e.value for e in OnCapReached} == {"queue", "drop", "cancel_oldest"}


# ---------------------------------------------------------------------------
# State machine contract
# ---------------------------------------------------------------------------


def test_run_transitions_cover_ac003() -> None:
    assert RunStatus.RUNNING in _VALID_RUN_TRANSITIONS[RunStatus.PENDING]
    assert RunStatus.CANCELLED in _VALID_RUN_TRANSITIONS[RunStatus.PENDING]
    assert RunStatus.PAUSED in _VALID_RUN_TRANSITIONS[RunStatus.RUNNING]
    assert RunStatus.COMPLETED in _VALID_RUN_TRANSITIONS[RunStatus.RUNNING]
    assert RunStatus.FAILED in _VALID_RUN_TRANSITIONS[RunStatus.RUNNING]
    assert RunStatus.CANCELLED in _VALID_RUN_TRANSITIONS[RunStatus.RUNNING]
    assert RunStatus.RUNNING in _VALID_RUN_TRANSITIONS[RunStatus.PAUSED]
    assert RunStatus.CANCELLED in _VALID_RUN_TRANSITIONS[RunStatus.PAUSED]
    # Terminal states have no outbound transitions.
    assert _VALID_RUN_TRANSITIONS[RunStatus.COMPLETED] == frozenset()
    assert _VALID_RUN_TRANSITIONS[RunStatus.FAILED] == frozenset()
    assert _VALID_RUN_TRANSITIONS[RunStatus.CANCELLED] == frozenset()


def test_node_run_transitions_have_running_only_entry() -> None:
    # REQ-PIPELINE-027: RUNNING can also transition to HITL_NEEDED (interactive pause).
    # REQ-PIPELINE-073: RUNNING can also transition to PAUSED (debug-mode pause).
    # REQ-UI-114: RUNNING can also transition to RECOVERING (Agent Watchdog).
    # REQ-PIPELINE-131: RUNNING can also transition to WAITING_FOR_BATCH (parked batch node).
    assert _VALID_NODE_RUN_TRANSITIONS[NodeRunStatus.RUNNING] == frozenset(
        {
            NodeRunStatus.HITL_NEEDED,
            NodeRunStatus.PAUSED,
            NodeRunStatus.RECOVERING,
            NodeRunStatus.WAITING_FOR_BATCH,
            NodeRunStatus.COMPLETED,
            NodeRunStatus.FAILED,
            NodeRunStatus.CANCELLED,
        }
    )
    # HITL_NEEDED resumes to RUNNING, or is cancelled when a sibling fan-out
    # branch fails under fail_fast (REQ-PIPELINE-138).
    assert _VALID_NODE_RUN_TRANSITIONS[NodeRunStatus.HITL_NEEDED] == frozenset(
        {
            NodeRunStatus.RUNNING,
            NodeRunStatus.CANCELLED,
        }
    )
    # PAUSED can resume back to RUNNING, or be cancelled directly (e.g. a
    # runs.cancel targeting a run with a currently-paused node). It can also end:
    # a step may finish just before the pause stops its process.
    assert _VALID_NODE_RUN_TRANSITIONS[NodeRunStatus.PAUSED] == frozenset(
        {
            NodeRunStatus.RUNNING,
            NodeRunStatus.COMPLETED,
            NodeRunStatus.FAILED,
            NodeRunStatus.CANCELLED,
        }
    )
    # RECOVERING leaves only for a terminal state (REQ-UI-114).
    assert _VALID_NODE_RUN_TRANSITIONS[NodeRunStatus.RECOVERING] == frozenset(
        {
            NodeRunStatus.COMPLETED,
            NodeRunStatus.FAILED,
            NodeRunStatus.CANCELLED,
        }
    )
    for terminal in (NodeRunStatus.COMPLETED, NodeRunStatus.FAILED, NodeRunStatus.CANCELLED):
        assert _VALID_NODE_RUN_TRANSITIONS[terminal] == frozenset()


# ---------------------------------------------------------------------------
# Branches API (REQ-PIPELINE-008 D1)
# ---------------------------------------------------------------------------


def test_create_branch_returns_record_with_uuid_v7_id(store: IdentityStore) -> None:
    branch = store.create_branch("pipe-A", "main")
    assert branch["pipeline_id"] == "pipe-A"
    assert branch["branch_name"] == "main"
    assert branch["max_concurrent_runs"] == 1
    assert branch["on_cap_reached"] == "queue"
    assert branch["created_at"].endswith("Z")
    assert uuid.UUID(branch["id"]).version == 7


def test_create_branch_accepts_custom_cap_policy(store: IdentityStore) -> None:
    branch = store.create_branch(
        "pipe-A", "heavy", max_concurrent_runs=4, on_cap_reached=OnCapReached.DROP
    )
    assert branch["max_concurrent_runs"] == 4
    assert branch["on_cap_reached"] == "drop"


def test_create_branch_accepts_cap_policy_string(store: IdentityStore) -> None:
    # Callers that pass a raw string (e.g. from YAML parsing) should still
    # round-trip through the enum validator.
    branch = store.create_branch("pipe-A", "light", on_cap_reached="queue")
    assert branch["on_cap_reached"] == "queue"


def test_create_branch_rejects_invalid_cap_policy(store: IdentityStore) -> None:
    with pytest.raises(ValueError):
        store.create_branch("pipe-A", "x", on_cap_reached="reject")


def test_create_branch_rejects_zero_concurrent_runs(store: IdentityStore) -> None:
    with pytest.raises(sqlite3.IntegrityError):
        store.create_branch("pipe-A", "x", max_concurrent_runs=0)


def test_create_branch_rejects_duplicate_name(store: IdentityStore) -> None:
    store.create_branch("pipe-A", "main")
    with pytest.raises(sqlite3.IntegrityError):
        store.create_branch("pipe-A", "main")


def test_create_branch_allows_same_name_across_pipelines(store: IdentityStore) -> None:
    a = store.create_branch("pipe-A", "main")
    b = store.create_branch("pipe-B", "main")
    assert a["id"] != b["id"]


def test_get_branch_by_name_returns_record_or_none(store: IdentityStore) -> None:
    assert store.get_branch("pipe-A", "main") is None
    created = store.create_branch("pipe-A", "main")
    got = store.get_branch("pipe-A", "main")
    assert got is not None
    assert got["id"] == created["id"]


def test_get_branch_by_id_returns_record_or_none(store: IdentityStore) -> None:
    assert store.get_branch_by_id("nonexistent") is None
    created = store.create_branch("pipe-A", "main")
    got = store.get_branch_by_id(created["id"])
    assert got is not None
    assert got["branch_name"] == "main"


# ---------------------------------------------------------------------------
# TC-001: Run record creation (AC-001)
# ---------------------------------------------------------------------------


def test_tc001_run_record_creation(store: IdentityStore) -> None:
    branch = store.create_branch("pipe-A", "main")
    run = store.create_run(
        pipeline_id="pipe-A",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-1",
    )
    assert uuid.UUID(run["id"]).version == 7
    assert run["pipeline_id"] == "pipe-A"
    assert run["branch_id"] == branch["id"]
    assert run["run_number"] == 1
    assert run["trigger_source"] == "api"
    assert run["dag_snapshot_id"] == "snap-1"
    assert run["parent_run_id"] is None
    assert run["status"] == "pending"
    assert run["start_timestamp"].endswith("Z")
    assert run["end_timestamp"] is None

    # Row persisted exactly once and readable back.
    roundtrip = store.get_run(run["id"])
    assert roundtrip is not None
    assert roundtrip["id"] == run["id"]
    all_runs = store.list_runs_for_branch(branch["id"])
    assert len(all_runs) == 1


def test_create_run_accepts_trigger_source_enum(store: IdentityStore) -> None:
    branch = store.create_branch("pipe-A", "main")
    run = store.create_run(
        "pipe-A", branch["id"], TriggerSource.SCHEDULER, dag_snapshot_id="snap-1"
    )
    assert run["trigger_source"] == "scheduler"


def test_create_run_persists_trigger_metadata(store: IdentityStore) -> None:
    branch = store.create_branch("pipe-A", "main")
    run = store.create_run(
        "pipe-A",
        branch["id"],
        "api",
        dag_snapshot_id="snap-1",
        trigger_metadata='{"user":"alice"}',
    )
    assert store.get_run(run["id"])["trigger_metadata"] == '{"user":"alice"}'


# ---------------------------------------------------------------------------
# TC-002: Atomic sequential run numbering (AC-002)
# ---------------------------------------------------------------------------


def test_tc002_atomic_run_numbering(store: IdentityStore) -> None:
    branch = store.create_branch("pipe-A", "main")
    numbers: list[int] = []
    numbers_lock = threading.Lock()

    def activate() -> None:
        run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
        with numbers_lock:
            numbers.append(run["run_number"])

    threads = [threading.Thread(target=activate) for _ in range(50)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert sorted(numbers) == list(range(1, 51))
    assert len(set(numbers)) == 50


def test_tc002_run_number_survives_restart(tmp_path: Path) -> None:
    db_path = tmp_path / "state.db"
    store1 = IdentityStore(db_path)
    branch = store1.create_branch("pipe-A", "main")
    for _ in range(5):
        store1.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")

    # Reinstantiate against the same DB file.
    store2 = IdentityStore(db_path)
    post_restart = store2.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
    assert post_restart["run_number"] == 6


def test_tc002_run_number_is_per_pipeline_across_branches(store: IdentityStore) -> None:
    """Run numbers are scoped per pipeline, not per branch (REQ-SERVER-016 OQ-001).

    Branch is NOT part of the assignment key. A run on a fresh branch continues
    the per-pipeline counter, so logs, URLs, and UI references can use a stable
    pipeline-relative number regardless of how many branches a pipeline has.
    """
    branch_main = store.create_branch("pipe-A", "main")
    branch_other = store.create_branch("pipe-A", "other")
    for _ in range(3):
        store.create_run("pipe-A", branch_main["id"], "api", dag_snapshot_id="snap-1")
    first_on_other = store.create_run("pipe-A", branch_other["id"], "api", dag_snapshot_id="snap-1")
    assert first_on_other["run_number"] == 4

    # A different pipeline's counter is independent.
    branch_b = store.create_branch("pipe-B", "main")
    first_on_b = store.create_run("pipe-B", branch_b["id"], "api", dag_snapshot_id="snap-1")
    assert first_on_b["run_number"] == 1


def test_create_run_rejects_nonexistent_branch(store: IdentityStore) -> None:
    with pytest.raises(sqlite3.IntegrityError):
        store.create_run(
            "pipe-A",
            branch_id="nonexistent",
            trigger_source="api",
            dag_snapshot_id="snap-1",
        )


# ---------------------------------------------------------------------------
# TC-007: Trigger source enum enforcement (AC-007)
# ---------------------------------------------------------------------------


def test_tc007_trigger_source_enum_accepts_valid_values(store: IdentityStore) -> None:
    branch = store.create_branch("pipe-A", "main")
    for value in ("api", "scheduler", "watch_event", "edge"):
        run = store.create_run("pipe-A", branch["id"], value, dag_snapshot_id="snap-1")
        assert run["trigger_source"] == value


@pytest.mark.parametrize("invalid_value", ["manual", "cron", "user", "", "API"])
def test_tc007_trigger_source_enum_rejects_invalid_values(
    store: IdentityStore, invalid_value: str
) -> None:
    branch = store.create_branch("pipe-A", "main")
    with pytest.raises(ValueError):
        store.create_run("pipe-A", branch["id"], invalid_value, dag_snapshot_id="snap-1")


def test_tc007_trigger_source_none_rejected(store: IdentityStore) -> None:
    branch = store.create_branch("pipe-A", "main")
    with pytest.raises((ValueError, TypeError)):
        store.create_run(
            "pipe-A",
            branch["id"],
            None,
            dag_snapshot_id="snap-1",  # type: ignore[arg-type]
        )


# ---------------------------------------------------------------------------
# TC-008: DAG snapshot reference durability (AC-008)
# ---------------------------------------------------------------------------


def test_tc008_dag_snapshot_reference_persisted(store: IdentityStore) -> None:
    branch = store.create_branch("pipe-A", "main")
    run_v1 = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-v1")
    # Simulate pipeline re-registration -- create another run against a new snapshot.
    run_v2 = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-v2")

    # Each run preserves its own snapshot reference.
    assert store.get_run(run_v1["id"])["dag_snapshot_id"] == "snap-v1"
    assert store.get_run(run_v2["id"])["dag_snapshot_id"] == "snap-v2"


def test_tc008_dag_snapshot_id_not_null(store: IdentityStore) -> None:
    branch = store.create_branch("pipe-A", "main")
    with pytest.raises(sqlite3.IntegrityError):
        store.create_run(
            "pipe-A",
            branch["id"],
            "api",
            dag_snapshot_id=None,  # type: ignore[arg-type]
        )


# ---------------------------------------------------------------------------
# TC-003: Run state machine (AC-003)
# ---------------------------------------------------------------------------


def _fresh_run(store: IdentityStore) -> dict:
    branch = store.create_branch("pipe-A", "main")
    return store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")


@pytest.mark.parametrize(
    "path",
    [
        [RunStatus.RUNNING, RunStatus.COMPLETED],
        [RunStatus.RUNNING, RunStatus.FAILED],
        [RunStatus.RUNNING, RunStatus.CANCELLED],
        [RunStatus.RUNNING, RunStatus.PAUSED, RunStatus.RUNNING, RunStatus.COMPLETED],
        [RunStatus.RUNNING, RunStatus.PAUSED, RunStatus.CANCELLED],
        [RunStatus.CANCELLED],
    ],
)
def test_tc003_valid_transitions(store: IdentityStore, path: list[RunStatus]) -> None:
    run = _fresh_run(store)
    for next_status in path:
        run = store.transition_run(run["id"], next_status)
        assert run["status"] == next_status.value


@pytest.mark.parametrize(
    "from_status,to_status",
    [
        (RunStatus.PENDING, RunStatus.COMPLETED),
        (RunStatus.PENDING, RunStatus.FAILED),
        (RunStatus.PENDING, RunStatus.PAUSED),
        (RunStatus.COMPLETED, RunStatus.RUNNING),
        (RunStatus.COMPLETED, RunStatus.CANCELLED),
        (RunStatus.COMPLETED, RunStatus.PAUSED),
        (RunStatus.FAILED, RunStatus.RUNNING),
        (RunStatus.FAILED, RunStatus.COMPLETED),
        (RunStatus.CANCELLED, RunStatus.RUNNING),
        (RunStatus.CANCELLED, RunStatus.COMPLETED),
    ],
)
def test_tc003_invalid_transitions_raise(
    store: IdentityStore, from_status: RunStatus, to_status: RunStatus
) -> None:
    run = _fresh_run(store)
    # Drive the run into `from_status` first via the known-valid path.
    path_to_state = {
        RunStatus.PENDING: [],
        RunStatus.COMPLETED: [RunStatus.RUNNING, RunStatus.COMPLETED],
        RunStatus.FAILED: [RunStatus.RUNNING, RunStatus.FAILED],
        RunStatus.CANCELLED: [RunStatus.RUNNING, RunStatus.CANCELLED],
    }[from_status]
    for step in path_to_state:
        run = store.transition_run(run["id"], step)
    assert run["status"] == from_status.value

    with pytest.raises(InvalidStateTransition):
        store.transition_run(run["id"], to_status)

    # DB state unchanged after the rejected transition.
    assert store.get_run(run["id"])["status"] == from_status.value


def test_tc003_terminal_transition_sets_end_timestamp(store: IdentityStore) -> None:
    run = _fresh_run(store)
    store.transition_run(run["id"], RunStatus.RUNNING)
    assert store.get_run(run["id"])["end_timestamp"] is None

    store.transition_run(run["id"], RunStatus.COMPLETED)
    end_ts = store.get_run(run["id"])["end_timestamp"]
    assert end_ts is not None
    assert end_ts.endswith("Z")


def test_tc003_explicit_end_timestamp_is_respected(store: IdentityStore) -> None:
    run = _fresh_run(store)
    store.transition_run(run["id"], RunStatus.RUNNING)
    store.transition_run(run["id"], RunStatus.FAILED, end_timestamp="2099-01-01T00:00:00Z")
    assert store.get_run(run["id"])["end_timestamp"] == "2099-01-01T00:00:00Z"


def test_tc003_non_terminal_transition_keeps_end_timestamp_null(
    store: IdentityStore,
) -> None:
    run = _fresh_run(store)
    store.transition_run(run["id"], RunStatus.RUNNING)
    store.transition_run(run["id"], RunStatus.PAUSED)
    assert store.get_run(run["id"])["end_timestamp"] is None


def test_tc003_explicit_end_timestamp_rejected_on_non_terminal_transition(
    store: IdentityStore,
) -> None:
    run = _fresh_run(store)
    # `pending -> running` is non-terminal; caller should not be able to
    # set an end_timestamp on it.
    with pytest.raises(ValueError):
        store.transition_run(run["id"], RunStatus.RUNNING, end_timestamp="2099-01-01T00:00:00Z")
    # `running -> paused` is also non-terminal.
    store.transition_run(run["id"], RunStatus.RUNNING)
    with pytest.raises(ValueError):
        store.transition_run(run["id"], RunStatus.PAUSED, end_timestamp="2099-01-01T00:00:00Z")
    # DB state unchanged by the rejected calls -- end_timestamp remains NULL.
    assert store.get_run(run["id"])["end_timestamp"] is None


def test_tc003_transition_nonexistent_run_raises(store: IdentityStore) -> None:
    with pytest.raises(EntityNotFound):
        store.transition_run("nonexistent", RunStatus.RUNNING)


def test_tc003_accepts_string_status(store: IdentityStore) -> None:
    run = _fresh_run(store)
    updated = store.transition_run(run["id"], "running")
    assert updated["status"] == "running"


def test_tc003_string_status_with_invalid_value_raises(store: IdentityStore) -> None:
    run = _fresh_run(store)
    with pytest.raises(ValueError):
        store.transition_run(run["id"], "bogus")


# ---------------------------------------------------------------------------
# TC-004: Node run record creation and state enforcement (AC-004)
# ---------------------------------------------------------------------------


def _running_run(store: IdentityStore) -> dict:
    run = _fresh_run(store)
    return store.transition_run(run["id"], RunStatus.RUNNING)


def test_tc004_node_run_creation(store: IdentityStore) -> None:
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], node_id="scan")
    assert uuid.UUID(node_run["id"]).version == 7
    assert node_run["run_id"] == run["id"]
    assert node_run["node_id"] == "scan"
    assert node_run["status"] == "running"
    assert node_run["start_timestamp"].endswith("Z")
    assert node_run["end_timestamp"] is None

    # Row persisted and readable back.
    assert store.get_node_run(node_run["id"])["node_id"] == "scan"


def test_create_skipped_node_run(store: IdentityStore) -> None:
    # REQ-PIPELINE-021: a skipped node_run is created directly in the terminal
    # `skipped` state (never `running`) with start == end timestamp.
    run = _running_run(store)
    node_run = store.create_skipped_node_run(run["id"], node_id="gated", short_id="gated")
    assert node_run["status"] == NodeRunStatus.SKIPPED.value
    assert node_run["start_timestamp"] == node_run["end_timestamp"]
    persisted = store.get_node_run(node_run["id"])
    assert persisted["status"] == "skipped"
    assert persisted["short_id"] == "gated"
    # Skipped is terminal: no onward transition is permitted.
    with pytest.raises(InvalidStateTransition):
        store.transition_node_run(node_run["id"], NodeRunStatus.RUNNING)


@pytest.mark.parametrize(
    "terminal",
    [NodeRunStatus.COMPLETED, NodeRunStatus.FAILED, NodeRunStatus.CANCELLED],
)
def test_tc004_node_run_state_machine_valid_terminals(
    store: IdentityStore, terminal: NodeRunStatus
) -> None:
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], "scan")
    updated = store.transition_node_run(node_run["id"], terminal)
    assert updated["status"] == terminal.value
    assert updated["end_timestamp"] is not None


@pytest.mark.parametrize(
    "from_status,to_status",
    [
        (NodeRunStatus.COMPLETED, NodeRunStatus.RUNNING),
        (NodeRunStatus.COMPLETED, NodeRunStatus.FAILED),
        (NodeRunStatus.FAILED, NodeRunStatus.RUNNING),
        (NodeRunStatus.FAILED, NodeRunStatus.COMPLETED),
        (NodeRunStatus.CANCELLED, NodeRunStatus.RUNNING),
    ],
)
def test_tc004_node_run_invalid_transitions_raise(
    store: IdentityStore,
    from_status: NodeRunStatus,
    to_status: NodeRunStatus,
) -> None:
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], "scan")
    # Node runs start as `running`; drive into the desired terminal first.
    store.transition_node_run(node_run["id"], from_status)
    with pytest.raises(InvalidStateTransition):
        store.transition_node_run(node_run["id"], to_status)
    assert store.get_node_run(node_run["id"])["status"] == from_status.value


@pytest.mark.parametrize(
    "status,moved,expected",
    [
        (NodeRunStatus.HITL_NEEDED, True, "running"),
        (None, False, "running"),
        (NodeRunStatus.CANCELLED, False, "cancelled"),
    ],
    ids=["still-waiting", "server-was-first", "ended"],
)
def test_an_answered_node_run_resumes_whoever_records_it_first(
    store: IdentityStore, status: NodeRunStatus | None, moved: bool, expected: str
) -> None:
    node_run = store.create_node_run(_running_run(store)["id"], "gate")
    if status is not None:
        store.transition_node_run(node_run["id"], status)

    assert store.resume_answered_node_run(node_run["id"]) is moved
    assert store.get_node_run(node_run["id"])["status"] == expected


def test_tc004_node_run_fk_rejected_for_unknown_run(store: IdentityStore) -> None:
    with pytest.raises(sqlite3.IntegrityError):
        store.create_node_run("nonexistent-run", "scan")


def test_tc004_node_run_explicit_end_timestamp_rejected_on_non_terminal(
    store: IdentityStore,
) -> None:
    # The node-run state machine has no non-terminal transitions from
    # `running` that aren't terminal, so this exercises the defensive
    # guard via a pathological call (target=running). The API rejects
    # it at argument-validation time before state lookup.
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], "scan")
    with pytest.raises(ValueError):
        store.transition_node_run(
            node_run["id"], NodeRunStatus.RUNNING, end_timestamp="2099-01-01T00:00:00Z"
        )


def test_tc004_transition_nonexistent_node_run_raises(store: IdentityStore) -> None:
    with pytest.raises(EntityNotFound):
        store.transition_node_run("nonexistent", NodeRunStatus.COMPLETED)


def test_tc004_node_run_failure_reason_persists_on_failed_transition(
    store: IdentityStore,
) -> None:
    # REQ-SERVER-016 follow-on: the engine passes str(exc) as failure_reason
    # so the monitor pane can render the error string in place of the empty
    # "No output recorded" state.
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], "scan")
    store.transition_node_run(
        node_run["id"],
        NodeRunStatus.FAILED,
        failure_reason="[Errno 2] No such file or directory: 'noop'",
    )
    persisted = store.get_node_run(node_run["id"])
    assert persisted["status"] == NodeRunStatus.FAILED.value
    assert persisted["failure_reason"] == "[Errno 2] No such file or directory: 'noop'"


def test_tc004_node_run_failure_reason_first_writer_wins(
    store: IdentityStore,
) -> None:
    # COALESCE semantics: once failure_reason is set, subsequent transitions
    # cannot overwrite it. Mirrors transition_run.
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], "scan")
    store.transition_node_run(node_run["id"], NodeRunStatus.FAILED, failure_reason="original")
    # A second terminal transition isn't allowed (failed -> failed is invalid)
    # so we just confirm the field stuck after the single write.
    assert store.get_node_run(node_run["id"])["failure_reason"] == "original"


# ---------------------------------------------------------------------------
# bug-006: `transition_node_run` is the engine's only write path for
# `node_runs.failure_reason` (called directly from `pipeline/src/engine.py`
# on node failure). Unlike the server-side orphaned-subprocess path, this
# path previously persisted `str(exc)` completely unsanitized -- a secret
# embedded in a node failure's exception message (e.g. a script node's
# captured stderr) reached `node_runs.failure_reason`, and from there the
# UI's failure banner, unredacted. `transition_node_run` must now sanitize
# `failure_reason` (redact secret-shaped fragments, cap length) before the
# COALESCE write, mirroring `server/src/runner.py:_sanitize_failure_message`.
# ---------------------------------------------------------------------------


def test_tc004_node_run_failure_reason_is_redacted_on_failed_transition(
    store: IdentityStore,
) -> None:
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], "scan")
    store.transition_node_run(
        node_run["id"],
        NodeRunStatus.FAILED,
        failure_reason="script exited: API_KEY=sk-verysecretvalue1234",
    )
    persisted = store.get_node_run(node_run["id"])["failure_reason"]
    assert "sk-verysecretvalue1234" not in persisted
    assert "<redacted>" in persisted


def test_tc004_node_run_failure_reason_redacts_authorization_header(
    store: IdentityStore,
) -> None:
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], "scan")
    store.transition_node_run(
        node_run["id"],
        NodeRunStatus.FAILED,
        failure_reason="upstream call failed: Authorization: Bearer sk-abcdef1234567890",
    )
    persisted = store.get_node_run(node_run["id"])["failure_reason"]
    assert "sk-abcdef1234567890" not in persisted
    assert "<redacted>" in persisted


def test_tc004_node_run_failure_reason_is_truncated_when_oversized(
    store: IdentityStore,
) -> None:
    from artalized_pipeline.identity import _MAX_FAILURE_MESSAGE_LEN

    run = _running_run(store)
    node_run = store.create_node_run(run["id"], "scan")
    huge_message = "x" * (_MAX_FAILURE_MESSAGE_LEN * 2)
    store.transition_node_run(node_run["id"], NodeRunStatus.FAILED, failure_reason=huge_message)
    persisted = store.get_node_run(node_run["id"])["failure_reason"]
    assert len(persisted) <= _MAX_FAILURE_MESSAGE_LEN
    assert persisted.endswith("[truncated]")


def test_tc004_node_run_failure_reason_leaves_non_secret_text_untouched(
    store: IdentityStore,
) -> None:
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], "scan")
    message = "[Errno 2] No such file or directory: 'noop'"
    store.transition_node_run(node_run["id"], NodeRunStatus.FAILED, failure_reason=message)
    assert store.get_node_run(node_run["id"])["failure_reason"] == message


# ---------------------------------------------------------------------------
# REQ-PIPELINE-057: per-node output / output_detail capture (AC-001, AC-006)
# ---------------------------------------------------------------------------


def test_node_runs_have_output_columns(store: IdentityStore) -> None:
    columns = _table_columns(store, "node_runs")
    assert "output" in columns
    assert "output_detail" in columns


def test_node_run_creation_initialises_output_to_none(store: IdentityStore) -> None:
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], "scan")
    assert node_run["output"] is None
    assert node_run["output_detail"] is None
    persisted = store.get_node_run(node_run["id"])
    assert persisted["output"] is None
    assert persisted["output_detail"] is None


def test_node_run_output_persists_on_completed_transition(
    store: IdentityStore,
) -> None:
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], "build")
    result = store.transition_node_run(
        node_run["id"],
        NodeRunStatus.COMPLETED,
        output="hello from script\n",
        output_detail='{"stdout": "hello from script\\n", "stderr": ""}',
    )
    assert result["output"] == "hello from script\n"
    persisted = store.get_node_run(node_run["id"])
    assert persisted["status"] == NodeRunStatus.COMPLETED.value
    assert persisted["output"] == "hello from script\n"
    assert persisted["output_detail"] == '{"stdout": "hello from script\\n", "stderr": ""}'


def test_node_run_logic_output_carries_branch_and_rationale(
    store: IdentityStore,
) -> None:
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], "route")
    store.transition_node_run(
        node_run["id"],
        NodeRunStatus.COMPLETED,
        output="approve",
        output_detail='{"selected_channel": "approve", "criteria": "Is the diff safe?"}',
    )
    persisted = store.get_node_run(node_run["id"])
    assert persisted["output"] == "approve"
    assert "criteria" in persisted["output_detail"]


def test_node_run_output_omitted_leaves_existing_value(store: IdentityStore) -> None:
    # A terminal transition without output args must not clobber prior values
    # (last-non-null-wins): a completed node with no captured output stays NULL.
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], "noop")
    store.transition_node_run(node_run["id"], NodeRunStatus.COMPLETED)
    persisted = store.get_node_run(node_run["id"])
    assert persisted["output"] is None
    assert persisted["output_detail"] is None


def test_node_runs_output_migration_is_idempotent(tmp_path: Path) -> None:
    # Opening the same DB twice must not duplicate the output columns or fail
    # (the PRAGMA-guarded ALTER is a no-op on the second open).
    db_path = tmp_path / "twice.db"
    IdentityStore(db_path)
    IdentityStore(db_path)

    conn = sqlite3.connect(db_path)
    try:
        cols = [row[1] for row in conn.execute("PRAGMA table_info(node_runs)")]
    finally:
        conn.close()
    assert cols.count("output") == 1
    assert cols.count("output_detail") == 1


# ---------------------------------------------------------------------------
# TC-005: Parallel node runs share a parent without cross-serialisation (AC-005)
# ---------------------------------------------------------------------------


def test_tc005_parallel_node_runs(store: IdentityStore) -> None:
    run = _running_run(store)
    results: list[dict] = []
    results_lock = threading.Lock()

    def execute_node(node_id: str) -> None:
        node_run = store.create_node_run(run["id"], node_id)
        finished = store.transition_node_run(node_run["id"], NodeRunStatus.COMPLETED)
        with results_lock:
            results.append(finished)

    threads = [threading.Thread(target=execute_node, args=(f"parallel-{i}",)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # Each thread owns a distinct node run under the same parent run.
    ids = {r["id"] for r in results}
    assert len(ids) == 10
    assert all(r["run_id"] == run["id"] for r in results)
    assert all(r["status"] == "completed" for r in results)

    listed = store.list_node_runs(run["id"])
    assert len(listed) == 10
    assert {r["node_id"] for r in listed} == {f"parallel-{i}" for i in range(10)}


# ---------------------------------------------------------------------------
# TC-006: Persistence survives process restart (AC-006)
# ---------------------------------------------------------------------------


def test_tc006_persistence_survives_restart(tmp_path: Path) -> None:
    db_path = tmp_path / "state.db"
    store1 = IdentityStore(db_path)

    # Seed a varied mix of branch / run / node-run state.
    branch_main = store1.create_branch("pipe-A", "main", max_concurrent_runs=2)
    branch_hot = store1.create_branch(
        "pipe-A", "hot", max_concurrent_runs=4, on_cap_reached=OnCapReached.DROP
    )

    run_pending = store1.create_run("pipe-A", branch_main["id"], "api", dag_snapshot_id="snap-1")
    run_completed = store1.create_run(
        "pipe-A", branch_main["id"], "scheduler", dag_snapshot_id="snap-1"
    )
    store1.transition_run(run_completed["id"], RunStatus.RUNNING)
    store1.transition_run(run_completed["id"], RunStatus.COMPLETED)

    run_paused = store1.create_run(
        "pipe-A", branch_hot["id"], "watch_event", dag_snapshot_id="snap-2"
    )
    store1.transition_run(run_paused["id"], RunStatus.RUNNING)
    store1.transition_run(run_paused["id"], RunStatus.PAUSED)

    nr_running = store1.create_node_run(run_completed["id"], "scan")
    nr_completed = store1.create_node_run(run_completed["id"], "render")
    store1.transition_node_run(nr_completed["id"], NodeRunStatus.COMPLETED)
    nr_failed = store1.create_node_run(run_completed["id"], "deploy")
    store1.transition_node_run(nr_failed["id"], NodeRunStatus.FAILED)
    nr_cancelled = store1.create_node_run(run_paused["id"], "scan")
    store1.transition_node_run(nr_cancelled["id"], NodeRunStatus.CANCELLED)
    nr_fresh = store1.create_node_run(run_paused["id"], "render")

    # Snapshot before close.
    branches_before = sorted(
        (store1.get_branch_by_id(b["id"]) for b in [branch_main, branch_hot]),
        key=lambda r: r["id"],
    )
    runs_before = sorted(
        (store1.get_run(r["id"]) for r in [run_pending, run_completed, run_paused]),
        key=lambda r: r["id"],
    )
    node_runs_before = sorted(
        (
            store1.get_node_run(nr["id"])
            for nr in [nr_running, nr_completed, nr_failed, nr_cancelled, nr_fresh]
        ),
        key=lambda r: r["id"],
    )

    del store1  # simulate process exit

    # Reopen the same DB file.
    store2 = IdentityStore(db_path)

    branches_after = sorted(
        (store2.get_branch_by_id(b["id"]) for b in [branch_main, branch_hot]),
        key=lambda r: r["id"],
    )
    runs_after = sorted(
        (store2.get_run(r["id"]) for r in [run_pending, run_completed, run_paused]),
        key=lambda r: r["id"],
    )
    node_runs_after = sorted(
        (
            store2.get_node_run(nr["id"])
            for nr in [nr_running, nr_completed, nr_failed, nr_cancelled, nr_fresh]
        ),
        key=lambda r: r["id"],
    )

    assert branches_before == branches_after
    assert runs_before == runs_after
    assert node_runs_before == node_runs_after

    # Writes remain possible after restart -- no schema drift from IF NOT EXISTS re-run.
    store2.transition_node_run(nr_running["id"], NodeRunStatus.COMPLETED)
    assert store2.get_node_run(nr_running["id"])["status"] == "completed"


# ---------------------------------------------------------------------------
# TC-009: Mid-pipeline `watch` run lineage (AC-009)
# ---------------------------------------------------------------------------


def test_tc009_watch_lineage(store: IdentityStore) -> None:
    branch_a = store.create_branch("pipe-A", "branch-A")
    branch_b = store.create_branch("pipe-A", "branch-B")

    # Entry-point activation on branch-A.
    upstream = store.create_run("pipe-A", branch_a["id"], "api", dag_snapshot_id="snap-1")
    store.transition_run(upstream["id"], RunStatus.RUNNING)

    # Simulate watch fire -- upstream terminates as completed.
    store.transition_run(upstream["id"], RunStatus.COMPLETED)

    # Handoff -- new run on branch-B with parent_run_id set.
    downstream = store.create_run(
        "pipe-A",
        branch_b["id"],
        "watch_event",
        dag_snapshot_id="snap-1",
        parent_run_id=upstream["id"],
    )

    assert store.get_run(upstream["id"])["status"] == "completed"
    assert store.get_run(downstream["id"])["parent_run_id"] == upstream["id"]

    descendants = store.list_descendant_runs(upstream["id"])
    assert len(descendants) == 1
    assert descendants[0]["id"] == downstream["id"]


def test_tc009_entry_point_has_null_lineage(store: IdentityStore) -> None:
    branch = store.create_branch("pipe-A", "main")
    run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
    assert run["parent_run_id"] is None
    assert store.get_run(run["id"])["parent_run_id"] is None
    assert store.list_descendant_runs(run["id"]) == []


def test_tc009_parent_fk_rejects_nonexistent_run(store: IdentityStore) -> None:
    branch = store.create_branch("pipe-A", "main")
    with pytest.raises(sqlite3.IntegrityError):
        store.create_run(
            "pipe-A",
            branch["id"],
            "watch_event",
            dag_snapshot_id="snap-1",
            parent_run_id="nonexistent-run",
        )


def test_tc009_multi_hop_lineage_is_traversable(store: IdentityStore) -> None:
    # upstream -> mid -> leaf via two watch handoffs.
    b_a = store.create_branch("pipe-A", "a")
    b_b = store.create_branch("pipe-A", "b")
    b_c = store.create_branch("pipe-A", "c")

    upstream = store.create_run("pipe-A", b_a["id"], "api", dag_snapshot_id="snap-1")
    store.transition_run(upstream["id"], RunStatus.RUNNING)
    store.transition_run(upstream["id"], RunStatus.COMPLETED)

    mid = store.create_run(
        "pipe-A",
        b_b["id"],
        "watch_event",
        dag_snapshot_id="snap-1",
        parent_run_id=upstream["id"],
    )
    store.transition_run(mid["id"], RunStatus.RUNNING)
    store.transition_run(mid["id"], RunStatus.COMPLETED)

    leaf = store.create_run(
        "pipe-A",
        b_c["id"],
        "watch_event",
        dag_snapshot_id="snap-1",
        parent_run_id=mid["id"],
    )

    # Each hop exposes one direct descendant; traversal is the caller's concern.
    assert [r["id"] for r in store.list_descendant_runs(upstream["id"])] == [mid["id"]]
    assert [r["id"] for r in store.list_descendant_runs(mid["id"])] == [leaf["id"]]
    assert store.list_descendant_runs(leaf["id"]) == []


def test_tc009_multiple_siblings_under_same_parent(store: IdentityStore) -> None:
    # A run that fans out into two watched branches produces two siblings.
    b_main = store.create_branch("pipe-A", "main")
    b_left = store.create_branch("pipe-A", "left")
    b_right = store.create_branch("pipe-A", "right")

    upstream = store.create_run("pipe-A", b_main["id"], "api", dag_snapshot_id="snap-1")
    store.transition_run(upstream["id"], RunStatus.RUNNING)
    store.transition_run(upstream["id"], RunStatus.COMPLETED)

    left = store.create_run(
        "pipe-A",
        b_left["id"],
        "watch_event",
        dag_snapshot_id="snap-1",
        parent_run_id=upstream["id"],
    )
    right = store.create_run(
        "pipe-A",
        b_right["id"],
        "watch_event",
        dag_snapshot_id="snap-1",
        parent_run_id=upstream["id"],
    )

    descendants = store.list_descendant_runs(upstream["id"])
    assert {r["id"] for r in descendants} == {left["id"], right["id"]}


# ---------------------------------------------------------------------------
# REQ-PIPELINE-006: cancel_oldest, count_active_runs, get_oldest_active_run,
# get_or_create_branch
# ---------------------------------------------------------------------------


def _make_store(tmp_path: Path) -> IdentityStore:
    return IdentityStore(tmp_path / "test.db")


def _make_running_run(store: IdentityStore, pipeline_id: str, branch_id: str) -> dict:
    run = store.create_run(pipeline_id, branch_id, "api", dag_snapshot_id="snap")
    return store.transition_run(run["id"], RunStatus.RUNNING)


class TestOnCapReachedCancelOldest:
    def test_cancel_oldest_in_enum(self):
        assert OnCapReached.CANCEL_OLDEST == "cancel_oldest"

    def test_cancel_oldest_accepted_by_schema(self, tmp_path):
        store = _make_store(tmp_path)
        branch = store.create_branch("p", "b", 1, OnCapReached.CANCEL_OLDEST)
        assert branch["on_cap_reached"] == "cancel_oldest"


class TestCountActiveRuns:
    def test_zero_when_no_runs(self, tmp_path):
        store = _make_store(tmp_path)
        branch = store.create_branch("p", "b")
        assert store.count_active_runs(branch["id"]) == 0

    def test_pending_not_counted(self, tmp_path):
        store = _make_store(tmp_path)
        branch = store.create_branch("p", "b")
        store.create_run("p", branch["id"], "api", dag_snapshot_id="snap")
        assert store.count_active_runs(branch["id"]) == 0

    def test_running_counted(self, tmp_path):
        store = _make_store(tmp_path)
        branch = store.create_branch("p", "b")
        _make_running_run(store, "p", branch["id"])
        assert store.count_active_runs(branch["id"]) == 1

    def test_paused_counted(self, tmp_path):
        store = _make_store(tmp_path)
        branch = store.create_branch("p", "b")
        run = _make_running_run(store, "p", branch["id"])
        store.transition_run(run["id"], RunStatus.PAUSED)
        assert store.count_active_runs(branch["id"]) == 1

    def test_completed_not_counted(self, tmp_path):
        store = _make_store(tmp_path)
        branch = store.create_branch("p", "b")
        run = _make_running_run(store, "p", branch["id"])
        store.transition_run(run["id"], RunStatus.COMPLETED)
        assert store.count_active_runs(branch["id"]) == 0

    def test_cancelled_not_counted(self, tmp_path):
        store = _make_store(tmp_path)
        branch = store.create_branch("p", "b")
        run = _make_running_run(store, "p", branch["id"])
        store.transition_run(run["id"], RunStatus.CANCELLED)
        assert store.count_active_runs(branch["id"]) == 0

    def test_multiple_running_counted(self, tmp_path):
        store = _make_store(tmp_path)
        branch = store.create_branch("p", "b", max_concurrent_runs=5)
        _make_running_run(store, "p", branch["id"])
        _make_running_run(store, "p", branch["id"])
        _make_running_run(store, "p", branch["id"])
        assert store.count_active_runs(branch["id"]) == 3


class TestGetOldestActiveRun:
    def test_none_when_no_active_runs(self, tmp_path):
        store = _make_store(tmp_path)
        branch = store.create_branch("p", "b")
        assert store.get_oldest_active_run(branch["id"]) is None

    def test_pending_not_returned(self, tmp_path):
        store = _make_store(tmp_path)
        branch = store.create_branch("p", "b")
        store.create_run("p", branch["id"], "api", dag_snapshot_id="snap")
        assert store.get_oldest_active_run(branch["id"]) is None

    def test_returns_running_run(self, tmp_path):
        store = _make_store(tmp_path)
        branch = store.create_branch("p", "b")
        run = _make_running_run(store, "p", branch["id"])
        oldest = store.get_oldest_active_run(branch["id"])
        assert oldest is not None
        assert oldest["id"] == run["id"]

    def test_returns_oldest_among_multiple(self, tmp_path):
        store = _make_store(tmp_path)
        branch = store.create_branch("p", "b", max_concurrent_runs=3)
        first = _make_running_run(store, "p", branch["id"])
        _make_running_run(store, "p", branch["id"])
        _make_running_run(store, "p", branch["id"])
        oldest = store.get_oldest_active_run(branch["id"])
        assert oldest["id"] == first["id"]


class TestGetOrCreateBranch:
    def test_creates_branch_when_absent(self, tmp_path):
        store = _make_store(tmp_path)
        branch = store.get_or_create_branch("p", "main")
        assert branch["branch_name"] == "main"
        assert branch["pipeline_id"] == "p"

    def test_returns_existing_branch_when_present(self, tmp_path):
        store = _make_store(tmp_path)
        first = store.get_or_create_branch("p", "main")
        second = store.get_or_create_branch("p", "main")
        assert first["id"] == second["id"]

    def test_uses_provided_params_on_create(self, tmp_path):
        store = _make_store(tmp_path)
        branch = store.get_or_create_branch(
            "p", "ci", max_concurrent_runs=4, on_cap_reached=OnCapReached.DROP
        )
        assert branch["max_concurrent_runs"] == 4
        assert branch["on_cap_reached"] == "drop"


class TestLegacyDatabaseMigration:
    """REQ-SERVER-016: pre-failure_reason DBs must be migrated in place.

    Pipeline-side mirror of the same coverage in
    `server/tests/test_run_monitor.py` — both writers share the
    `~/.artalized/state.db` file by convention, so either can be the
    first to open a legacy DB and must complete the migration.
    """

    def test_init_schema_adds_failure_reason_to_legacy_db(self, tmp_path):
        legacy_db = tmp_path / "legacy.db"
        conn = sqlite3.connect(legacy_db)
        conn.executescript(
            """
            CREATE TABLE branches (
                id TEXT PRIMARY KEY,
                pipeline_id TEXT NOT NULL,
                branch_name TEXT NOT NULL,
                max_concurrent_runs INTEGER NOT NULL,
                on_cap_reached TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE runs (
                id TEXT PRIMARY KEY,
                pipeline_id TEXT NOT NULL,
                branch_id TEXT NOT NULL,
                run_number INTEGER NOT NULL,
                trigger_source TEXT NOT NULL,
                trigger_metadata TEXT,
                dag_snapshot_id TEXT NOT NULL,
                parent_run_id TEXT,
                status TEXT NOT NULL,
                start_timestamp TEXT NOT NULL,
                end_timestamp TEXT
            );
            CREATE TABLE node_runs (
                id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL,
                node_id TEXT NOT NULL,
                status TEXT NOT NULL,
                start_timestamp TEXT NOT NULL,
                end_timestamp TEXT
            );
            """
        )
        conn.commit()
        conn.close()

        IdentityStore(legacy_db)

        conn = sqlite3.connect(legacy_db)
        runs_cols = {row[1] for row in conn.execute("PRAGMA table_info(runs)")}
        node_run_cols = {row[1] for row in conn.execute("PRAGMA table_info(node_runs)")}
        conn.close()
        assert "failure_reason" in runs_cols
        assert "failure_reason" in node_run_cols
        # REQ-PIPELINE-057: the same legacy DB also gains output columns.
        assert "output" in node_run_cols
        assert "output_detail" in node_run_cols
        # REQ-PIPELINE-056: and the failure classification column.
        assert "failure_kind" in runs_cols
        # REQ-PIPELINE-030: ...and the variable-scope column, added after every
        # node_runs table-recreate migration so it survives them.
        assert "variable_scope" in node_run_cols

    def test_variable_scope_survives_the_table_recreate_migrations(self, tmp_path):
        # A legacy DB with rows takes the hitl_needed + skipped table-recreate
        # path. `variable_scope` is added afterwards, so the column must exist and
        # the pre-existing rows must be BACKFILLED with their bare run id
        # (REQ-PIPELINE-030 arch-004): the column was introduced together with
        # subpipeline scoping, so no pre-existing row can be sub-scoped, and an
        # explicit value keeps the boundary-membership predicate total instead of
        # leaving legacy rows unclassifiable.
        legacy_db = tmp_path / "legacy_rows.db"
        conn = sqlite3.connect(legacy_db)
        conn.executescript(
            """
            CREATE TABLE runs (
                id TEXT PRIMARY KEY,
                pipeline_id TEXT NOT NULL,
                branch_id TEXT NOT NULL,
                run_number INTEGER NOT NULL,
                trigger_source TEXT NOT NULL,
                trigger_metadata TEXT,
                dag_snapshot_id TEXT NOT NULL,
                parent_run_id TEXT,
                status TEXT NOT NULL,
                start_timestamp TEXT NOT NULL,
                end_timestamp TEXT
            );
            CREATE TABLE node_runs (
                id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL,
                node_id TEXT NOT NULL,
                status TEXT NOT NULL CHECK (
                    status IN ('running', 'completed', 'failed', 'cancelled')
                ),
                start_timestamp TEXT NOT NULL,
                end_timestamp TEXT
            );
            INSERT INTO runs VALUES
                ('run-legacy', 'pipe', 'branch', 1, 'api', NULL, 'snap',
                 NULL, 'completed', '2026-01-01T00:00:00Z', NULL);
            INSERT INTO node_runs VALUES
                ('nr-legacy', 'run-legacy', 'build', 'completed',
                 '2026-01-01T00:00:01Z', NULL);
            """
        )
        conn.commit()
        conn.close()

        store = IdentityStore(legacy_db)

        row = store.get_node_run("nr-legacy")
        assert row is not None
        assert row["variable_scope"] == "run-legacy"

    def test_paused_status_recreate_never_produces_a_columnless_node_runs(self, tmp_path):
        """bug-002: no committed intermediate schema is ever missing a column.

        On a legacy DB missing every later status ('hitl_needed', 'skipped',
        'paused'), `_migrate_node_runs_paused_status` is the single recreate
        that fires -- its own CHECK constraint already lists all three
        statuses unconditionally, so the older `_migrate_node_runs_hitl_needed`
        / `_migrate_node_runs_skipped` recreates are permanently unreachable
        from `_init_schema` and never run against this or any other legacy
        shape. That one recreate must still carry `output` / `output_detail`
        / `variable_scope` straight across instead of producing a table those
        columns are re-added to by a LATER step. `node_runs` shares its
        on-disk file with the server's own connection (the two-writer
        convention); a `node_runs_new` recreated without these columns is a
        real committed state a concurrent reader can observe and fail against
        with "no such column", even though the column reappears moments later
        once this same migration sequence finishes. Asserting on the FINAL
        shape (as `test_variable_scope_survives_the_table_recreate_migrations`
        already does) cannot catch a transient intermediate state
        disappearing again -- this test instead patches
        sqlite3.Connection.executescript to snapshot node_runs' columns after
        every recreate script runs, so a regression (moving a column-add
        migration back to running AFTER a recreate) is caught even though the
        process's own final schema still looks correct.
        """
        legacy_db = tmp_path / "legacy_recreate_snapshot.db"
        conn = sqlite3.connect(legacy_db)
        conn.executescript(
            """
            CREATE TABLE runs (
                id TEXT PRIMARY KEY,
                pipeline_id TEXT NOT NULL,
                branch_id TEXT NOT NULL,
                run_number INTEGER NOT NULL,
                trigger_source TEXT NOT NULL,
                trigger_metadata TEXT,
                dag_snapshot_id TEXT NOT NULL,
                parent_run_id TEXT,
                status TEXT NOT NULL,
                start_timestamp TEXT NOT NULL,
                end_timestamp TEXT
            );
            CREATE TABLE node_runs (
                id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL,
                node_id TEXT NOT NULL,
                status TEXT NOT NULL CHECK (
                    status IN ('running', 'completed', 'failed', 'cancelled')
                ),
                start_timestamp TEXT NOT NULL,
                end_timestamp TEXT
            );
            """
        )
        conn.commit()
        conn.close()

        # `sqlite3.Connection` is a built-in type: instances take no ad hoc
        # attributes and the type itself is immutable, so the snapshotting
        # hook is installed via a `sqlite3.connect(factory=...)` subclass
        # instead of monkeypatching the method directly.
        snapshots: list[set[str]] = []

        class _SnapshottingConnection(sqlite3.Connection):
            def executescript(self, script, *args, **kwargs):
                result = super().executescript(script, *args, **kwargs)
                if "node_runs_new" in script:
                    cols = {row[1] for row in self.execute("PRAGMA table_info(node_runs)")}
                    snapshots.append(cols)
                return result

        real_connect = sqlite3.connect

        def _connect_with_snapshotting_factory(*args, **kwargs):
            kwargs["factory"] = _SnapshottingConnection
            return real_connect(*args, **kwargs)

        sqlite3.connect = _connect_with_snapshotting_factory
        try:
            IdentityStore(legacy_db)
        finally:
            sqlite3.connect = real_connect

        # The paused_status recreate and the waiting_for_batch widening each fire
        # on this legacy shape; every committed post-recreate snapshot must
        # already carry all three columns.
        assert len(snapshots) == 2
        for cols in snapshots:
            assert {"output", "output_detail", "variable_scope"} <= cols

    def test_init_schema_migration_is_idempotent(self, tmp_path):
        db = tmp_path / "twice.db"
        IdentityStore(db)
        IdentityStore(db)

        conn = sqlite3.connect(db)
        runs_cols = [row[1] for row in conn.execute("PRAGMA table_info(runs)")]
        conn.close()
        assert runs_cols.count("failure_reason") == 1
        assert runs_cols.count("failure_kind") == 1


class TestTransitionRunFailureRecording:
    """REQ-PIPELINE-056 AC-002/AC-003: a failed run records why it failed."""

    def _running_run(self, store: IdentityStore) -> dict:
        branch = store.get_or_create_branch("pipe-fail", "main")
        run = store.create_run(
            pipeline_id="pipe-fail",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap",
        )
        store.transition_run(run["id"], RunStatus.RUNNING)
        return run

    def test_failed_transition_records_reason_and_kind(self, store):
        run = self._running_run(store)

        updated = store.transition_run(
            run["id"],
            RunStatus.FAILED,
            failure_reason="node 'a' failed: fatal: disk full",
            failure_kind=RunFailureKind.NODE_FAILURE,
        )

        assert updated["failure_reason"] == "node 'a' failed: fatal: disk full"
        assert updated["failure_kind"] == "node_failure"
        persisted = store.get_run(run["id"])
        assert persisted["failure_reason"] == "node 'a' failed: fatal: disk full"
        assert persisted["failure_kind"] == "node_failure"

    def test_failure_reason_is_sanitized_at_the_write_point(self, store):
        """bug-006 parity with transition_node_run: an unbounded or
        secret-bearing reason must not reach an operator-facing field."""
        run = self._running_run(store)

        updated = store.transition_run(
            run["id"],
            RunStatus.FAILED,
            failure_reason="fatal: auth failed, api_key=sk-verysecretvalue1234",
        )

        assert "sk-verysecretvalue1234" not in updated["failure_reason"]
        assert "<redacted>" in updated["failure_reason"]

    def test_oversize_failure_reason_is_truncated(self, store):
        run = self._running_run(store)

        updated = store.transition_run(run["id"], RunStatus.FAILED, failure_reason="x" * 10_000)

        assert len(updated["failure_reason"]) <= 4000
        assert updated["failure_reason"].endswith("... [truncated]")

    def test_accepts_plain_string_kind(self, store):
        run = self._running_run(store)

        updated = store.transition_run(
            run["id"],
            RunStatus.FAILED,
            failure_reason="refused to start",
            failure_kind="configuration_error",
        )

        assert updated["failure_kind"] == "configuration_error"

    def test_rejects_unknown_kind(self, store):
        run = self._running_run(store)

        with pytest.raises(ValueError):
            store.transition_run(run["id"], RunStatus.FAILED, failure_kind="not_a_real_kind")

    def test_rejects_failure_arguments_on_non_failed_target(self, store):
        run = self._running_run(store)

        with pytest.raises(ValueError, match="only be set when transitioning"):
            store.transition_run(run["id"], RunStatus.COMPLETED, failure_reason="should not stick")

    def test_failed_transition_without_failure_arguments_still_works(self, store):
        """Backwards compatibility: existing callers pass no failure arguments
        and must keep transitioning cleanly, leaving both columns NULL."""
        run = self._running_run(store)

        updated = store.transition_run(run["id"], RunStatus.FAILED)

        assert updated["status"] == "failed"
        assert updated["failure_reason"] is None
        assert updated["failure_kind"] is None


# ---------------------------------------------------------------------------
# Node-run output chunks (REQ-PIPELINE-058)
# ---------------------------------------------------------------------------


def _seed_node_run(store: IdentityStore) -> tuple[str, str]:
    branch = store.create_branch("pipe-A", "main")
    run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
    node_run = store.create_node_run(run["id"], "agent-node")
    return run["id"], node_run["id"]


def test_output_chunks_table_exists(store: IdentityStore) -> None:
    with store._connect() as conn:
        tables = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
    assert "node_run_output_chunks" in tables


def test_append_and_list_output_chunks_ordered(store: IdentityStore) -> None:
    run_id, node_run_id = _seed_node_run(store)
    store.append_output_chunk(node_run_id, run_id, 2, "second")
    store.append_output_chunk(node_run_id, run_id, 0, "zeroth")
    store.append_output_chunk(node_run_id, run_id, 1, "first")

    chunks = store.list_output_chunks(node_run_id)

    assert [c["content"] for c in chunks] == ["zeroth", "first", "second"]
    assert [c["seq"] for c in chunks] == [0, 1, 2]
    assert all(c["stream"] == "stdout" for c in chunks)


def test_append_output_chunk_rejects_duplicate_seq(store: IdentityStore) -> None:
    run_id, node_run_id = _seed_node_run(store)
    store.append_output_chunk(node_run_id, run_id, 0, "a")
    with pytest.raises(sqlite3.IntegrityError):
        store.append_output_chunk(node_run_id, run_id, 0, "b")


def test_max_output_chunk_seq_returns_none_when_no_chunks(store: IdentityStore) -> None:
    _, node_run_id = _seed_node_run(store)
    assert store.max_output_chunk_seq(node_run_id) is None


def test_max_output_chunk_seq_returns_highest_seq(store: IdentityStore) -> None:
    """bug-012: the retry loop's _ChunkSink resumes from this value."""
    run_id, node_run_id = _seed_node_run(store)
    store.append_output_chunk(node_run_id, run_id, 0, "a")
    store.append_output_chunk(node_run_id, run_id, 2, "c")
    store.append_output_chunk(node_run_id, run_id, 1, "b")

    assert store.max_output_chunk_seq(node_run_id) == 2


def test_max_output_chunk_seq_is_scoped_to_node_run(store: IdentityStore) -> None:
    run_id, node_run_id = _seed_node_run(store)
    other_node_run = store.create_node_run(run_id, "other-node")
    store.append_output_chunk(node_run_id, run_id, 0, "a")
    store.append_output_chunk(other_node_run["id"], run_id, 5, "z")

    assert store.max_output_chunk_seq(node_run_id) == 0


def test_list_output_chunks_for_run(store: IdentityStore) -> None:
    run_id, node_run_id = _seed_node_run(store)
    store.append_output_chunk(node_run_id, run_id, 0, "x")
    store.append_output_chunk(node_run_id, run_id, 1, "y")

    chunks = store.list_output_chunks_for_run(run_id)

    assert [c["content"] for c in chunks] == ["x", "y"]


def test_output_chunks_stderr_stream(store: IdentityStore) -> None:
    run_id, node_run_id = _seed_node_run(store)
    store.append_output_chunk(node_run_id, run_id, 0, "err", stream="stderr")
    chunks = store.list_output_chunks(node_run_id)
    assert chunks[0]["stream"] == "stderr"


def test_output_chunks_migration_on_preexisting_db(tmp_path: Path) -> None:
    db = tmp_path / "state.db"
    # Simulate a pre-PIPELINE-058 DB: create the identity schema, then drop
    # the chunks table to mimic an older version that never had it.
    store = IdentityStore(db)
    with store._connect() as conn:
        conn.execute("DROP TABLE node_run_output_chunks")
        conn.commit()

    # Re-open: the idempotent migration must recreate the table without loss.
    reopened = IdentityStore(db)
    with reopened._connect() as conn:
        tables = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
    assert "node_run_output_chunks" in tables


def _downgrade_node_runs_to_pre_skipped(db_path: Path) -> None:
    """Rewrite node_runs with the pre-skipped CHECK constraint, preserving rows."""
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.executescript(
            """
            BEGIN;
            CREATE TABLE node_runs_legacy (
                id              TEXT PRIMARY KEY,
                run_id          TEXT NOT NULL REFERENCES runs (id),
                node_id         TEXT NOT NULL,
                short_id        TEXT,
                status          TEXT NOT NULL CHECK (
                    status IN ('running', 'hitl_needed', 'completed', 'failed', 'cancelled')
                ),
                start_timestamp TEXT NOT NULL,
                end_timestamp   TEXT,
                failure_reason  TEXT,
                output          TEXT,
                output_detail   TEXT
            );
            INSERT INTO node_runs_legacy
                SELECT id, run_id, node_id, short_id, status,
                       start_timestamp, end_timestamp, failure_reason,
                       output, output_detail
                FROM node_runs;
            DROP TABLE node_runs;
            ALTER TABLE node_runs_legacy RENAME TO node_runs;
            COMMIT;
            """
        )
    finally:
        conn.close()


def test_skipped_status_migration_on_populated_preexisting_db(tmp_path: Path) -> None:
    """The skipped-status rebuild must survive a DB that has recorded runs.

    `node_run_output_chunks` references `node_runs (id)`. Recreating node_runs
    with foreign-key enforcement left on fails with "FOREIGN KEY constraint
    failed" as soon as one child chunk row exists — which is true of every DB
    that has executed a node, so the engine could not open an existing store.
    """
    db = tmp_path / "state.db"
    store = IdentityStore(db)
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], node_id="build")

    # The child row is what makes the parent rebuild fail when FKs are enforced.
    conn = sqlite3.connect(db)
    try:
        conn.execute(
            "INSERT INTO node_run_output_chunks "
            "(id, node_run_id, run_id, seq, stream, content, created_at) "
            "VALUES ('chunk-1', ?, ?, 1, 'stdout', 'out', '2026-01-01T00:00:00Z')",
            (node_run["id"], run["id"]),
        )
        conn.commit()
    finally:
        conn.close()

    _downgrade_node_runs_to_pre_skipped(db)

    # Re-opening triggers the migration; it must complete rather than raise.
    IdentityStore(db)

    conn = sqlite3.connect(db)
    try:
        schema = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'node_runs'"
        ).fetchone()[0]
        node_run_count = conn.execute("SELECT COUNT(*) FROM node_runs").fetchone()[0]
        chunk_count = conn.execute("SELECT COUNT(*) FROM node_run_output_chunks").fetchone()[0]
    finally:
        conn.close()

    assert "'skipped'" in schema
    assert node_run_count == 1
    assert chunk_count == 1

    # Enforcement is restored after the rebuild, not left disabled.
    reopened = IdentityStore(db)
    conn = reopened._connect()
    try:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO node_run_output_chunks "
                "(id, node_run_id, run_id, seq, stream, content, created_at) "
                "VALUES ('chunk-orphan', 'missing', 'missing', 2, 'stdout', 'x', 'ts')"
            )
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# REQ-PIPELINE-073: pause/restart schema (pid column, paused status,
# paused_nodes table)
# ---------------------------------------------------------------------------


def test_node_runs_has_pid_column_on_fresh_db(store: IdentityStore) -> None:
    assert "pid" in _table_columns(store, "node_runs")


def test_paused_nodes_table_created_on_fresh_db(store: IdentityStore) -> None:
    with store._connect() as conn:
        tables = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
    assert "paused_nodes" in tables


def test_set_node_run_pid_persists_and_reads_back(store: IdentityStore) -> None:
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], node_id="scan")
    assert store.get_node_run(node_run["id"])["pid"] is None

    store.set_node_run_pid(node_run["id"], 12345)

    assert store.get_node_run(node_run["id"])["pid"] == 12345


def test_set_node_run_pid_on_unknown_node_run_is_a_silent_no_op(
    store: IdentityStore,
) -> None:
    # No row to update -- must not raise (mirrors the `db_path is None`
    # no-op convention `_record_node_run_pid` follows in runner.py).
    store.set_node_run_pid("does-not-exist", 999)


def _downgrade_node_runs_to_pre_paused(db_path: Path) -> None:
    """Rewrite node_runs with the pre-paused CHECK constraint, preserving rows."""
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.executescript(
            """
            BEGIN;
            CREATE TABLE node_runs_legacy (
                id              TEXT PRIMARY KEY,
                run_id          TEXT NOT NULL REFERENCES runs (id),
                node_id         TEXT NOT NULL,
                short_id        TEXT,
                status          TEXT NOT NULL CHECK (
                    status IN ('running', 'hitl_needed', 'completed', 'failed', 'cancelled', 'skipped')
                ),
                start_timestamp TEXT NOT NULL,
                end_timestamp   TEXT,
                failure_reason  TEXT,
                output          TEXT,
                output_detail   TEXT,
                variable_scope  TEXT,
                failure_diagnostic TEXT,
                pack_revision   TEXT
            );
            INSERT INTO node_runs_legacy
                SELECT id, run_id, node_id, short_id, status,
                       start_timestamp, end_timestamp, failure_reason,
                       output, output_detail, variable_scope,
                       failure_diagnostic, pack_revision
                FROM node_runs;
            DROP TABLE node_runs;
            ALTER TABLE node_runs_legacy RENAME TO node_runs;
            COMMIT;
            """
        )
    finally:
        conn.close()


def test_paused_status_migration_on_populated_preexisting_db(tmp_path: Path) -> None:
    """The paused-status rebuild must survive a DB that has recorded runs.

    Mirrors `test_skipped_status_migration_on_populated_preexisting_db`: a
    `node_run_output_chunks` child row is what makes the parent rebuild fail
    when foreign keys are enforced, which is true of any DB that has executed
    a node.
    """
    db = tmp_path / "state.db"
    store = IdentityStore(db)
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], node_id="build")
    store.set_node_run_pid(node_run["id"], 4242)

    conn = sqlite3.connect(db)
    try:
        conn.execute(
            "INSERT INTO node_run_output_chunks "
            "(id, node_run_id, run_id, seq, stream, content, created_at) "
            "VALUES ('chunk-1', ?, ?, 1, 'stdout', 'out', '2026-01-01T00:00:00Z')",
            (node_run["id"], run["id"]),
        )
        conn.commit()
    finally:
        conn.close()

    _downgrade_node_runs_to_pre_paused(db)

    # Re-opening triggers the migration; it must complete rather than raise,
    # and the pid column value written before the downgrade-and-rebuild
    # round trip must survive (the pid migration re-runs as a no-op since
    # the column already exists on the reopen, and the recreate must have
    # carried the pre-downgrade column set including `pid` -- but the
    # downgrade fixture strips it, exercising the pid-column-add path fresh).
    IdentityStore(db)

    conn = sqlite3.connect(db)
    try:
        schema = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'node_runs'"
        ).fetchone()[0]
        node_run_count = conn.execute("SELECT COUNT(*) FROM node_runs").fetchone()[0]
        chunk_count = conn.execute("SELECT COUNT(*) FROM node_run_output_chunks").fetchone()[0]
        pid_value = conn.execute(
            "SELECT pid FROM node_runs WHERE id = ?", (node_run["id"],)
        ).fetchone()[0]
    finally:
        conn.close()

    assert "'paused'" in schema
    assert node_run_count == 1
    assert chunk_count == 1
    # The downgrade fixture strips the pid column entirely, so re-adding it
    # (pid migration, which runs before the recreate) starts every row at
    # NULL regardless of what was recorded before the downgrade -- asserting
    # this documents that a downgrade to a schema without the column is
    # necessarily lossy for that column, distinct from the recreate itself
    # (which does preserve every column it is handed).
    assert pid_value is None

    # Enforcement is restored after the rebuild, not left disabled.
    reopened = IdentityStore(db)
    conn = reopened._connect()
    try:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "INSERT INTO node_run_output_chunks "
                "(id, node_run_id, run_id, seq, stream, content, created_at) "
                "VALUES ('chunk-orphan', 'missing', 'missing', 2, 'stdout', 'x', 'ts')"
            )
    finally:
        conn.close()


def test_connect_sets_busy_timeout(tmp_path: Path) -> None:
    """bug-023 / arch-003: IdentityStore writes to the same physical
    state.db file as pipeline/src/state.py and server/src/store.py, both of
    which already wait up to 30s for the WAL lock before raising
    OperationalError, rather than the sqlite3 stdlib default (5s)."""
    store = IdentityStore(tmp_path / "state.db")

    conn = store._connect()
    try:
        busy_timeout_ms = conn.execute("PRAGMA busy_timeout").fetchone()[0]
    finally:
        conn.close()

    assert busy_timeout_ms == 30_000


# ---------------------------------------------------------------------------
# REQ-PLATFORM-030: Autonomous Pipeline Monitor pending-patch queue
# ---------------------------------------------------------------------------


def test_pending_node_patches_table_created_on_fresh_db(store: IdentityStore) -> None:
    with store._connect() as conn:
        tables = {
            row["name"]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
    assert "pending_node_patches" in tables


def test_get_pending_node_patch_returns_none_when_absent(store: IdentityStore) -> None:
    assert store.get_pending_node_patch("run-1", "node-1") is None


def test_get_pending_node_patch_reads_back_inserted_row(store: IdentityStore) -> None:
    run = _running_run(store)
    with store._connect() as conn:
        conn.execute(
            "INSERT INTO pending_node_patches "
            "(run_id, node_id, patch, monitor_run_id, confidence, rationale, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                run["id"],
                "deploy",
                '{"model": "opus"}',
                "monitor-run-1",
                0.9,
                "model underperforming",
                "2026-01-01T00:00:00.000000Z",
            ),
        )

    patch = store.get_pending_node_patch(run["id"], "deploy")
    assert patch is not None
    assert patch["patch"] == '{"model": "opus"}'
    assert patch["confidence"] == 0.9


def test_delete_pending_node_patch_removes_row_and_reports_true(
    store: IdentityStore,
) -> None:
    run = _running_run(store)
    with store._connect() as conn:
        conn.execute(
            "INSERT INTO pending_node_patches "
            "(run_id, node_id, patch, monitor_run_id, confidence, rationale, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                run["id"],
                "deploy",
                '{"model": "opus"}',
                None,
                0.9,
                None,
                "2026-01-01T00:00:00.000000Z",
            ),
        )

    assert store.delete_pending_node_patch(run["id"], "deploy") is True
    assert store.get_pending_node_patch(run["id"], "deploy") is None


def test_delete_pending_node_patch_returns_false_when_absent(
    store: IdentityStore,
) -> None:
    assert store.delete_pending_node_patch("run-1", "node-1") is False


def _downgrade_node_runs_to_pre_paused_keeping_attempt(db_path: Path) -> None:
    """Revert only the status CHECK, preserving the `attempt` column.

    `_downgrade_node_runs_to_pre_paused` strips every column added after the
    pre-paused shape, which cannot exercise whether the paused rebuild
    *carries an existing column forward*. This fixture models the real
    upgrade order instead: a DB that already received `attempt` by
    `ALTER TABLE` but has not yet had its status CHECK widened.
    """
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.executescript(
            """
            BEGIN;
            CREATE TABLE node_runs_legacy (
                id              TEXT PRIMARY KEY,
                run_id          TEXT NOT NULL REFERENCES runs (id),
                node_id         TEXT NOT NULL,
                short_id        TEXT,
                status          TEXT NOT NULL CHECK (
                    status IN ('running', 'hitl_needed', 'completed', 'failed', 'cancelled', 'skipped')
                ),
                start_timestamp TEXT NOT NULL,
                end_timestamp   TEXT,
                failure_reason  TEXT,
                output          TEXT,
                output_detail   TEXT,
                variable_scope  TEXT,
                failure_diagnostic TEXT,
                pack_revision   TEXT,
                pid             INTEGER,
                attempt         INTEGER NOT NULL DEFAULT 1
            );
            INSERT INTO node_runs_legacy
                SELECT id, run_id, node_id, short_id, status,
                       start_timestamp, end_timestamp, failure_reason,
                       output, output_detail, variable_scope,
                       failure_diagnostic, pack_revision, pid, attempt
                FROM node_runs;
            DROP TABLE node_runs;
            ALTER TABLE node_runs_legacy RENAME TO node_runs;
            COMMIT;
            """
        )
    finally:
        conn.close()


def test_paused_status_rebuild_carries_the_attempt_column_forward(tmp_path: Path) -> None:
    """The paused-status recreate must not drop `attempt` (REQ-EXTENSION-026).

    `_migrate_node_runs_paused_status` rebuilds `node_runs` from an explicit
    column list. When that list omitted `attempt`, the column added moments
    earlier by `_migrate_node_runs_attempt` was silently dropped again, and
    every subsequent `create_node_run` -- which lists `attempt` -- failed with
    "no such column: attempt". That broke every run on any database created
    before the bounded-retry work, so this asserts the column, a recorded
    non-default value, and a following insert all survive the recreate.
    """
    db = tmp_path / "state.db"
    store = IdentityStore(db)
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], node_id="build")

    # Record a second attempt so the assertion below distinguishes a carried
    # value from a column re-added at its `DEFAULT 1`.
    conn = sqlite3.connect(db)
    try:
        conn.execute("UPDATE node_runs SET attempt = 2 WHERE id = ?", (node_run["id"],))
        conn.commit()
    finally:
        conn.close()

    _downgrade_node_runs_to_pre_paused_keeping_attempt(db)

    reopened = IdentityStore(db)

    conn = sqlite3.connect(db)
    try:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(node_runs)")}
        schema = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'node_runs'"
        ).fetchone()[0]
        carried_attempt = conn.execute(
            "SELECT attempt FROM node_runs WHERE id = ?", (node_run["id"],)
        ).fetchone()[0]
    finally:
        conn.close()

    assert "attempt" in columns
    assert "'paused'" in schema
    assert carried_attempt == 2
    # The insert path that the dropped column used to break.
    assert reopened.create_node_run(run["id"], node_id="package") is not None


# ---------------------------------------------------------------------------
# REQ-PIPELINE-076: per-node usage/cost/served-model columns
# ---------------------------------------------------------------------------

_USAGE_COLUMNS = (
    "usage_input_tokens",
    "usage_output_tokens",
    "usage_cache_creation_tokens",
    "usage_cache_read_tokens",
    "usage_thinking_tokens",
    "reported_cost",
    "served_model",
)


def test_node_runs_has_usage_columns_on_fresh_db(store: IdentityStore) -> None:
    columns = _table_columns(store, "node_runs")
    for column in _USAGE_COLUMNS:
        assert column in columns


def test_create_node_run_leaves_usage_columns_null(store: IdentityStore) -> None:
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], node_id="scan")
    fetched = store.get_node_run(node_run["id"])
    for column in _USAGE_COLUMNS:
        assert fetched[column] is None


def _append_usage(
    store: IdentityStore,
    run_id: str,
    node_run_id: str,
    node_id: str,
    *,
    attempt_number: int = 1,
    usage_reported: bool = True,
    **usage_kwargs,
) -> str:
    return store.append_invocation_usage(
        run_id=run_id,
        node_run_id=node_run_id,
        node_id=node_id,
        attempt_number=attempt_number,
        invocation_kind="agent_node",
        outcome_status="completed",
        usage_reported=usage_reported,
        **usage_kwargs,
    )


def test_refresh_node_run_usage_cache_persists_and_reads_back(store: IdentityStore) -> None:
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], node_id="scan")

    _append_usage(
        store,
        run["id"],
        node_run["id"],
        "scan",
        usage_input_tokens=100,
        usage_output_tokens=50,
        usage_cache_creation_tokens=10,
        usage_cache_read_tokens=5,
        usage_thinking_tokens=2,
        reported_cost=0.0123,
        served_model="claude-sonnet-5",
    )
    store.refresh_node_run_usage_cache(node_run["id"])

    fetched = store.get_node_run(node_run["id"])
    assert fetched["usage_input_tokens"] == 100
    assert fetched["usage_output_tokens"] == 50
    assert fetched["usage_cache_creation_tokens"] == 10
    assert fetched["usage_cache_read_tokens"] == 5
    assert fetched["usage_thinking_tokens"] == 2
    assert fetched["reported_cost"] == 0.0123
    assert fetched["served_model"] == "claude-sonnet-5"


def test_node_run_usage_cache_measured_zero_is_not_null(store: IdentityStore) -> None:
    """A measured zero must round-trip as `0`, distinguishable from `NULL`
    (unreported) -- AC-002's whole point."""
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], node_id="scan")

    _append_usage(store, run["id"], node_run["id"], "scan", usage_input_tokens=0)
    store.refresh_node_run_usage_cache(node_run["id"])

    fetched = store.get_node_run(node_run["id"])
    assert fetched["usage_input_tokens"] == 0
    assert fetched["usage_input_tokens"] is not None
    # Every other usage column was never reported by this call.
    assert fetched["usage_output_tokens"] is None


def test_node_run_usage_cache_accumulates_across_appends(
    store: IdentityStore,
) -> None:
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], node_id="scan")

    _append_usage(
        store, run["id"], node_run["id"], "scan", attempt_number=1, usage_input_tokens=100
    )
    _append_usage(
        store, run["id"], node_run["id"], "scan", attempt_number=2, usage_input_tokens=150
    )
    store.refresh_node_run_usage_cache(node_run["id"])

    fetched = store.get_node_run(node_run["id"])
    assert fetched["usage_input_tokens"] == 250


def test_refresh_node_run_usage_cache_on_unknown_node_run_is_a_silent_no_op(
    store: IdentityStore,
) -> None:
    store.refresh_node_run_usage_cache("does-not-exist")


def test_node_run_usage_append_only_trigger_aborts_update(store: IdentityStore) -> None:
    """AC-001: the ledger cannot be revised after the fact."""
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], node_id="scan")
    usage_id = _append_usage(store, run["id"], node_run["id"], "scan", usage_input_tokens=10)

    with store._connect() as conn:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "UPDATE node_run_usage SET usage_input_tokens = 999 WHERE id = ?",
                (usage_id,),
            )


def test_aggregate_node_usage_null_when_no_usage_reported_rows(store: IdentityStore) -> None:
    """Absent usage must aggregate to NULL, never a coerced zero (AC-002)."""
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], node_id="scan")
    _append_usage(store, run["id"], node_run["id"], "scan", usage_reported=False)

    summary = store.aggregate_node_usage(node_run["id"])
    assert summary["usage_reported"] is False
    assert summary["usage_input_tokens"] is None


def test_aggregate_run_usage_sums_across_node_runs_out_of_order_insert(
    store: IdentityStore,
) -> None:
    run = _running_run(store)
    node_run_a = store.create_node_run(run["id"], node_id="scan")
    node_run_b = store.create_node_run(run["id"], node_id="build")

    # Insert the later node run's usage row first to exercise ordering.
    _append_usage(store, run["id"], node_run_b["id"], "build", usage_input_tokens=20)
    _append_usage(store, run["id"], node_run_a["id"], "scan", usage_input_tokens=30)

    summary = store.aggregate_run_usage(run["id"])
    assert summary["usage_input_tokens"] == 50


def test_list_invocation_usage_returns_rows_for_run(store: IdentityStore) -> None:
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], node_id="scan")
    _append_usage(store, run["id"], node_run["id"], "scan", attempt_number=1)
    _append_usage(store, run["id"], node_run["id"], "scan", attempt_number=2)

    rows = store.list_invocation_usage(run["id"])
    assert len(rows) == 2
    assert [row["attempt_number"] for row in rows] == [1, 2]

    scoped = store.list_invocation_usage(run["id"], node_run_id=node_run["id"])
    assert len(scoped) == 2


def _downgrade_node_runs_strip_usage_columns(db_path: Path) -> None:
    """Rewrite node_runs at the pre-REQ-PIPELINE-076 shape, preserving rows."""
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.executescript(
            """
            BEGIN;
            CREATE TABLE node_runs_legacy (
                id              TEXT PRIMARY KEY,
                run_id          TEXT NOT NULL REFERENCES runs (id),
                node_id         TEXT NOT NULL,
                short_id        TEXT,
                status          TEXT NOT NULL CHECK (
                    status IN ('running', 'hitl_needed', 'completed', 'failed', 'cancelled', 'skipped', 'paused')
                ),
                start_timestamp TEXT NOT NULL,
                end_timestamp   TEXT,
                failure_reason  TEXT,
                output          TEXT,
                output_detail   TEXT,
                variable_scope  TEXT,
                failure_diagnostic TEXT,
                pack_revision   TEXT,
                pid             INTEGER,
                attempt         INTEGER NOT NULL DEFAULT 1
            );
            INSERT INTO node_runs_legacy
                SELECT id, run_id, node_id, short_id, status,
                       start_timestamp, end_timestamp, failure_reason,
                       output, output_detail, variable_scope,
                       failure_diagnostic, pack_revision, pid, attempt
                FROM node_runs;
            DROP TABLE node_runs;
            ALTER TABLE node_runs_legacy RENAME TO node_runs;
            CREATE INDEX IF NOT EXISTS idx_node_runs_run ON node_runs (run_id);
            CREATE INDEX IF NOT EXISTS idx_node_runs_status ON node_runs (status);
            COMMIT;
            """
        )
    finally:
        conn.close()


def test_usage_columns_migration_on_populated_preexisting_db(tmp_path: Path) -> None:
    """A DB created at the pre-REQ-PIPELINE-076 shape gains the seven usage
    columns on reopen, and pre-existing rows read them back as NULL rather
    than a coerced 0."""
    db = tmp_path / "state.db"
    store = IdentityStore(db)
    run = _running_run(store)
    node_run = store.create_node_run(run["id"], node_id="build")

    _downgrade_node_runs_strip_usage_columns(db)

    reopened = IdentityStore(db)

    columns = _table_columns(reopened, "node_runs")
    for column in _USAGE_COLUMNS:
        assert column in columns

    fetched = reopened.get_node_run(node_run["id"])
    for column in _USAGE_COLUMNS:
        assert fetched[column] is None

    # The migration must not have broken the ordinary create path.
    assert reopened.create_node_run(run["id"], node_id="package") is not None
