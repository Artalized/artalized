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
from pathlib import Path

import pytest

from artalized_pipeline.state import (
    SQLiteStateStore,
    incident_key,
    normalize_failure_signature,
)

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def store(tmp_path: Path) -> SQLiteStateStore:
    return SQLiteStateStore(tmp_path / "state.db")


# ---------------------------------------------------------------------------
# TC-001: Pipeline state stored in SQLite (AC-001)
# ---------------------------------------------------------------------------


def test_store_and_retrieve_pipeline_state(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-1", "/proj/artalized")
    store.update_status("pipe-1", status="running", current_node="implement")

    record = store.get_pipeline("pipe-1")

    assert record is not None
    assert record["pipeline_id"] == "pipe-1"
    assert record["project_path"] == "/proj/artalized"
    assert record["status"] == "running"
    assert record["current_node"] == "implement"


def test_get_pipeline_returns_none_for_unknown_id(store: SQLiteStateStore) -> None:
    assert store.get_pipeline("no-such-pipeline") is None


def test_register_pipeline_initial_status_is_pending(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-2", "/proj/x")
    record = store.get_pipeline("pipe-2")
    assert record is not None
    assert record["status"] == "pending"
    assert record["current_node"] is None


def test_update_status_clears_current_node_when_none(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-3", "/proj/x")
    store.update_status("pipe-3", status="running", current_node="build")
    store.update_status("pipe-3", status="complete", current_node=None)

    record = store.get_pipeline("pipe-3")
    assert record["status"] == "complete"
    assert record["current_node"] is None


# ---------------------------------------------------------------------------
# TC-002: Concurrent writes succeed without data loss (AC-002)
# ---------------------------------------------------------------------------


def test_concurrent_writes_no_data_loss(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-concurrent", "/proj/artalized")

    thread_count = 10
    barrier = threading.Barrier(thread_count)
    errors: list[Exception] = []

    def write(index: int) -> None:
        try:
            barrier.wait()
            store.record_incident(
                run_id="run-concurrent",
                pipeline_id="pipe-concurrent",
                failure_reason=f"failure-{index}",
                node_id="implement",
            )
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=write, args=(i,)) for i in range(thread_count)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors, f"Thread errors: {errors}"

    incidents = store.list_incidents(run_id="run-concurrent")
    assert len(incidents) == thread_count


# ---------------------------------------------------------------------------
# REQ-SERVER-028 TC-001/TC-003: incident store with per-run dedupe
# ---------------------------------------------------------------------------


def test_record_incident_stores_all_required_fields(store: SQLiteStateStore) -> None:
    result = store.record_incident(
        run_id="run-1",
        pipeline_id="pipe-1",
        failure_reason='{"code": "boom", "detail": "exit 2"}',
        node_id="build",
        node_type="script",
        output_detail='{"kind": "script", "stdout": "", "stderr": "boom"}',
        severity="error",
        suggested_fix="pin the compiler version",
    )

    assert result["created"] is True
    row = store.get_incident(result["id"])
    assert row is not None
    assert row["run_id"] == "run-1"
    assert row["pipeline_id"] == "pipe-1"
    assert row["node_id"] == "build"
    assert row["node_type"] == "script"
    assert row["failure_reason"] == '{"code": "boom", "detail": "exit 2"}'
    assert row["output_detail"] == '{"kind": "script", "stdout": "", "stderr": "boom"}'
    assert row["severity"] == "error"
    assert row["resolved"] == 0
    assert row["suggested_fix"] == "pin the compiler version"
    assert row["occurrence_count"] == 1
    assert row["created_at"] == row["last_occurred_at"]
    assert row["created_at"].endswith("Z")


def test_record_incident_defaults_watchdog_fields_to_none(
    store: SQLiteStateStore,
) -> None:
    """REQ-PIPELINE-063 AC-003: a watchdog-less incident (the caller omits
    `attempts`/`budget_consumed`) reads back `None` for both, indistinguishable
    from a pre-REQ-PIPELINE-063 incident row."""
    result = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="exit 2", node_id="build"
    )

    row = store.get_incident(result["id"])
    assert row is not None
    assert row["attempts"] is None
    assert row["budget_consumed"] is None


def test_record_incident_stores_watchdog_attempts_and_budget(
    store: SQLiteStateStore,
) -> None:
    """REQ-PIPELINE-063 AC-003: the Agent Watchdog's actual attempts made and
    (when measured) budget consumed are recorded alongside the other
    incident fields."""
    result = store.record_incident(
        run_id="run-1",
        pipeline_id="pipe-1",
        failure_reason="exit 2",
        node_id="build",
        attempts=3,
        budget_consumed=1500,
    )

    row = store.get_incident(result["id"])
    assert row is not None
    assert row["attempts"] == 3
    assert row["budget_consumed"] == 1500


def test_repeat_occurrence_refreshes_watchdog_attempts_and_budget(
    store: SQLiteStateStore,
) -> None:
    """A repeat identical failure's `attempts`/`budget_consumed` refresh to
    the latest occurrence's values, same as `last_occurred_at`."""
    store.record_incident(
        run_id="run-1",
        pipeline_id="pipe-1",
        failure_reason="exit 2",
        node_id="build",
        attempts=1,
        budget_consumed=500,
    )
    second = store.record_incident(
        run_id="run-1",
        pipeline_id="pipe-1",
        failure_reason="exit 2",
        node_id="build",
        attempts=2,
        budget_consumed=1200,
    )

    assert second["occurrence_count"] == 2
    assert second["attempts"] == 2
    assert second["budget_consumed"] == 1200


def test_repeat_identical_failure_increments_occurrence_count(
    store: SQLiteStateStore,
) -> None:
    first = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="exit 2", node_id="build"
    )
    second = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="exit 2", node_id="build"
    )

    assert second["created"] is False
    assert second["id"] == first["id"]
    assert second["occurrence_count"] == 2
    assert second["last_occurred_at"] >= first["last_occurred_at"]
    assert second["created_at"] == first["created_at"]
    assert len(store.list_incidents(run_id="run-1")) == 1


def test_whitespace_variations_dedupe_to_one_incident(store: SQLiteStateStore) -> None:
    store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="exit  2\n", node_id="build"
    )
    repeat = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason=" exit 2", node_id="build"
    )
    assert repeat["created"] is False
    assert repeat["occurrence_count"] == 2


def test_different_failure_reason_opens_separate_incident(
    store: SQLiteStateStore,
) -> None:
    store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="exit 2", node_id="build"
    )
    other = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="exit 3", node_id="build"
    )
    assert other["created"] is True
    assert len(store.list_incidents(run_id="run-1")) == 2


def test_same_failure_in_other_run_opens_separate_incident(
    store: SQLiteStateStore,
) -> None:
    store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="exit 2", node_id="build"
    )
    other = store.record_incident(
        run_id="run-2", pipeline_id="pipe-1", failure_reason="exit 2", node_id="build"
    )
    assert other["created"] is True
    assert len(store.list_incidents(run_id="run-1")) == 1
    assert len(store.list_incidents(run_id="run-2")) == 1


def test_separate_store_instances_dedupe_run_level_incident(tmp_path: Path) -> None:
    """bug-003: dedupe holds across store instances (separate process locks).

    Run-level incidents (no node) store node_id as '' so the UNIQUE
    constraint covers them; the atomic upsert means the second writer
    increments instead of raising IntegrityError or inserting a duplicate.
    Readers still see node_id as None.
    """
    db_path = tmp_path / "state.db"
    first_writer = SQLiteStateStore(db_path)
    second_writer = SQLiteStateStore(db_path)

    first = first_writer.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="startup refused"
    )
    second = second_writer.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="startup refused"
    )

    assert first["created"] is True
    assert second["created"] is False
    assert second["id"] == first["id"]
    assert second["occurrence_count"] == 2
    incidents = first_writer.list_incidents(run_id="run-1")
    assert len(incidents) == 1
    assert incidents[0]["node_id"] is None


def test_run_level_incident_without_node_dedupes(store: SQLiteStateStore) -> None:
    first = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="startup refused"
    )
    repeat = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="startup refused"
    )
    assert first["created"] is True
    assert repeat["created"] is False
    assert repeat["occurrence_count"] == 2


def test_list_incidents_filters(store: SQLiteStateStore) -> None:
    store.record_incident(run_id="run-1", pipeline_id="pipe-a", failure_reason="one", node_id="n1")
    kept = store.record_incident(
        run_id="run-2", pipeline_id="pipe-b", failure_reason="two", node_id="n2"
    )
    store.resolve_incident(kept["id"])

    assert {i["run_id"] for i in store.list_incidents()} == {"run-1", "run-2"}
    assert [i["id"] for i in store.list_incidents(run_id="run-2")] == [kept["id"]]
    assert [i["pipeline_id"] for i in store.list_incidents(pipeline_id="pipe-a")] == ["pipe-a"]
    assert [i["id"] for i in store.list_incidents(resolved=True)] == [kept["id"]]
    assert [i["run_id"] for i in store.list_incidents(resolved=False)] == ["run-1"]


def test_resolve_incident_flips_flag_once(store: SQLiteStateStore) -> None:
    incident = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="exit 2", node_id="build"
    )
    assert store.resolve_incident(incident["id"]) is True
    assert store.get_incident(incident["id"])["resolved"] == 1
    assert store.resolve_incident(999999) is False


def test_resolve_survives_further_occurrences(store: SQLiteStateStore) -> None:
    incident = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="exit 2", node_id="build"
    )
    store.resolve_incident(incident["id"])
    repeat = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="exit 2", node_id="build"
    )
    assert repeat["created"] is False
    assert repeat["resolved"] == 1
    assert repeat["occurrence_count"] == 2


def test_migration_drops_dead_engine_feedback_items_table(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy_feedback.db"
    with sqlite3.connect(db_path) as conn:
        conn.executescript(
            """
            CREATE TABLE engine_feedback_items (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                pipeline_id TEXT NOT NULL,
                node_id     TEXT,
                message     TEXT NOT NULL,
                resolved    INTEGER NOT NULL DEFAULT 0,
                created_at  TEXT NOT NULL
            );
            """
        )

    store = SQLiteStateStore(db_path)

    with sqlite3.connect(db_path) as conn:
        tables = {
            row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
    assert "engine_feedback_items" not in tables
    assert "engine_incidents" in tables
    # Idempotent on re-open.
    SQLiteStateStore(db_path)
    assert store.list_incidents() == []


def test_legacy_engine_incidents_table_migrates_watchdog_columns(
    tmp_path: Path,
) -> None:
    """REQ-PIPELINE-063 AC-003: a pre-existing `engine_incidents` table
    (from before `attempts`/`budget_consumed` existed) gains both columns on
    open, and its existing row survives unchanged with NULL for both --
    identical to how a genuinely watchdog-less incident reads."""
    db_path = tmp_path / "legacy_incidents.db"
    with sqlite3.connect(db_path) as conn:
        conn.executescript(
            """
            CREATE TABLE engine_incidents (
                id                INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id            TEXT NOT NULL,
                pipeline_id       TEXT NOT NULL,
                node_id           TEXT,
                node_type         TEXT,
                failure_signature TEXT NOT NULL,
                failure_reason    TEXT NOT NULL,
                output_detail     TEXT,
                severity          TEXT NOT NULL DEFAULT 'error',
                resolved          INTEGER NOT NULL DEFAULT 0,
                suggested_fix     TEXT,
                occurrence_count  INTEGER NOT NULL DEFAULT 1,
                created_at        TEXT NOT NULL,
                last_occurred_at  TEXT NOT NULL,
                UNIQUE (run_id, node_id, failure_signature)
            );
            INSERT INTO engine_incidents
                (run_id, pipeline_id, node_id, failure_signature,
                 failure_reason, created_at, last_occurred_at)
            VALUES
                ('run-legacy', 'pipe-legacy', 'build', 'sig-1',
                 'exit 2', '2026-01-01T00:00:00.000000Z',
                 '2026-01-01T00:00:00.000000Z');
            """
        )

    store = SQLiteStateStore(db_path)

    with sqlite3.connect(db_path) as conn:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(engine_incidents)")}
    assert {"attempts", "budget_consumed"} <= columns

    incidents = store.list_incidents(run_id="run-legacy")
    assert len(incidents) == 1
    assert incidents[0]["attempts"] is None
    assert incidents[0]["budget_consumed"] is None

    # Idempotent on re-open.
    SQLiteStateStore(db_path)
    assert store.list_incidents(run_id="run-legacy")[0]["failure_reason"] == "exit 2"


# ---------------------------------------------------------------------------
# TC-003: Workflow state queryable by the Artalized server (AC-003)
# ---------------------------------------------------------------------------


def test_list_pipelines_by_project(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-a1", "/proj/alpha")
    store.register_pipeline("pipe-a2", "/proj/alpha")
    store.register_pipeline("pipe-b1", "/proj/beta")

    alpha_pipelines = store.list_pipelines("/proj/alpha")
    beta_pipelines = store.list_pipelines("/proj/beta")
    empty_pipelines = store.list_pipelines("/proj/unknown")

    assert len(alpha_pipelines) == 2
    assert all(p["project_path"] == "/proj/alpha" for p in alpha_pipelines)
    assert len(beta_pipelines) == 1
    assert beta_pipelines[0]["pipeline_id"] == "pipe-b1"
    assert empty_pipelines == []


def test_list_pipelines_ordered_by_started_at_descending(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-first", "/proj/alpha")
    store.register_pipeline("pipe-second", "/proj/alpha")

    engine_pipelines = store.list_pipelines("/proj/alpha")

    # Most recently registered should be first
    assert engine_pipelines[0]["pipeline_id"] == "pipe-second"
    assert engine_pipelines[1]["pipeline_id"] == "pipe-first"


# ---------------------------------------------------------------------------
# Node execution operations (AC-010: state persistence and resume)
# ---------------------------------------------------------------------------


def test_record_node_start_creates_running_entry(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-nodes", "/proj/x")
    store.record_node_start("pipe-nodes", "analyze")

    completed = store.get_completed_node_ids("pipe-nodes")
    assert "analyze" not in completed  # still running


def test_record_node_complete_marks_node_done(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-nodes", "/proj/x")
    store.record_node_start("pipe-nodes", "analyze")
    store.record_node_complete("pipe-nodes", "analyze", output="review_result")

    completed = store.get_completed_node_ids("pipe-nodes")
    assert "analyze" in completed


def test_get_completed_node_ids_excludes_failed_nodes(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-nodes", "/proj/x")
    store.record_node_start("pipe-nodes", "step_ok")
    store.record_node_complete("pipe-nodes", "step_ok")
    store.record_node_start("pipe-nodes", "step_fail")
    store.record_node_failure("pipe-nodes", "step_fail", error="exit code 1")

    completed = store.get_completed_node_ids("pipe-nodes")
    assert "step_ok" in completed
    assert "step_fail" not in completed


def test_session_id_stored_and_retrieved(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-nodes", "/proj/x")
    store.record_node_start("pipe-nodes", "analyze")
    store.record_node_complete("pipe-nodes", "analyze", session_id="sess-abc123")

    session_id = store.get_node_session_id("pipe-nodes", "analyze")
    assert session_id == "sess-abc123"


def test_get_node_session_id_returns_none_when_absent(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-nodes", "/proj/x")

    assert store.get_node_session_id("pipe-nodes", "no-such-node") is None


def test_resume_skips_already_completed_nodes(store: SQLiteStateStore) -> None:
    """Simulates pipeline resume: completed nodes are skipped on second run."""
    store.register_pipeline("pipe-resume", "/proj/x")
    store.record_node_start("pipe-resume", "step1")
    store.record_node_complete("pipe-resume", "step1")
    store.record_node_start("pipe-resume", "step2")
    # step2 interrupted — not completed

    completed = store.get_completed_node_ids("pipe-resume")
    assert "step1" in completed
    assert "step2" not in completed


def test_get_node_output_returns_stored_value(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-nodes", "/proj/x")
    store.record_node_start("pipe-nodes", "check")
    store.record_node_complete("pipe-nodes", "check", output="yes")

    assert store.get_node_output("pipe-nodes", "check") == "yes"


def test_get_node_output_returns_none_when_absent(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-nodes", "/proj/x")

    assert store.get_node_output("pipe-nodes", "no-such-node") is None


def test_multiple_pipelines_node_state_is_isolated(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-a", "/proj/x")
    store.register_pipeline("pipe-b", "/proj/x")
    store.record_node_start("pipe-a", "node1")
    store.record_node_complete("pipe-a", "node1")

    assert "node1" in store.get_completed_node_ids("pipe-a")
    assert "node1" not in store.get_completed_node_ids("pipe-b")


# ---------------------------------------------------------------------------
# REQ-PIPELINE-012: per-instance state for fan-out
# ---------------------------------------------------------------------------


def test_record_fan_out_instance_persists_distinct_rows(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-fan", "/proj/x")
    items = ["us-east", "eu-west", "ap-south"]
    for index, item in enumerate(items):
        store.record_fan_out_instance("pipe-fan", "regions", index, item)

    rows = store.get_instance_rows("pipe-fan", "regions")
    assert len(rows) == 3
    assert [row["instance_index"] for row in rows] == [0, 1, 2]
    assert [row["output"] for row in rows] == items
    assert all(row["status"] == "complete" for row in rows)


def test_fan_out_instance_replaces_same_index(store: SQLiteStateStore) -> None:
    """REQ-EXTENSION-026 AC-001: re-recording the same instance index
    replaces the row instead of raising `sqlite3.IntegrityError`.

    A bounded retry whose region re-enters a fan-out node (`retry.from`)
    re-executes that node -- and re-records every one of its instance rows
    at the SAME `(pipeline_id, run_id, node_id, instance_index)` key -- on
    every attempt. `record_fan_out_instance` therefore upserts rather than
    raising, mirroring `record_node_start`'s own `INSERT OR REPLACE`; this
    table is the transient "current status" projection the merge-gate
    counters read, not the durable per-attempt audit log (`node_runs`).
    """
    store.register_pipeline("pipe-fan", "/proj/x")
    store.record_fan_out_instance("pipe-fan", "regions", 0, "a")
    store.record_fan_out_instance("pipe-fan", "regions", 0, "retried")

    rows = store.get_instance_rows("pipe-fan", "regions")
    assert len(rows) == 1
    assert rows[0]["output"] == "retried"


def test_fan_out_instances_are_scoped_per_run(store: SQLiteStateStore) -> None:
    """REQ-PIPELINE-047 AC-001: instance rows are keyed per run.

    The same fan-out node under two different runs holds independent instance
    sets — a re-trigger re-spawns its branches without colliding with the prior
    run's rows, and each run's branches are readable in isolation.
    """
    store.register_pipeline("pipe-fan", "/proj/x")
    for index, item in enumerate(["a", "b"]):
        store.record_fan_out_instance("pipe-fan", "regions", index, item, run_id="run-1")
    # A second run re-spawns the same indices without an IntegrityError because
    # run_id is part of the unique key.
    for index, item in enumerate(["c", "d", "e"]):
        store.record_fan_out_instance("pipe-fan", "regions", index, item, run_id="run-2")

    run1_rows = store.get_instance_rows("pipe-fan", "regions", run_id="run-1")
    run2_rows = store.get_instance_rows("pipe-fan", "regions", run_id="run-2")
    assert [row["output"] for row in run1_rows] == ["a", "b"]
    assert [row["output"] for row in run2_rows] == ["c", "d", "e"]
    assert store.count_completed_instances("pipe-fan", "regions", run_id="run-1") == 2
    assert store.count_completed_instances("pipe-fan", "regions", run_id="run-2") == 3
    # A run with no recorded instances counts zero — scoping is exact.
    assert store.count_instances("pipe-fan", "regions", run_id="run-3") == 0


def test_count_completed_instances_for_merge_gate(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-fan", "/proj/x")
    assert store.count_completed_instances("pipe-fan", "regions") == 0
    store.record_fan_out_instance("pipe-fan", "regions", 0, "a")
    store.record_fan_out_instance("pipe-fan", "regions", 1, "b")
    assert store.count_completed_instances("pipe-fan", "regions") == 2


def test_count_completed_instances_excludes_running_and_failed(
    store: SQLiteStateStore,
) -> None:
    store.register_pipeline("pipe-fan", "/proj/x")
    store.record_node_start("pipe-fan", "regions", instance_index=0)
    store.record_node_failure("pipe-fan", "regions", error="boom", instance_index=0)
    store.record_node_start("pipe-fan", "regions", instance_index=1)
    store.record_node_complete("pipe-fan", "regions", output="ok", instance_index=1)
    assert store.count_completed_instances("pipe-fan", "regions") == 1


def test_count_instances_includes_every_status(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-fan", "/proj/x")
    # No rows yet — count is zero.
    assert store.count_instances("pipe-fan", "regions") == 0
    store.record_node_start("pipe-fan", "regions", instance_index=0)
    store.record_node_start("pipe-fan", "regions", instance_index=1)
    store.record_node_failure("pipe-fan", "regions", error="boom", instance_index=0)
    store.record_node_complete("pipe-fan", "regions", output="ok", instance_index=1)
    store.record_fan_out_instance("pipe-fan", "regions", 2, "scope-c")
    assert store.count_instances("pipe-fan", "regions") == 3


def test_count_terminal_instances_counts_complete_and_failed_only(
    store: SQLiteStateStore,
) -> None:
    store.register_pipeline("pipe-fan", "/proj/x")
    assert store.count_terminal_instances("pipe-fan", "regions") == 0
    store.record_node_start("pipe-fan", "regions", instance_index=0)
    # running -> not terminal
    assert store.count_terminal_instances("pipe-fan", "regions") == 0
    store.record_node_complete("pipe-fan", "regions", output="ok", instance_index=0)
    store.record_node_start("pipe-fan", "regions", instance_index=1)
    store.record_node_failure("pipe-fan", "regions", error="boom", instance_index=1)
    store.record_node_start("pipe-fan", "regions", instance_index=2)
    # 1 complete + 1 failed + 1 running -> 2 terminal
    assert store.count_terminal_instances("pipe-fan", "regions") == 2
    assert store.count_instances("pipe-fan", "regions") == 3


def test_record_node_complete_targets_instance_index(store: SQLiteStateStore) -> None:
    store.register_pipeline("pipe-x", "/proj/x")
    store.record_node_start("pipe-x", "n", instance_index=0)
    store.record_node_start("pipe-x", "n", instance_index=1)
    store.record_node_complete("pipe-x", "n", output="zero", instance_index=0)

    rows = store.get_instance_rows("pipe-x", "n")
    by_index = {row["instance_index"]: row for row in rows}
    assert by_index[0]["status"] == "complete"
    assert by_index[0]["output"] == "zero"
    assert by_index[1]["status"] == "running"
    assert by_index[1]["output"] is None


def test_legacy_db_migrates_to_three_column_unique(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy.db"
    # Build the pre-REQ-PIPELINE-012 schema manually.
    with sqlite3.connect(db_path) as conn:
        conn.executescript(
            """
            CREATE TABLE engine_pipelines (
                pipeline_id        TEXT PRIMARY KEY,
                project_path       TEXT NOT NULL,
                status             TEXT NOT NULL DEFAULT 'pending',
                current_node       TEXT,
                started_at         TEXT NOT NULL,
                updated_at         TEXT NOT NULL
            );
            CREATE TABLE engine_feedback_items (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                pipeline_id TEXT NOT NULL REFERENCES engine_pipelines(pipeline_id),
                node_id     TEXT,
                message     TEXT NOT NULL,
                resolved    INTEGER NOT NULL DEFAULT 0,
                created_at  TEXT NOT NULL
            );
            CREATE TABLE engine_node_executions (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                pipeline_id  TEXT NOT NULL REFERENCES engine_pipelines(pipeline_id),
                node_id      TEXT NOT NULL,
                status       TEXT NOT NULL DEFAULT 'running',
                output       TEXT,
                session_id   TEXT,
                error        TEXT,
                started_at   TEXT NOT NULL,
                completed_at TEXT,
                UNIQUE(pipeline_id, node_id)
            );
            INSERT INTO engine_pipelines (pipeline_id, project_path, status, started_at, updated_at)
                VALUES ('legacy', '/proj/legacy', 'complete', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
            INSERT INTO engine_node_executions
                (pipeline_id, node_id, status, output, started_at, completed_at)
            VALUES
                ('legacy', 'n1', 'complete', 'pre-existing', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
            """
        )

    # Re-opening through the store triggers the migration path.
    store = SQLiteStateStore(db_path)

    rows = store.get_instance_rows("legacy", "n1")
    assert len(rows) == 1
    assert rows[0]["instance_index"] == 0
    assert rows[0]["output"] == "pre-existing"
    assert rows[0]["status"] == "complete"

    # Verify the new UNIQUE constraint allows additional instances on the same node id.
    store.record_fan_out_instance("legacy", "n1", 1, "new-instance")
    rows = store.get_instance_rows("legacy", "n1")
    assert len(rows) == 2
    assert {row["instance_index"] for row in rows} == {0, 1}


def test_legacy_db_backfills_run_id_as_pipeline_id(tmp_path: Path) -> None:
    """REQ-PIPELINE-047 AC-004: the run_id migration preserves prior rows.

    A pre-run_id schema (keyed (pipeline_id, node_id, instance_index)) is
    widened to include run_id. Existing rows are back-filled with
    run_id = pipeline_id so they survive as the first run's historical
    instances with no data loss.
    """
    db_path = tmp_path / "pre_run_id.db"
    with sqlite3.connect(db_path) as conn:
        conn.executescript(
            """
            CREATE TABLE engine_pipelines (
                pipeline_id        TEXT PRIMARY KEY,
                project_path       TEXT NOT NULL,
                status             TEXT NOT NULL DEFAULT 'pending',
                current_node       TEXT,
                started_at         TEXT NOT NULL,
                updated_at         TEXT NOT NULL
            );
            CREATE TABLE engine_node_executions (
                id             INTEGER PRIMARY KEY AUTOINCREMENT,
                pipeline_id    TEXT NOT NULL,
                node_id        TEXT NOT NULL,
                short_id       TEXT,
                instance_index INTEGER NOT NULL DEFAULT 0,
                status         TEXT NOT NULL DEFAULT 'running',
                output         TEXT,
                session_id     TEXT,
                error          TEXT,
                started_at     TEXT NOT NULL,
                completed_at   TEXT,
                UNIQUE(pipeline_id, node_id, instance_index)
            );
            INSERT INTO engine_pipelines (pipeline_id, project_path, status, started_at, updated_at)
                VALUES ('pipe-x', '/proj/x', 'complete', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
            INSERT INTO engine_node_executions
                (pipeline_id, node_id, instance_index, status, output, started_at, completed_at)
            VALUES
                ('pipe-x', 'regions', 0, 'complete', 'alpha', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'),
                ('pipe-x', 'regions', 1, 'complete', 'beta',  '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
            """
        )

    # Re-opening through the store triggers the run_id migration.
    store = SQLiteStateStore(db_path)

    # The run_id column now exists and the prior rows are back-filled with
    # run_id = pipeline_id, so they read back under that run scope.
    with sqlite3.connect(db_path) as conn:
        cols = {row[1] for row in conn.execute("PRAGMA table_info(engine_node_executions)")}
        assert "run_id" in cols
        run_ids = {
            row[0] for row in conn.execute("SELECT DISTINCT run_id FROM engine_node_executions")
        }
    assert run_ids == {"pipe-x"}

    rows = store.get_instance_rows("pipe-x", "regions", run_id="pipe-x")
    assert [row["output"] for row in rows] == ["alpha", "beta"]
    # A fresh run re-spawns branches under its own run without colliding with
    # the back-filled first-run rows.
    store.record_fan_out_instance("pipe-x", "regions", 0, "gamma", run_id="run-2")
    assert store.count_completed_instances("pipe-x", "regions", run_id="pipe-x") == 2
    assert store.count_completed_instances("pipe-x", "regions", run_id="run-2") == 1


# ---------------------------------------------------------------------------
# run_variables store round-trip (REQ-PLATFORM-013 AC-001/AC-002, co-shipped
# with REQ-PIPELINE-033 AC-010)
# ---------------------------------------------------------------------------


def test_variable_round_trip(store: SQLiteStateStore) -> None:
    store.set_variable("run-1", "nodes.consumer.input", "msg", "hello", "string")

    assert store.get_variable("run-1", "nodes.consumer.input", "msg") == "hello"


def test_get_variable_returns_none_for_missing_key(store: SQLiteStateStore) -> None:
    assert store.get_variable("run-1", "nodes.absent.input", "msg") is None


def test_variable_isolated_across_runs_and_scopes(store: SQLiteStateStore) -> None:
    store.set_variable("run-1", "nodes.n.input", "x", "value-a", "string")
    store.set_variable("run-1", "nodes.n.output", "x", "value-b", "string")
    store.set_variable("run-2", "nodes.n.input", "x", "value-a-run2", "string")

    assert store.get_variable("run-1", "nodes.n.input", "x") == "value-a"
    assert store.get_variable("run-1", "nodes.n.output", "x") == "value-b"
    assert store.get_variable("run-2", "nodes.n.input", "x") == "value-a-run2"


def test_set_variable_upserts_same_triple(store: SQLiteStateStore) -> None:
    """AC-004: write_output UPSERT idempotency depends on this."""
    store.set_variable("run-1", "nodes.n.output", "score", "0.1", "number")
    store.set_variable("run-1", "nodes.n.output", "score", "0.9", "number")

    assert store.get_variable("run-1", "nodes.n.output", "score") == "0.9"


@pytest.mark.parametrize(
    "value_type,value",
    [
        ("string", "hello"),
        ("number", "42"),
        ("boolean", "true"),
        ("enum", "approved"),
        ("object", '{"a": 1}'),
        ("list", "[1, 2, 3]"),
    ],
)
def test_variable_round_trip_per_type(store: SQLiteStateStore, value_type: str, value: str) -> None:
    """REQ-PLATFORM-013 AC-006: round-trip write/read of each supported type."""
    store.set_variable("run-1", "nodes.n.output", "k", value, value_type)

    assert store.get_variable("run-1", "nodes.n.output", "k") == value
    assert store.get_variable_type("run-1", "nodes.n.output", "k") == value_type


def test_set_variable_rejects_oversize_value(store: SQLiteStateStore) -> None:
    """REQ-PLATFORM-013 AC-005: 1 MB cap, structured error naming run/scope/key/size."""
    from artalized_pipeline.state import VariableSizeError

    oversize = "x" * (1_048_576 + 1)
    with pytest.raises(VariableSizeError) as exc_info:
        store.set_variable("run-1", "nodes.n.output", "big", oversize, "string")

    envelope = exc_info.value.envelope()
    assert envelope["code"] == "variable_value_too_large"
    assert envelope["run_id"] == "run-1"
    assert envelope["scope"] == "nodes.n.output"
    assert envelope["key"] == "big"
    assert envelope["observed_size"] == len(oversize)


def test_set_variables_writes_every_entry_under_one_scope(store: SQLiteStateStore) -> None:
    store.set_variables("run-1", "nodes.n.input", [("a", "1", "string"), ("b", "two", "string")])

    assert store.get_variable("run-1", "nodes.n.input", "a") == "1"
    assert store.get_variable("run-1", "nodes.n.input", "b") == "two"


def test_set_variables_persists_nothing_when_one_entry_is_oversize(
    store: SQLiteStateStore,
) -> None:
    """The size cap is checked for the whole batch before any row is written."""
    from artalized_pipeline.state import VariableSizeError

    oversize = "x" * (1_048_576 + 1)
    with pytest.raises(VariableSizeError) as exc_info:
        store.set_variables(
            "run-1", "nodes.n.input", [("small", "ok", "string"), ("big", oversize, "string")]
        )

    assert exc_info.value.envelope()["key"] == "big"
    assert store.get_variable("run-1", "nodes.n.input", "small") is None


def test_list_variables_returns_all_keys_under_scope(store: SQLiteStateStore) -> None:
    store.set_variable("run-1", "nodes.n.output", "a", "1", "number")
    store.set_variable("run-1", "nodes.n.output", "b", "2", "number")
    store.set_variable("run-1", "nodes.other.output", "c", "3", "number")

    result = store.list_variables("run-1", "nodes.n.output")

    assert result == {"a": "1", "b": "2"}


def test_list_variables_matches_shorter_prefix_across_scopes(
    store: SQLiteStateStore,
) -> None:
    """bug-025: REQ-PLATFORM-013 AC-002 names the parameter ``scope_prefix``,
    not ``scope`` -- a prefix shorter than a full scope enumerates every key
    across every scope it covers, the semantics a future per-branch fan-out
    consumer (REQ-PIPELINE-031) needs (e.g. ``nodes.<fanout_id>.branches.``
    collecting every inner node's output in one call)."""
    store.set_variable("run-1", "nodes.fanout.branches.0.output", "a", "1", "number")
    store.set_variable("run-1", "nodes.fanout.branches.1.output", "b", "2", "number")
    store.set_variable("run-1", "nodes.other.output", "c", "3", "number")

    result = store.list_variables("run-1", "nodes.fanout.branches.")

    assert result == {"a": "1", "b": "2"}


def test_list_variables_escapes_like_wildcards_in_prefix(
    store: SQLiteStateStore,
) -> None:
    """A scope containing a literal ``%`` or ``_`` must not be treated as a
    SQL LIKE wildcard -- the prefix match stays literal."""
    store.set_variable("run-1", "nodes.a_b.output", "x", "1", "number")
    store.set_variable("run-1", "nodes.aXb.output", "y", "2", "number")

    result = store.list_variables("run-1", "nodes.a_b.output")

    assert result == {"x": "1"}


def test_list_run_variables_returns_all_rows_for_run(store: SQLiteStateStore) -> None:
    """AC-004: the bulk-read accessor returns every scope/key row for a run so
    resume can restore the full variable scope in a single read."""
    store.set_variable("run-1", "nodes.a.output", "result", "42", "number")
    store.set_variable("run-1", "nodes.a.input", "seed", "hi", "string")
    store.set_variable("run-1", "nodes.b.output", "flag", "true", "boolean")
    store.set_variable("run-2", "nodes.a.output", "result", "99", "number")

    rows = store.list_run_variables("run-1")

    assert {(r["scope"], r["key"], r["value"], r["type"]) for r in rows} == {
        ("nodes.a.output", "result", "42", "number"),
        ("nodes.a.input", "seed", "hi", "string"),
        ("nodes.b.output", "flag", "true", "boolean"),
    }


def test_list_run_variables_empty_for_unknown_run(store: SQLiteStateStore) -> None:
    assert store.list_run_variables("no-such-run") == []


def test_list_run_variables_filters_to_supplied_scopes(store: SQLiteStateStore) -> None:
    """Resume passes the completed producers' output scopes, so the read returns
    only those rows -- input and non-completed-output scopes are never
    materialized (REVIEW-001 #2)."""
    store.set_variable("run-1", "nodes.a.output", "result", "42", "number")
    store.set_variable("run-1", "nodes.a.input", "seed", "hi", "string")
    store.set_variable("run-1", "nodes.b.output", "flag", "true", "boolean")

    rows = store.list_run_variables("run-1", {"nodes.a.output", "nodes.b.output"})

    assert {(r["scope"], r["key"], r["value"], r["type"]) for r in rows} == {
        ("nodes.a.output", "result", "42", "number"),
        ("nodes.b.output", "flag", "true", "boolean"),
    }


def test_list_run_variables_empty_scopes_returns_empty(store: SQLiteStateStore) -> None:
    """An empty completed-scope set (nothing to restore) short-circuits without
    a query rather than reading every row and filtering to none."""
    store.set_variable("run-1", "nodes.a.output", "result", "42", "number")
    assert store.list_run_variables("run-1", set()) == []


def test_clear_scope_removes_only_matching_rows(store: SQLiteStateStore) -> None:
    store.set_variable("run-1", "nodes.n.output", "a", "1", "number")
    store.set_variable("run-1", "nodes.n.input", "a", "keep", "string")

    store.clear_scope("run-1", "nodes.n.output")

    assert store.list_variables("run-1", "nodes.n.output") == {}
    assert store.get_variable("run-1", "nodes.n.input", "a") == "keep"


def test_clear_undeclared_keys_preserves_declared_keys(store: SQLiteStateStore) -> None:
    """bug-011: only keys absent from ``declared_keys`` are removed; declared
    keys survive regardless of whether their current value would validate."""
    store.set_variable("run-1", "nodes.n.output", "a", "1", "number")
    store.set_variable("run-1", "nodes.n.output", "b", "2", "number")
    store.set_variable("run-1", "nodes.n.output", "stray", "3", "number")

    store.clear_undeclared_keys("run-1", "nodes.n.output", {"a", "b"})

    assert store.list_variables("run-1", "nodes.n.output") == {"a": "1", "b": "2"}


def test_clear_undeclared_keys_only_affects_matching_scope(
    store: SQLiteStateStore,
) -> None:
    store.set_variable("run-1", "nodes.n.output", "a", "1", "number")
    store.set_variable("run-1", "nodes.n.input", "a", "keep", "string")

    store.clear_undeclared_keys("run-1", "nodes.n.output", set())

    assert store.list_variables("run-1", "nodes.n.output") == {}
    assert store.get_variable("run-1", "nodes.n.input", "a") == "keep"


def test_clear_undeclared_keys_noop_when_all_keys_declared(
    store: SQLiteStateStore,
) -> None:
    store.set_variable("run-1", "nodes.n.output", "a", "1", "number")

    store.clear_undeclared_keys("run-1", "nodes.n.output", {"a"})

    assert store.list_variables("run-1", "nodes.n.output") == {"a": "1"}


def test_run_variables_migration_from_legacy_engine_run_variables_table(
    tmp_path: Path,
) -> None:
    """REQ-PLATFORM-013 AC-003: forward-only migration, idempotent on rerun."""
    db_path = tmp_path / "state.db"

    # Simulate a pre-existing DB written by the legacy schema.
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE engine_run_variables (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            pipeline_id TEXT NOT NULL,
            run_id      TEXT NOT NULL,
            key         TEXT NOT NULL,
            value       TEXT NOT NULL,
            written_at  TEXT NOT NULL,
            UNIQUE(pipeline_id, run_id, key)
        );
        """
    )
    conn.execute(
        "INSERT INTO engine_run_variables (pipeline_id, run_id, key, value, written_at) "
        "VALUES ('pipe-1', 'run-1', 'nodes.n.input.msg', 'hello', '2026-01-01T00:00:00Z')"
    )
    conn.commit()
    conn.close()

    store = SQLiteStateStore(db_path)

    assert store.get_variable("run-1", "nodes.n.input", "msg") == "hello"

    tables = {
        row[0]
        for row in sqlite3.connect(db_path)
        .execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        .fetchall()
    }
    assert "engine_run_variables" not in tables

    # Re-opening the (already-migrated) DB is a no-op, not an error.
    store_again = SQLiteStateStore(db_path)
    assert store_again.get_variable("run-1", "nodes.n.input", "msg") == "hello"


def test_run_variables_migration_preserves_dotted_leaf_key(tmp_path: Path) -> None:
    """bug-010: a leaf param/output name containing a literal '.' must not be
    misattributed by a naive last-dot split -- ``nodes.n.output.a.b``'s leaf
    key is ``a.b``, not ``b`` (which would silently drop the ``a.`` prefix
    into the recovered scope)."""
    db_path = tmp_path / "state.db"

    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE engine_run_variables (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            pipeline_id TEXT NOT NULL,
            run_id      TEXT NOT NULL,
            key         TEXT NOT NULL,
            value       TEXT NOT NULL,
            written_at  TEXT NOT NULL,
            UNIQUE(pipeline_id, run_id, key)
        );
        """
    )
    conn.execute(
        "INSERT INTO engine_run_variables (pipeline_id, run_id, key, value, written_at) "
        "VALUES ('pipe-1', 'run-1', 'nodes.n.output.a.b', 'dotted', '2026-01-01T00:00:00Z')"
    )
    conn.commit()
    conn.close()

    store = SQLiteStateStore(db_path)

    # Correct split: scope = 'nodes.n.output', leaf key = 'a.b'.
    assert store.get_variable("run-1", "nodes.n.output", "a.b") == "dotted"
    # A naive rpartition('.') split would have misattributed this as
    # scope='nodes.n.output.a', key='b' -- assert that mis-split never happened.
    assert store.get_variable("run-1", "nodes.n.output.a", "b") is None


def test_connect_sets_busy_timeout(tmp_path: Path) -> None:
    """arch-003: a writer waiting on the WAL lock should get real headroom
    (30s) rather than the sqlite3 stdlib default (5s) before raising
    OperationalError, so real per-branch fan-out contention doesn't
    spuriously fail a write."""
    store = SQLiteStateStore(tmp_path / "state.db")

    conn = store._connect()
    try:
        busy_timeout_ms = conn.execute("PRAGMA busy_timeout").fetchone()[0]
    finally:
        conn.close()

    assert busy_timeout_ms == 30_000


def test_concurrent_variable_writes_to_distinct_keys_under_wal(tmp_path: Path) -> None:
    """REQ-PLATFORM-013 AC-006 / REQ-PIPELINE-033 AC-007: two concurrent SQLite
    writers targeting distinct (run_id, scope, key) triples both succeed under
    WAL mode, with no lock contention error and no lost write.

    Named for what it actually exercises — two DISTINCT keys — rather than
    "fan-out branches" (the previous name/docstring implied branch-output
    isolation that this test does not, and today's engine cannot, exercise;
    see the collision test below and REQ-PIPELINE-033 review finding
    arch-001)."""
    db_path = tmp_path / "state.db"
    store_a = SQLiteStateStore(db_path)
    store_b = SQLiteStateStore(db_path)
    errors: list[Exception] = []

    def _write(store: SQLiteStateStore, key: str, value: str) -> None:
        try:
            store.set_variable("run-1", "nodes.fanout.output", key, value, "string")
        except Exception as exc:  # pragma: no cover - failure path asserted below
            errors.append(exc)

    t1 = threading.Thread(target=_write, args=(store_a, "branch-0", "a"))
    t2 = threading.Thread(target=_write, args=(store_b, "branch-1", "b"))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert errors == []
    assert store_a.get_variable("run-1", "nodes.fanout.output", "branch-0") == "a"
    assert store_a.get_variable("run-1", "nodes.fanout.output", "branch-1") == "b"


def test_concurrent_variable_writes_to_identical_key_last_writer_wins(tmp_path: Path) -> None:
    """REQ-PIPELINE-033 AC-007 / review finding arch-001: two concurrent SQLite
    writers targeting the IDENTICAL (run_id, scope, key) triple — the realistic
    shape of a future fan-out branch collision, since two branches sharing an
    inner node's storage key would call ``write_output`` with the same
    schema-declared field name — never error, but only one write survives
    (``INSERT ... ON CONFLICT DO UPDATE`` is not commutative-safe: the last
    transaction to commit wins, the other's value is silently discarded).

    This documents the actual, currently-accepted behaviour honestly instead
    of the prior test suite implying branch-output isolation it did not
    verify. The `(run_id, node_id)`-only identity contract this requirement
    ships (AC-001a/AC-003/AC-004/AC-005) does not need to prevent this
    collision: no engine code path replicates a downstream node's execution
    per fan-out branch today (`test_engine.py::
    test_merge_gates_until_all_fan_out_instances_complete` asserts a
    downstream consumer runs exactly once regardless of fan-out arity), so
    the collision is not reachable in practice yet. A per-branch storage
    discriminator is scoped to REQ-PIPELINE-031 AC-002, which will define the
    actual per-branch subscope key shape when branch replication ships."""
    db_path = tmp_path / "state.db"
    store_a = SQLiteStateStore(db_path)
    store_b = SQLiteStateStore(db_path)
    errors: list[Exception] = []

    def _write(store: SQLiteStateStore, value: str) -> None:
        try:
            store.set_variable("run-1", "nodes.shared_inner.output", "result", value, "string")
        except Exception as exc:  # pragma: no cover - failure path asserted below
            errors.append(exc)

    t1 = threading.Thread(target=_write, args=(store_a, "from-branch-0"))
    t2 = threading.Thread(target=_write, args=(store_b, "from-branch-1"))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert errors == []
    survivor = store_a.get_variable("run-1", "nodes.shared_inner.output", "result")
    assert survivor in ("from-branch-0", "from-branch-1")


# ---------------------------------------------------------------------------
# TC-002: stable, content-derived incident identity
# ---------------------------------------------------------------------------


def _key_of(incident: dict) -> str:
    return incident_key(incident["run_id"], incident["node_id"], incident["failure_signature"])


def test_incident_key_is_deterministic_for_the_same_content() -> None:
    signature = normalize_failure_signature("exit 2")
    assert incident_key("run-1", "build", signature) == incident_key("run-1", "build", signature)


def test_incident_key_changes_with_each_input() -> None:
    signature = normalize_failure_signature("exit 2")
    baseline = incident_key("run-1", "build", signature)

    assert incident_key("run-2", "build", signature) != baseline
    assert incident_key("run-1", "test", signature) != baseline
    assert incident_key("run-1", "build", normalize_failure_signature("exit 3")) != baseline


def test_incident_key_cannot_be_forged_across_the_field_boundary() -> None:
    """The unit separator keeps a run id and a node id from running together.

    Without a separator that cannot occur in either part, ``("run", "1build")``
    and ``("run1", "build")`` would hash identically and two distinct incidents
    would collide onto one escalation.
    """
    signature = normalize_failure_signature("exit 2")
    assert incident_key("run", "1build", signature) != incident_key("run1", "build", signature)


def test_incident_key_of_run_level_incident_matches_the_stored_row(
    store: SQLiteStateStore,
) -> None:
    """A run-level incident hashes ``node_id`` the same before and after storage.

    The store writes ``''`` for a missing node id and reads it back as ``None``
    (bug-003); the key must be blind to that round trip or an in-memory record
    and its stored row would escalate as two incidents.
    """
    recorded = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="run aborted"
    )

    assert recorded["node_id"] is None
    assert _key_of(recorded) == incident_key(
        "run-1", "", normalize_failure_signature("run aborted")
    )


def test_incident_key_survives_a_repeated_occurrence(store: SQLiteStateStore) -> None:
    first = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="exit 2", node_id="build"
    )
    repeat = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="  exit   2 ", node_id="build"
    )

    assert repeat["created"] is False
    assert repeat["occurrence_count"] == 2
    assert _key_of(repeat) == _key_of(first)


def test_incident_key_survives_a_store_reopen(tmp_path: Path) -> None:
    """The key is content-derived, so a fresh store instance reproduces it.

    This is the property a server restart depends on: the poll loop rebuilds
    its watermark from the row numbers, but a consumer's escalation key is
    recomputed from the incident's own content and is unchanged.
    """
    db_path = tmp_path / "state.db"
    written = SQLiteStateStore(db_path).record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="exit 2", node_id="build"
    )

    reread = SQLiteStateStore(db_path).get_incident(written["id"])

    assert reread is not None
    assert _key_of(reread) == _key_of(written)


def test_stored_incident_rows_carry_the_identity_they_hash_to(
    store: SQLiteStateStore,
) -> None:
    """bug-003: the engine's own readers expose the key, not only the server.

    `artalized-engine incidents` and any direct store read go through
    `_incident_row_to_dict`, so a headless consumer sees the same identity the
    server puts on the wire instead of having to reimplement the hashing rule.
    """
    recorded = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="exit 2", node_id="build"
    )
    listed = store.list_incidents(run_id="run-1")
    fetched = store.get_incident(recorded["id"])

    expected = incident_key("run-1", "build", normalize_failure_signature("exit 2"))
    assert recorded["incident_key"] == expected
    assert [entry["incident_key"] for entry in listed] == [expected]
    assert fetched is not None
    assert fetched["incident_key"] == expected


def test_a_stored_run_level_row_carries_the_run_level_identity(
    store: SQLiteStateStore,
) -> None:
    """The ``''``/``None`` round trip is resolved before the row is hashed."""
    recorded = store.record_incident(
        run_id="run-1", pipeline_id="pipe-1", failure_reason="run aborted"
    )
    fetched = store.get_incident(recorded["id"])

    expected = incident_key("run-1", None, normalize_failure_signature("run aborted"))
    assert recorded["incident_key"] == expected
    assert fetched is not None
    assert fetched["incident_key"] == expected


class TestFanOutInstanceUpsertKeepsTheFirstStart:
    """`record_fan_out_instance` must not reset a row it re-records.

    It used `INSERT OR REPLACE`, which deletes and re-inserts, so a second
    recording of the same (node, instance) -- what a bounded retry
    re-entering a fan-out produces -- reset `started_at` to the later
    timestamp and the instance reported a zero duration. REPLACE also cleared
    `error` and `session_id` as a side effect of re-inserting; the upsert that
    replaced it has to null them deliberately, or a retried instance keeps the
    previous attempt's failure text.

    (`record_node_complete` is a scoped `UPDATE` and never had this problem --
    asserting against it would pass whatever the SQL said.)
    """

    @staticmethod
    def _row(store: SQLiteStateStore) -> dict:
        with sqlite3.connect(store._db_path) as conn:
            conn.row_factory = sqlite3.Row
            return dict(
                conn.execute(
                    "SELECT * FROM engine_node_executions "
                    " WHERE pipeline_id = 'pipe' AND run_id = 'run-1' "
                    "   AND node_id = 'fanout' AND instance_index = 1"
                ).fetchone()
            )

    def test_the_first_recordings_start_survives_a_re_record(self, store, monkeypatch):
        # Timestamps are pinned to distinct known values: the real clock can
        # put both writes in the same microsecond, which would make an
        # overwritten `started_at` indistinguishable from a preserved one.
        monkeypatch.setattr("artalized_pipeline.state._now", lambda: "2026-01-01T00:00:00+00:00")
        store.record_fan_out_instance("pipe", "fanout", 1, "first", run_id="run-1")
        assert self._row(store)["started_at"] == "2026-01-01T00:00:00+00:00"

        monkeypatch.setattr("artalized_pipeline.state._now", lambda: "2026-01-01T00:05:00+00:00")
        store.record_fan_out_instance("pipe", "fanout", 1, "second", run_id="run-1")
        row = self._row(store)

        assert row["output"] == "second"
        assert row["completed_at"] == "2026-01-01T00:05:00+00:00"
        assert row["started_at"] == "2026-01-01T00:00:00+00:00", (
            "re-recording the instance reset its start time, so its duration reads as zero"
        )

    def test_a_re_record_clears_a_previous_attempts_error_and_session(self, store):
        """REPLACE cleared both as a side effect; the upsert must do it on purpose."""
        store.record_node_start("pipe", "fanout", instance_index=1, run_id="run-1")
        store.record_node_failure(
            "pipe",
            "fanout",
            error="attempt one blew up",
            instance_index=1,
            run_id="run-1",
        )
        store.record_fan_out_instance("pipe", "fanout", 1, "recovered", run_id="run-1")
        row = self._row(store)

        assert row["status"] == "complete"
        assert row["output"] == "recovered"
        assert row["error"] is None, (
            "the completed instance still carries the previous attempt's error"
        )
        assert row["session_id"] is None
