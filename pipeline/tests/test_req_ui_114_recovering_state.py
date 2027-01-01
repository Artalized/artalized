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

"""REQ-UI-114: a node under Agent Watchdog recovery reads `recovering`.

The engine half of the contract: the `recovering` node-run status, its D5
transitions, the persisted recovery counter, the schema migration that admits
it on an existing database, and the engine publishing it from the recovery
loop -- before each cycle, and never as a second terminal write.
"""

import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

import tests._helpers as h
from artalized_pipeline import engine
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import (
    _VALID_NODE_RUN_TRANSITIONS,
    IdentityStore,
    InvalidStateTransition,
    NodeRunStatus,
    RunStatus,
)
from artalized_pipeline.models import WatchdogConfig
from artalized_pipeline.runner import NodeExecutionError

_RECOVERY_SUFFIX = "__agent_watchdog_recovery"


# ---------------------------------------------------------------------------
# Identity store: status, transitions, recovery counter
# ---------------------------------------------------------------------------


@pytest.fixture
def identity_store(tmp_path: Path) -> IdentityStore:
    return h.make_identity_store(tmp_path)


def _running_node_run(store: IdentityStore, node_id: str = "step") -> dict:
    branch = store.get_or_create_branch("pipe-114", "main")
    run = store.create_run(
        pipeline_id="pipe-114",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    store.transition_run(run["id"], RunStatus.RUNNING)
    return store.create_node_run(run["id"], node_id)


def _row(store: IdentityStore, node_run_id: str) -> dict:
    return store.get_node_run(node_run_id)


def test_recovering_is_entered_from_running_and_leaves_only_for_a_terminal_state() -> None:
    assert NodeRunStatus.RECOVERING in _VALID_NODE_RUN_TRANSITIONS[NodeRunStatus.RUNNING]
    assert _VALID_NODE_RUN_TRANSITIONS[NodeRunStatus.RECOVERING] == frozenset(
        {NodeRunStatus.COMPLETED, NodeRunStatus.FAILED, NodeRunStatus.CANCELLED}
    )
    for source in (NodeRunStatus.HITL_NEEDED, NodeRunStatus.PAUSED):
        assert NodeRunStatus.RECOVERING not in _VALID_NODE_RUN_TRANSITIONS[source]


@pytest.mark.parametrize(
    "target", [NodeRunStatus.RUNNING, NodeRunStatus.PAUSED, NodeRunStatus.HITL_NEEDED]
)
def test_recovering_node_cannot_resume_pause_or_wait(
    identity_store: IdentityStore, target: NodeRunStatus
) -> None:
    node_run = _running_node_run(identity_store)
    identity_store.record_node_run_recovery(
        node_run["id"], attempt=1, max_attempts=1, binding="skill"
    )
    with pytest.raises(InvalidStateTransition):
        identity_store.transition_node_run(node_run["id"], target)


def test_record_recovery_moves_running_to_recovering_with_counter_and_reason(
    identity_store: IdentityStore,
) -> None:
    node_run = _running_node_run(identity_store)
    identity_store.record_node_run_recovery(
        node_run["id"],
        attempt=1,
        max_attempts=2,
        binding="skill",
        failure_reason="step failed: token=sk-abcdefghijklmnopqrstuvwxyz0123456789",
    )
    row = _row(identity_store, node_run["id"])
    assert row["status"] == "recovering"
    assert (row["recovery_attempt"], row["recovery_max_attempts"]) == (1, 2)
    assert row["recovery_binding"] == "skill"
    assert row["failure_reason"].startswith("step failed")
    assert "sk-abcdefghijklmnopqrstuvwxyz0123456789" not in row["failure_reason"]
    assert row["end_timestamp"] is None


def test_later_attempt_updates_only_the_counter(identity_store: IdentityStore) -> None:
    node_run = _running_node_run(identity_store)
    identity_store.record_node_run_recovery(
        node_run["id"], attempt=1, max_attempts=2, binding="skill", failure_reason="first"
    )
    identity_store.record_node_run_recovery(
        node_run["id"], attempt=2, max_attempts=2, binding="skill", failure_reason="second"
    )
    row = _row(identity_store, node_run["id"])
    assert row["status"] == "recovering"
    assert row["recovery_attempt"] == 2
    assert row["failure_reason"] == "first"


def test_recovered_node_completes_once_and_reads_like_any_completed_node(
    identity_store: IdentityStore,
) -> None:
    node_run = _running_node_run(identity_store)
    identity_store.record_node_run_recovery(
        node_run["id"], attempt=1, max_attempts=1, binding="skill", failure_reason="boom"
    )
    identity_store.transition_node_run(node_run["id"], NodeRunStatus.COMPLETED, output="ok")
    row = _row(identity_store, node_run["id"])
    assert row["status"] == "completed"
    assert row["failure_reason"] is None
    assert row["end_timestamp"] is not None
    with pytest.raises(InvalidStateTransition):
        identity_store.transition_node_run(node_run["id"], NodeRunStatus.COMPLETED)


def test_unrecovered_node_fails_with_its_original_reason(identity_store: IdentityStore) -> None:
    node_run = _running_node_run(identity_store)
    identity_store.record_node_run_recovery(
        node_run["id"], attempt=1, max_attempts=1, binding="pipeline", failure_reason="boom"
    )
    identity_store.transition_node_run(node_run["id"], NodeRunStatus.FAILED, failure_reason="boom")
    row = _row(identity_store, node_run["id"])
    assert row["status"] == "failed"
    assert row["failure_reason"] == "boom"
    assert row["recovery_binding"] == "pipeline"


def test_record_recovery_on_a_terminal_node_run_is_rejected(
    identity_store: IdentityStore,
) -> None:
    node_run = _running_node_run(identity_store)
    identity_store.transition_node_run(node_run["id"], NodeRunStatus.COMPLETED)
    with pytest.raises(InvalidStateTransition):
        identity_store.record_node_run_recovery(
            node_run["id"], attempt=1, max_attempts=1, binding="skill"
        )


@pytest.mark.parametrize(
    ("attempt", "max_attempts", "binding"),
    [(1, 1, "agent"), (0, 1, "skill"), (3, 2, "skill"), (1, 0, "skill")],
)
def test_record_recovery_rejects_a_malformed_counter_or_binding(
    identity_store: IdentityStore, attempt: int, max_attempts: int, binding: str
) -> None:
    node_run = _running_node_run(identity_store)
    with pytest.raises(ValueError):
        identity_store.record_node_run_recovery(
            node_run["id"], attempt=attempt, max_attempts=max_attempts, binding=binding
        )
    assert _row(identity_store, node_run["id"])["status"] == "running"


# ---------------------------------------------------------------------------
# Migration: a database created before `recovering` existed
# ---------------------------------------------------------------------------


def test_migration_admits_recovering_and_keeps_every_column_and_row(tmp_path: Path) -> None:
    db_path = tmp_path / "identity.db"
    # Open once to get the full current schema, then rebuild node_runs with
    # the pre-REQ-UI-114 CHECK and without the recovery columns.
    IdentityStore(db_path)
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    legacy_columns = [
        row["name"]
        for row in conn.execute("PRAGMA table_info(node_runs)")
        if not row["name"].startswith("recovery_")
    ]
    table_sql = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='node_runs'"
    ).fetchone()[0]
    legacy_sql = (
        table_sql.replace(", 'recovering', 'waiting_for_batch')", ")")
        .replace(",\n        recovery_attempt            INTEGER", "")
        .replace(",\n        recovery_max_attempts       INTEGER", "")
        .replace(",\n        recovery_binding            TEXT", "")
        .replace(",\n        recovery_outputs            TEXT", "")
    )
    assert "recovery" not in legacy_sql
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute("DROP TABLE node_runs")
    conn.execute(legacy_sql)
    conn.execute("CREATE INDEX idx_node_runs_run ON node_runs (run_id)")
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp, "
        "served_model, node_identity) "
        "VALUES ('nr-1', 'run-1', 'step', 'completed', '2026-01-01T00:00:00Z', "
        "'model-x', 'pack:pipe/step')"
    )
    conn.commit()
    conn.close()

    IdentityStore(db_path)

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    columns = [row["name"] for row in conn.execute("PRAGMA table_info(node_runs)")]
    assert set(legacy_columns) <= set(columns)
    assert {"recovery_attempt", "recovery_max_attempts", "recovery_binding"} <= set(columns)
    rows = conn.execute("SELECT * FROM node_runs").fetchall()
    assert len(rows) == 1
    assert rows[0]["served_model"] == "model-x"
    assert rows[0]["node_identity"] == "pack:pipe/step"
    indexes = {
        row["name"] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")
    }
    assert "idx_node_runs_run" in indexes
    conn.execute("PRAGMA foreign_keys = OFF")
    conn.execute(
        "INSERT INTO node_runs (id, run_id, node_id, status, start_timestamp) "
        "VALUES ('nr-2', 'run-1', 'step', 'recovering', '2026-01-01T00:00:00Z')"
    )
    conn.close()


def test_migration_is_a_no_op_on_a_current_database(tmp_path: Path) -> None:
    db_path = tmp_path / "identity.db"
    store = IdentityStore(db_path)
    node_run = _running_node_run(store)
    IdentityStore(db_path)
    assert IdentityStore(db_path).get_node_run(node_run["id"])["status"] == "running"


# ---------------------------------------------------------------------------
# Engine: publication from the Agent Watchdog loop
# ---------------------------------------------------------------------------


def _signal_confidence(tmp_path: Path, run_id: str, recovery_node_id: str, score: float) -> None:
    confidence_dir = tmp_path / ".artalized" / "runs" / run_id / "confidence"
    confidence_dir.mkdir(parents=True, exist_ok=True)
    (confidence_dir / f"{recovery_node_id}.json").write_text(
        json.dumps({"node_id": recovery_node_id, "score": score, "reasoning": "ok"})
    )


def _run_with_watchdog(
    tmp_path: Path, pipeline_id: str, watchdog: dict, recover: bool
) -> tuple[list[dict], dict]:
    """Run a one-node failing pipeline; snapshot its node run in each recovery cycle."""
    h.write_contract(tmp_path, "recovery-skill")
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline({"step": {"type": "script", "script": "exit 1"}}, watchdog=watchdog),
    )
    store = h.make_store(tmp_path)
    h.register(store, pipeline_id)
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    recovery_node_id = f"step{_RECOVERY_SUFFIX}"
    snapshots: list[dict] = []

    def side_effect(node, *args, **kwargs):
        if node.id.startswith(recovery_node_id):
            step_run = next(
                nr for nr in identity_store.list_node_runs(run["id"]) if nr["node_id"] == "step"
            )
            snapshots.append(dict(step_run))
            if recover:
                _signal_confidence(tmp_path, run["id"], node.id, 0.9)
            return ("repaired output", None)
        raise NodeExecutionError("step failed")

    with patch("artalized_pipeline.engine.execute_node", side_effect=side_effect):
        try:
            run_pipeline(
                pipeline_id,
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )
        except Exception:
            if recover:
                raise
    final = next(nr for nr in identity_store.list_node_runs(run["id"]) if nr["node_id"] == "step")
    return snapshots, final


def test_recovered_node_reads_recovering_during_the_cycle_then_completes(tmp_path: Path) -> None:
    snapshots, final = _run_with_watchdog(
        tmp_path, "pipe-114-recovered", {"skill": "recovery-skill"}, recover=True
    )
    assert len(snapshots) == 1
    assert snapshots[0]["status"] == "recovering"
    assert (snapshots[0]["recovery_attempt"], snapshots[0]["recovery_max_attempts"]) == (1, 1)
    assert snapshots[0]["recovery_binding"] == "skill"
    assert "step failed" in snapshots[0]["failure_reason"]
    assert final["status"] == "completed"
    assert json.loads(final["output_detail"])["recovered_by_watchdog"] is True
    assert final["failure_reason"] is None


def test_unrecoverable_node_counts_every_attempt_then_fails(tmp_path: Path) -> None:
    snapshots, final = _run_with_watchdog(
        tmp_path,
        "pipe-114-unrecoverable",
        {"skill": "recovery-skill", "max_attempts": 2},
        recover=False,
    )
    assert [snapshot["status"] for snapshot in snapshots] == ["recovering", "recovering"]
    assert [snapshot["recovery_attempt"] for snapshot in snapshots] == [1, 2]
    assert {snapshot["recovery_max_attempts"] for snapshot in snapshots} == {2}
    assert final["status"] == "failed"
    assert "step failed" in final["failure_reason"]


def _recovery_ctx(identity_store: IdentityStore, watchdog: WatchdogConfig) -> SimpleNamespace:
    return SimpleNamespace(
        config=SimpleNamespace(watchdog=watchdog),
        identity_store=identity_store,
        run_budget=engine._WatchdogRunBudget(),
    )


def test_pipeline_binding_is_recorded_as_pipeline(identity_store: IdentityStore) -> None:
    node_run = _running_node_run(identity_store)
    seen: list[dict] = []

    def fake_cycle(ctx, **kwargs):
        seen.append(identity_store.get_node_run(node_run["id"]))
        return engine._WatchdogRecoveryOutcome(recovered=False)

    watchdog = WatchdogConfig(pipeline="ops:node-repair", max_attempts=1)
    with patch.object(engine, "_run_one_watchdog_recovery_cycle", side_effect=fake_cycle):
        engine._attempt_agent_watchdog_recovery(
            _recovery_ctx(identity_store, watchdog),
            storage_key="step",
            node_type="script",
            failure_reason="boom",
            output_detail=None,
            failed_node_run_id=node_run["id"],
        )
    assert seen[0]["status"] == "recovering"
    assert seen[0]["recovery_binding"] == "pipeline"


def test_budget_cap_before_the_first_attempt_never_enters_recovering(
    identity_store: IdentityStore,
) -> None:
    node_run = _running_node_run(identity_store)
    watchdog = WatchdogConfig(skill="recovery-skill", max_attempts=2, max_budget=10)
    ctx = _recovery_ctx(identity_store, watchdog)
    ctx.run_budget.add(10)
    with patch.object(engine, "_run_one_watchdog_recovery_cycle") as cycle:
        outcome = engine._attempt_agent_watchdog_recovery(
            ctx,
            storage_key="step",
            node_type="script",
            failure_reason="boom",
            output_detail=None,
            failed_node_run_id=node_run["id"],
        )
    cycle.assert_not_called()
    assert outcome.attempts_made == 0
    assert identity_store.get_node_run(node_run["id"])["status"] == "running"
