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

"""Branch cancellation plumbing for parallel fan-out (REQ-PIPELINE-138)."""

import os
import signal
import sqlite3
import subprocess
import threading
import time
from pathlib import Path
from unittest.mock import patch

import pytest

from artalized_pipeline.branch_cancellation import (
    BranchCancellation,
    BranchCancelled,
    active_cancellation,
    branch_cancellation_scope,
    cancel_aware_sleep,
    cancel_branch,
    raise_if_cancelled,
)
from artalized_pipeline.engine import _end_cancelled_branch_node, _WatchdogRunBudget
from artalized_pipeline.identity import (
    _VALID_NODE_RUN_TRANSITIONS,
    IdentityStore,
    NodeRunStatus,
)
from artalized_pipeline.runner import _move_live_node_run_status, wait_for_review_outcome
from artalized_pipeline.state import SQLiteStateStore


@pytest.fixture
def identity(tmp_path: Path) -> IdentityStore:
    return IdentityStore(tmp_path / "state.db")


def _run(identity: IdentityStore) -> str:
    branch = identity.create_branch("pipe", "main")
    return identity.create_run("pipe", branch["id"], "api", dag_snapshot_id="snap")["id"]


class TestToken:
    def test_default_is_never_cancelled(self):
        assert active_cancellation() is None
        raise_if_cancelled()

    def test_scope_installs_token_and_raise_fires_after_cancel(self):
        token = BranchCancellation()
        with branch_cancellation_scope(token):
            assert active_cancellation() is token
            raise_if_cancelled()
            token.cancel()
            with pytest.raises(BranchCancelled):
                raise_if_cancelled()
        assert active_cancellation() is None

    def test_child_token_observes_parent_cancellation(self):
        parent = BranchCancellation()
        child = BranchCancellation(parent)
        assert not child.is_cancelled()
        parent.cancel()
        assert child.is_cancelled()

    def test_cancel_aware_sleep_wakes_on_cancel(self):
        token = BranchCancellation()
        threading.Timer(0.05, token.cancel).start()
        with branch_cancellation_scope(token):
            started = time.monotonic()
            with pytest.raises(BranchCancelled):
                cancel_aware_sleep(10.0)
        assert time.monotonic() - started < 5.0

    def test_cancel_aware_sleep_without_token_sleeps(self):
        cancel_aware_sleep(0.01)


class TestTransition:
    def test_hitl_needed_can_be_cancelled(self):
        assert NodeRunStatus.CANCELLED in _VALID_NODE_RUN_TRANSITIONS[NodeRunStatus.HITL_NEEDED]


class TestCancelBranch:
    def test_cancels_in_flight_runs_of_one_branch_and_terminates_process(self, identity, tmp_path):
        run_id = _run(identity)
        process = subprocess.Popen(["sleep", "30"], start_new_session=True)
        try:
            mine = identity.create_node_run(run_id, "fan.branches.0.nodes.work", short_id="work")[
                "id"
            ]
            gate = identity.create_node_run(run_id, "fan.branches.0.nodes.gate", short_id="gate")[
                "id"
            ]
            other = identity.create_node_run(run_id, "fan.branches.1.nodes.work", short_id="work")[
                "id"
            ]
            done = identity.create_node_run(run_id, "fan.branches.0.nodes.old", short_id="old")[
                "id"
            ]
            identity.transition_node_run(done, NodeRunStatus.COMPLETED)
            identity.transition_node_run(gate, NodeRunStatus.HITL_NEEDED)
            conn = sqlite3.connect(str(tmp_path / "state.db"))
            conn.execute("UPDATE node_runs SET pid = ? WHERE id = ?", (process.pid, mine))
            conn.commit()
            conn.close()

            token = BranchCancellation()
            cancelled = cancel_branch(token, tmp_path / "state.db", run_id, "fan.branches.0.")

            assert sorted(cancelled) == sorted([mine, gate])
            assert token.is_cancelled()
            assert identity.get_node_run(mine)["status"] == "cancelled"
            assert identity.get_node_run(gate)["status"] == "cancelled"
            assert identity.get_node_run(other)["status"] == "running"
            assert identity.get_node_run(done)["status"] == "completed"
            assert process.wait(timeout=10) == -signal.SIGTERM
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()

    def test_never_signals_own_process_group(self, identity, tmp_path):
        run_id = _run(identity)
        node_run = identity.create_node_run(run_id, "fan.branches.0.nodes.work", short_id="work")[
            "id"
        ]
        conn = sqlite3.connect(str(tmp_path / "state.db"))
        conn.execute("UPDATE node_runs SET pid = ? WHERE id = ?", (os.getpid(), node_run))
        conn.commit()
        conn.close()
        cancel_branch(BranchCancellation(), tmp_path / "state.db", run_id, "fan.branches.0.")
        # Reaching this line means the test process was not signaled.
        assert identity.get_node_run(node_run)["status"] == "cancelled"


class TestCancelBranchIsIdempotent:
    def test_a_node_run_that_finished_after_selection_does_not_stop_the_others(
        self, identity, tmp_path
    ):
        run_id = _run(identity)
        finishing = identity.create_node_run(run_id, "fan.branches.0.nodes.a", short_id="a")["id"]
        remaining = identity.create_node_run(run_id, "fan.branches.0.nodes.b", short_id="b")["id"]
        real_transition = IdentityStore.transition_node_run
        completed_once = []

        def complete_the_first_row_just_before_it_is_cancelled(self, node_run_id, *args, **kwargs):
            if node_run_id == finishing and not completed_once:
                completed_once.append(True)
                real_transition(self, node_run_id, NodeRunStatus.COMPLETED)
            return real_transition(self, node_run_id, *args, **kwargs)

        with patch.object(
            IdentityStore, "transition_node_run", complete_the_first_row_just_before_it_is_cancelled
        ):
            cancelled = cancel_branch(
                BranchCancellation(), tmp_path / "state.db", run_id, "fan.branches.0."
            )

        assert cancelled == [remaining]
        assert identity.get_node_run(finishing)["status"] == "completed"
        assert identity.get_node_run(remaining)["status"] == "cancelled"


class TestCancelBranchReachesCalledPipelines:
    def test_node_runs_are_selected_by_item_key_as_well_as_storage_key(self, identity, tmp_path):
        run_id = _run(identity)
        call_site = identity.create_node_run(
            run_id, "fan.branches.1.nodes.call", short_id="call", item_key="fan/1"
        )["id"]
        callee_node = identity.create_node_run(run_id, "leaf", short_id="leaf", item_key="fan/1")[
            "id"
        ]
        nested_callee_node = identity.create_node_run(
            run_id, "deep", short_id="deep", item_key="fan/1/inner/0"
        )["id"]
        other_branch = identity.create_node_run(run_id, "leaf", short_id="leaf", item_key="fan/10")[
            "id"
        ]

        cancelled = cancel_branch(
            BranchCancellation(), tmp_path / "state.db", run_id, "fan.branches.1.", "fan/1"
        )

        assert sorted(cancelled) == sorted([call_site, callee_node, nested_callee_node])
        assert identity.get_node_run(other_branch)["status"] == "running"


class TestCancelBranchClosesHumanItems:
    def test_pending_items_of_the_cancelled_node_runs_are_resolved(self, identity, tmp_path):
        run_id = _run(identity)
        gate = identity.create_node_run(run_id, "fan.branches.0.nodes.gate", short_id="gate")["id"]
        other = identity.create_node_run(run_id, "fan.branches.1.nodes.gate", short_id="gate")["id"]
        identity.transition_node_run(gate, NodeRunStatus.HITL_NEEDED)
        conn = sqlite3.connect(str(tmp_path / "state.db"))
        conn.execute(
            "CREATE TABLE hitl_items (id TEXT, status TEXT, response TEXT, node_run_id TEXT, "
            "updated_at TEXT)"
        )
        conn.executemany(
            "INSERT INTO hitl_items (id, status, node_run_id) VALUES (?, 'pending', ?)",
            [("mine", gate), ("theirs", other)],
        )
        conn.commit()
        conn.close()

        cancel_branch(BranchCancellation(), tmp_path / "state.db", run_id, "fan.branches.0.")

        conn = sqlite3.connect(str(tmp_path / "state.db"))
        statuses = dict(conn.execute("SELECT id, status FROM hitl_items").fetchall())
        conn.close()
        assert statuses == {"mine": "resolved", "theirs": "pending"}


class TestDialogueStatusWrites:
    def test_a_cancelled_node_run_is_not_resurrected(self, identity, tmp_path):
        run_id = _run(identity)
        node_run = identity.create_node_run(run_id, "fan.branches.0.nodes.ask", short_id="ask")[
            "id"
        ]
        identity.transition_node_run(node_run, NodeRunStatus.CANCELLED)
        conn = sqlite3.connect(str(tmp_path / "state.db"))
        _move_live_node_run_status(conn, node_run, NodeRunStatus.HITL_NEEDED)
        conn.commit()
        conn.close()

        assert identity.get_node_run(node_run)["status"] == "cancelled"

    def test_a_live_node_run_still_moves(self, identity, tmp_path):
        run_id = _run(identity)
        node_run = identity.create_node_run(run_id, "ask", short_id="ask")["id"]
        conn = sqlite3.connect(str(tmp_path / "state.db"))
        _move_live_node_run_status(conn, node_run, NodeRunStatus.HITL_NEEDED)
        conn.commit()
        conn.close()

        assert identity.get_node_run(node_run)["status"] == "hitl_needed"


class TestWatchdogBudgetAttempts:
    def test_concurrent_attempts_take_turns_so_the_cap_holds(self):
        budget = _WatchdogRunBudget()
        cap, spend_per_attempt, thread_count = 10, 6, 8
        admitted_attempts = []
        barrier = threading.Barrier(thread_count)

        def recover() -> None:
            barrier.wait()
            with budget.attempt(cap) as admitted:
                if admitted:
                    time.sleep(0.01)  # the recovery cycle runs before its spend is added
                    admitted_attempts.append(budget.add(spend_per_attempt))

        threads = [threading.Thread(target=recover) for _ in range(thread_count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        # The first attempt starts under the cap; the second still does (6 < 10); the third does not.
        assert sorted(admitted_attempts) == [6, 12]

    def test_without_a_cap_every_attempt_is_admitted(self):
        with _WatchdogRunBudget().attempt(None) as admitted:
            assert admitted


class TestObservers:
    def test_wait_for_review_outcome_raises_when_branch_cancelled(self, identity, tmp_path):
        conn = sqlite3.connect(str(tmp_path / "state.db"))
        conn.execute("CREATE TABLE IF NOT EXISTS hitl_items (id TEXT, status TEXT, response TEXT)")
        conn.commit()
        conn.close()
        token = BranchCancellation()
        threading.Timer(0.05, token.cancel).start()
        with branch_cancellation_scope(token):
            with pytest.raises(BranchCancelled):
                wait_for_review_outcome(tmp_path / "state.db", "no-such-item")

    def test_terminal_guard_records_cancelled_and_raises_only_when_cancelled(self, tmp_path):
        state = SQLiteStateStore(tmp_path / "engine.db")
        state.record_node_start("pipe", "fan.branches.0.nodes.work", short_id="work", run_id="r1")
        _end_cancelled_branch_node(state, "pipe", "fan.branches.0.nodes.work", "r1")
        token = BranchCancellation()
        token.cancel()
        with branch_cancellation_scope(token):
            with pytest.raises(BranchCancelled):
                _end_cancelled_branch_node(state, "pipe", "fan.branches.0.nodes.work", "r1")
