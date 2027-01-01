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

"""One chain-membership rule and one cap policy (REQ-PIPELINE-134, arch-003 and arch-004).

The rule 'a parent belongs to the chain when it is the same pipeline and the child
is a continuation or shares its trigger source' is asked by the forward walk, the
`runs.get` attempt chain, the kept session stores and the audit's prior attempts;
the concurrency cap of a continuation is the one a trigger applies.
"""

import sqlite3
from pathlib import Path

import pytest

from artalized_pipeline.run_chain import continues_chain, earlier_attempts
from artalized_server.kept_session_stores import chain_run_ids
from artalized_server.run_audit import prior_attempts
from artalized_server.run_monitor import RunMonitorStore


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "state.db"


@pytest.fixture
def store(db_path: Path) -> RunMonitorStore:
    return RunMonitorStore(db_path)


def _run(store: RunMonitorStore, branch: dict, *, trigger_source="api", **fields) -> dict:
    return store.create_run(
        pipeline_id=branch["pipeline_id"],
        branch_id=branch["id"],
        trigger_source=trigger_source,
        dag_snapshot_id="snapshot",
        **fields,
    )


def _failed(store: RunMonitorStore, run: dict) -> dict:
    store.transition_run(run["id"], "running")
    store.transition_run(run["id"], "failed", failure_reason="boom")
    return run


class TestMembershipPredicate:
    def test_a_continuation_continues_its_parent_whatever_the_trigger_source(self):
        parent = {"pipeline_id": "p", "trigger_source": "api"}
        child = {"pipeline_id": "p", "trigger_source": "cli", "continuation_of": "x"}

        assert continues_chain(parent, child)

    def test_a_run_started_by_another_trigger_source_is_not_a_later_attempt(self):
        parent = {"pipeline_id": "p", "trigger_source": "api"}
        child = {"pipeline_id": "p", "trigger_source": "watch"}

        assert not continues_chain(parent, child)

    def test_another_pipeline_is_never_part_of_the_chain(self):
        parent = {"pipeline_id": "p", "trigger_source": "api"}
        child = {"pipeline_id": "q", "trigger_source": "api", "continuation_of": "x"}

        assert not continues_chain(parent, child)

    def test_a_row_and_a_dict_answer_the_same_way(self, store: RunMonitorStore, db_path: Path):
        branch = store.get_or_create_branch("pipe", "main")
        parent = _failed(store, _run(store, branch))
        child = _run(
            store, branch, trigger_source="cli", parent_run_id=parent["id"], is_continuation=True
        )
        connection = sqlite3.connect(db_path)
        connection.row_factory = sqlite3.Row
        parent_row = connection.execute(
            "SELECT * FROM runs WHERE id = ?", (parent["id"],)
        ).fetchone()
        child_row = connection.execute("SELECT * FROM runs WHERE id = ?", (child["id"],)).fetchone()
        connection.close()

        assert continues_chain(parent_row, child_row)
        assert continues_chain(store.get_run_raw(parent["id"]), store.get_run_raw(child["id"]))


class TestEveryWalkAgrees:
    def _lineage(self, store: RunMonitorStore) -> dict[str, dict]:
        """first (api) <- retry (api) <- continuation (cli) <- watch-started (watch)."""
        branch = store.get_or_create_branch("pipe", "main")
        first = _failed(store, _run(store, branch))
        retry = _failed(store, _run(store, branch, parent_run_id=first["id"]))
        continuation = _failed(
            store,
            _run(
                store, branch, trigger_source="cli", parent_run_id=retry["id"], is_continuation=True
            ),
        )
        watch = _run(store, branch, trigger_source="watch", parent_run_id=continuation["id"])
        return {"first": first, "retry": retry, "continuation": continuation, "watch": watch}

    def test_the_kept_stores_the_attempt_chain_and_the_audit_name_the_same_attempts(
        self, store: RunMonitorStore, db_path: Path
    ):
        runs = self._lineage(store)
        tail = runs["continuation"]["id"]
        oldest_first = [runs["first"]["id"], runs["retry"]["id"]]
        connection = sqlite3.connect(db_path)
        connection.row_factory = sqlite3.Row
        tail_row = connection.execute("SELECT * FROM runs WHERE id = ?", (tail,)).fetchone()

        kept = chain_run_ids(tail, store.get_run_raw)
        audit = [row["id"] for row in prior_attempts(connection, tail)]
        shown = [entry["run_id"] for entry in RunMonitorStore._attempt_chain(connection, tail_row)]
        connection.close()

        assert kept == [tail, *reversed(oldest_first)]
        assert audit == oldest_first
        assert shown == oldest_first

    def test_a_run_a_watch_started_is_not_an_earlier_attempt_of_the_audited_run(
        self, store: RunMonitorStore, db_path: Path
    ):
        runs = self._lineage(store)
        connection = sqlite3.connect(db_path)
        connection.row_factory = sqlite3.Row

        prior = prior_attempts(connection, runs["watch"]["id"])
        connection.close()

        assert prior == []

    def test_earlier_attempts_stops_at_a_missing_parent(self):
        run = {"id": "b", "parent_run_id": "gone", "pipeline_id": "p", "trigger_source": "api"}

        assert earlier_attempts(run, lambda run_id: None) == []


def test_a_continuation_keeps_the_spend_cap_and_drops_a_historic_audit_option(
    store: RunMonitorStore, db_path: Path
) -> None:
    source = _failed(store, _run(store, store.get_or_create_branch("pipe", "main")))
    with sqlite3.connect(db_path) as connection:
        connection.execute(
            "UPDATE runs SET spend_cap_tokens = 700, audit_option = ? WHERE id = ?",
            ('{"scopes": ["intent"], "agent_sample": 3}', source["id"]),
        )

    outcome = store.create_continuation(source["id"], rerun=[], workspace_acceptance=None)

    with sqlite3.connect(db_path) as connection:
        carried = connection.execute(
            "SELECT spend_cap_tokens, audit_option FROM runs WHERE id = ?",
            (outcome["continuation"],),
        ).fetchone()
    assert carried == (700, None)


class TestContinuationCapPolicy:
    def _capped_branch(self, store: RunMonitorStore, on_cap: str) -> dict:
        return store.get_or_create_branch("pipe", "main", 1, on_cap)

    def test_cancel_oldest_cancels_through_the_guarded_terminal_write_and_prunes(
        self, store: RunMonitorStore, monkeypatch
    ):
        branch = self._capped_branch(store, "cancel_oldest")
        source = _failed(store, _run(store, branch))
        occupant = _run(store, branch, trigger_source="cli")
        store.transition_run(occupant["id"], "running")
        pruned: list[bool] = []
        monkeypatch.setattr(store, "prune_history_to_cap", lambda: pruned.append(True))

        outcome = store.create_continuation(source["id"], rerun=[], workspace_acceptance=None)

        assert outcome["outcome"] == "created"
        cancelled = store.get_run_raw(occupant["id"])
        assert cancelled["status"] == "cancelled"
        assert cancelled["end_timestamp"] is not None
        assert pruned == [True]

    def test_drop_refuses_when_the_branch_is_full(self, store: RunMonitorStore):
        branch = self._capped_branch(store, "drop")
        source = _failed(store, _run(store, branch))
        occupant = _run(store, branch, trigger_source="cli")
        store.transition_run(occupant["id"], "running")

        outcome = store.create_continuation(source["id"], rerun=[], workspace_acceptance=None)

        assert outcome["outcome"] == "concurrency_cap_reached"
        assert store.get_run_raw(occupant["id"])["status"] == "running"
