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

"""REQ-UI-116 AC-004: the identity store keeps each recovery attempt's final output."""

import json
import sqlite3
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.identity import (
    RECOVERY_OUTPUT_LIMIT,
    EntityNotFound,
    IdentityStore,
    RunStatus,
)


@pytest.fixture
def identity_store(tmp_path: Path) -> IdentityStore:
    return h.make_identity_store(tmp_path)


def _node_run(store: IdentityStore) -> dict:
    branch = store.get_or_create_branch("pipe-116", "main")
    run = store.create_run(
        pipeline_id="pipe-116",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    store.transition_run(run["id"], RunStatus.RUNNING)
    return store.create_node_run(run["id"], "step")


def _outputs(store: IdentityStore, node_run_id: str) -> list[dict]:
    return json.loads(store.get_node_run(node_run_id)["recovery_outputs"])


def test_a_node_run_that_ran_no_skill_recovery_has_no_recovery_outputs(
    identity_store: IdentityStore,
) -> None:
    node_run = _node_run(identity_store)
    assert identity_store.get_node_run(node_run["id"])["recovery_outputs"] is None


def test_each_attempt_is_recorded_in_attempt_order_and_a_repeat_replaces_its_entry(
    identity_store: IdentityStore,
) -> None:
    node_run = _node_run(identity_store)
    identity_store.record_node_run_recovery_output(node_run["id"], attempt=2, output="second")
    identity_store.record_node_run_recovery_output(node_run["id"], attempt=1, output="first")
    identity_store.record_node_run_recovery_output(node_run["id"], attempt=2, output="second again")
    assert _outputs(identity_store, node_run["id"]) == [
        {"attempt": 1, "output": "first"},
        {"attempt": 2, "output": "second again"},
    ]


def test_a_missing_output_records_an_empty_string_and_a_long_one_is_truncated(
    identity_store: IdentityStore,
) -> None:
    node_run = _node_run(identity_store)
    identity_store.record_node_run_recovery_output(node_run["id"], attempt=1, output=None)
    identity_store.record_node_run_recovery_output(
        node_run["id"], attempt=2, output="x" * (RECOVERY_OUTPUT_LIMIT + 50)
    )
    first, second = _outputs(identity_store, node_run["id"])
    assert first["output"] == ""
    assert second["output"].startswith("x" * RECOVERY_OUTPUT_LIMIT)
    assert second["output"].endswith("characters]")
    assert len(second["output"]) < RECOVERY_OUTPUT_LIMIT + 100


def test_recording_for_an_unknown_node_run_raises(identity_store: IdentityStore) -> None:
    with pytest.raises(EntityNotFound):
        identity_store.record_node_run_recovery_output("missing", attempt=1, output="x")


def test_the_column_is_added_to_a_database_created_before_it_existed(tmp_path: Path) -> None:
    store = h.make_identity_store(tmp_path)
    node_run = _node_run(store)
    database_path = tmp_path / "identity.db"
    with sqlite3.connect(database_path) as connection:
        connection.execute("ALTER TABLE node_runs DROP COLUMN recovery_outputs")
    reopened = IdentityStore(database_path)
    reopened.record_node_run_recovery_output(node_run["id"], attempt=1, output="kept")
    assert _outputs(reopened, node_run["id"]) == [{"attempt": 1, "output": "kept"}]
