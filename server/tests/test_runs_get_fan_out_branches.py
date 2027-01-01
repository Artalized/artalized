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

# ruff: noqa: F811

"""REQ-BUG-035 AC-003: `runs.get` reports the branch statuses of a fan-out."""

import sqlite3

import pytest

from artalized_pipeline.run_continuation import FAN_OUT_DEFINITION_HASH_KEY
from artalized_pipeline.state import SQLiteStateStore as EngineStateStore
from artalized_server.fan_out_branches import project_fan_out_branches
from tests.test_api import (  # noqa: F401  (fixtures are consumed by name)
    _connect,
    _seed_run_data,
    _send_recv,
    api,
    deployer,
    project_registry,
    registry,
    run_monitor,
    runner,
    session_store,
    store,
    verifier,
)

_ITEMS = ["a", "b", "c"]


def _row(index: int, status: str) -> dict:
    return {
        "node_id": "regions",
        "short_id": None,
        "run_id": "run-seed-1",
        "instance_index": index,
        "output": _ITEMS[index],
        "status": status,
    }


def test_live_run_reports_pending_and_running_as_recorded():
    rows = [_row(0, "complete"), _row(1, "running"), _row(2, "pending")]
    statuses = [b["status"] for b in project_fan_out_branches(rows, "running")]
    assert statuses == ["complete", "running", "pending"]


def test_cancelled_run_reads_running_as_cancelled_and_pending_as_not_started():
    rows = [_row(0, "complete"), _row(1, "running"), _row(2, "pending")]
    statuses = [b["status"] for b in project_fan_out_branches(rows, "cancelled")]
    assert statuses == ["complete", "cancelled", "not_started"]


def test_failed_run_reads_a_stranded_running_branch_as_failed():
    rows = [_row(0, "complete"), _row(1, "running"), _row(2, "pending")]
    statuses = [b["status"] for b in project_fan_out_branches(rows, "failed")]
    assert statuses == ["complete", "failed", "not_started"]


def test_branch_entry_carries_scope_index_and_item():
    [branch] = project_fan_out_branches([_row(1, "pending")], "running")
    assert branch == {
        "node_id": "regions",
        "short_id": None,
        "variable_scope": "run-seed-1",
        "index": 1,
        "item": "b",
        "status": "pending",
    }


@pytest.mark.parametrize("status", ["complete", "failed", "not_started", "cancelled"])
def test_a_settled_branch_keeps_its_recorded_status(status):
    [branch] = project_fan_out_branches([_row(0, status)], "failed")
    assert branch["status"] == status


def _record_sequential_fan_out(store, pipeline_id: str, statuses: list[str]) -> None:
    """Write a sequential fan-out's branch rows the way the engine does."""
    engine_state = EngineStateStore(store._db_path)
    engine_state.register_pipeline(pipeline_id, "/proj/x")
    engine_state.set_variable(
        "run-seed-1",
        "nodes.regions.definition",
        FAN_OUT_DEFINITION_HASH_KEY,
        "hash",
        "string",
    )
    engine_state.record_fan_out_branches_pending(
        pipeline_id, "regions", _ITEMS, run_id="run-seed-1"
    )
    for index, status in enumerate(statuses):
        if status != "pending":
            engine_state.set_fan_out_branch_status(
                pipeline_id, "regions", index, status, run_id="run-seed-1"
            )


async def _runs_get(api, project_id: str) -> dict:
    async with await _connect(api) as ws:
        resp = await _send_recv(
            ws, {"type": "runs.get", "run_id": "run-seed-1", "project_id": project_id}
        )
    assert resp["type"] == "run", resp
    return resp["run"]


async def _seeded(store, project_registry, registry, tmp_path):
    workspace = tmp_path / "ws-branches"
    workspace.mkdir()
    project = project_registry.register("branches-proj", str(workspace))
    pipeline = registry.register(str(workspace), "pipeline.yaml")
    _seed_run_data(store._db_path, pipeline.id, project.id)
    return project, pipeline


async def test_running_run_shows_unstarted_branches_as_pending(
    api, store, project_registry, registry, tmp_path
):
    project, pipeline = await _seeded(store, project_registry, registry, tmp_path)
    _record_sequential_fan_out(store, pipeline.id, ["complete", "running", "pending"])

    run = await _runs_get(api, project.id)

    assert [(b["index"], b["item"], b["status"]) for b in run["fan_out_branches"]] == [
        (0, "a", "complete"),
        (1, "b", "running"),
        (2, "c", "pending"),
    ]


async def test_cancelled_run_shows_the_running_branch_cancelled_and_the_rest_not_started(
    api, store, project_registry, registry, tmp_path
):
    project, pipeline = await _seeded(store, project_registry, registry, tmp_path)
    _record_sequential_fan_out(store, pipeline.id, ["complete", "running", "pending"])
    connection = sqlite3.connect(store._db_path)
    connection.execute("UPDATE runs SET status = 'cancelled' WHERE id = 'run-seed-1'")
    connection.commit()
    connection.close()

    run = await _runs_get(api, project.id)

    assert [b["status"] for b in run["fan_out_branches"]] == [
        "complete",
        "cancelled",
        "not_started",
    ]


async def test_run_without_a_fan_out_returns_an_empty_list(
    api, store, project_registry, registry, tmp_path
):
    project, _pipeline = await _seeded(store, project_registry, registry, tmp_path)

    run = await _runs_get(api, project.id)

    assert run["fan_out_branches"] == []
