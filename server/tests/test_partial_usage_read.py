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

"""REQ-BUG-034 AC-002/AC-004: the server's read side shows the usage of an ended call as partial.

The ledger rows are written the way the engine writes them (`append_invocation_usage` on the
same state database the server reads), then read back through the server's own `runs.get`,
`runs.list` and `runs.usage` handlers. A run whose ledger holds a partial row shows the
partial figure, the marker and the cause, and its `usage_total` counts the row and is itself
partial; a run with no partial row reads exactly as before.
"""

import pytest

from artalized_pipeline.identity import IdentityStore, RunStatus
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

_COMPLETED_CALL = {
    "usage_input_tokens": 100,
    "usage_output_tokens": 10,
    "usage_cache_creation_tokens": 5,
    "usage_cache_read_tokens": 7,
    "usage_thinking_tokens": 0,
    "reported_cost": 0.5,
}
_ENDED_CALL = {
    "usage_input_tokens": 11,
    "usage_output_tokens": 22,
    "usage_cache_creation_tokens": 33,
    "usage_cache_read_tokens": 44,
    "usage_thinking_tokens": 0,
}


def _append_call(
    identity_store: IdentityStore,
    run_id: str,
    node_run_id: str,
    figures: dict,
    *,
    partial_cause: str | None = None,
) -> None:
    identity_store.append_invocation_usage(
        run_id=run_id,
        node_run_id=node_run_id,
        node_id="build",
        invocation_kind="agent_node",
        outcome_status="error" if partial_cause else "success",
        usage_reported=True,
        served_model="claude-sonnet-5",
        usage_partial=partial_cause is not None,
        partial_cause=partial_cause,
        **figures,
    )
    identity_store.refresh_node_run_usage_cache(node_run_id)


async def _runs_with_and_without_a_partial_row(store, project_registry, registry, tmp_path):
    """Seed run-seed-1 (one completed call, one ended by the wall clock) and a clean run."""
    workspace = tmp_path / "ws-partial-usage"
    workspace.mkdir()
    project = project_registry.register("partial-usage", str(workspace))
    pipeline = registry.register(str(workspace), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)

    identity_store = IdentityStore(store._db_path)
    _append_call(identity_store, seeded["run_id"], "nr-1", _COMPLETED_CALL)
    _append_call(identity_store, seeded["run_id"], "nr-1", _ENDED_CALL, partial_cause="wall_clock")

    clean_run = identity_store.create_run(
        pipeline.id, seeded["branch_id"], "api", dag_snapshot_id=seeded["snap_id"]
    )
    identity_store.transition_run(clean_run["id"], RunStatus.RUNNING)
    clean_node_run = identity_store.create_node_run(clean_run["id"], node_id="build")
    _append_call(identity_store, clean_run["id"], clean_node_run["id"], _COMPLETED_CALL)
    return project, seeded["run_id"], clean_run["id"]


def _total(figures: dict) -> dict:
    return {
        "input_tokens": figures["usage_input_tokens"],
        "output_tokens": figures["usage_output_tokens"],
        "cache_creation_tokens": figures["usage_cache_creation_tokens"],
        "cache_read_tokens": figures["usage_cache_read_tokens"],
        "thinking_tokens": figures["usage_thinking_tokens"],
    }


def _summed(*calls: dict) -> dict:
    keys = _total(_COMPLETED_CALL)
    return {key: sum(_total(call)[key] for call in calls) for key in keys}


def _figures(usage: dict) -> dict:
    return {key: usage[key] for key in _total(_COMPLETED_CALL)}


async def _get_run(api, project, run_id: str) -> dict:
    async with await _connect(api) as ws:
        response = await _send_recv(
            ws, {"type": "runs.get", "run_id": run_id, "project_id": project.id}
        )
    assert response["type"] == "run"
    return response["run"]


async def test_runs_get_shows_the_ended_call_in_the_node_run_and_the_total_as_partial(
    api, store, project_registry, registry, tmp_path
):
    project, partial_run_id, _clean_run_id = await _runs_with_and_without_a_partial_row(
        store, project_registry, registry, tmp_path
    )

    run = await _get_run(api, project, partial_run_id)

    node_usage = run["node_runs"][0]["usage"]
    assert _figures(node_usage) == _summed(_COMPLETED_CALL, _ENDED_CALL)
    assert node_usage["partial"] is True
    assert node_usage["partial_cause"] == "wall_clock"
    # The reported cost of a partial row stays absent: only the completed call's cost counts.
    assert node_usage["reported_cost"] == 0.5
    invocations = run["node_runs"][0]["invocations"]
    assert [entry.get("partial") for entry in invocations] == [None, True]
    assert invocations[1]["partial_cause"] == "wall_clock"
    assert invocations[1]["usage"]["reported_cost"] is None
    assert invocations[1]["usage_reported"] is True
    assert "partial" not in invocations[0]


async def test_runs_get_usage_total_counts_the_ended_call_and_is_itself_partial(
    api, store, project_registry, registry, tmp_path
):
    project, partial_run_id, _clean_run_id = await _runs_with_and_without_a_partial_row(
        store, project_registry, registry, tmp_path
    )

    run = await _get_run(api, project, partial_run_id)

    assert _figures(run["usage_total"]) == _summed(_COMPLETED_CALL, _ENDED_CALL)
    assert run["usage_total"]["partial"] is True
    assert run["usage_total"]["partial_cause"] == "wall_clock"


async def test_a_run_with_no_partial_row_reads_exactly_as_before(
    api, store, project_registry, registry, tmp_path
):
    project, _partial_run_id, clean_run_id = await _runs_with_and_without_a_partial_row(
        store, project_registry, registry, tmp_path
    )

    run = await _get_run(api, project, clean_run_id)

    node_run = run["node_runs"][0]
    for usage in (node_run["usage"], run["usage_total"]):
        assert _figures(usage) == _total(_COMPLETED_CALL)
        assert "partial" not in usage
        assert "partial_cause" not in usage
    assert all("partial" not in entry for entry in node_run["invocations"])


async def test_runs_list_carries_each_runs_usage_total_with_the_partial_marker(
    api, store, project_registry, registry, tmp_path
):
    project, partial_run_id, clean_run_id = await _runs_with_and_without_a_partial_row(
        store, project_registry, registry, tmp_path
    )
    pipeline_id = (await _get_run(api, project, partial_run_id))["pipeline_id"]

    async with await _connect(api) as ws:
        response = await _send_recv(
            ws, {"type": "runs.list", "pipeline_id": pipeline_id, "project_id": project.id}
        )

    assert response["type"] == "runs_list"
    totals = {listed["id"]: listed["usage_total"] for listed in response["runs"]}
    assert _figures(totals[partial_run_id]) == _summed(_COMPLETED_CALL, _ENDED_CALL)
    assert totals[partial_run_id]["partial"] is True
    assert totals[partial_run_id]["partial_cause"] == "wall_clock"
    assert _figures(totals[clean_run_id]) == _total(_COMPLETED_CALL)
    assert "partial" not in totals[clean_run_id]


async def test_runs_usage_returns_the_partial_invocation_with_its_marker_and_cause(
    api, store, project_registry, registry, tmp_path
):
    project, partial_run_id, _clean_run_id = await _runs_with_and_without_a_partial_row(
        store, project_registry, registry, tmp_path
    )

    async with await _connect(api) as ws:
        response = await _send_recv(
            ws, {"type": "runs.usage", "run_id": partial_run_id, "project_id": project.id}
        )

    assert response["type"] == "run_usage"
    completed, ended = response["invocations"]
    assert "partial" not in completed
    assert ended["partial"] is True
    assert ended["partial_cause"] == "wall_clock"
    assert (
        ended["input_tokens"],
        ended["output_tokens"],
        ended["cache_write_tokens"],
        ended["cache_read_tokens"],
    ) == (11, 22, 33, 44)


@pytest.mark.parametrize(
    "cause",
    ["wall_clock", "cpu", "memory", "cancel", "run_timeout", "worker_death", "engine_terminated"],
)
async def test_every_cause_reads_back_as_written(
    cause, api, store, project_registry, registry, tmp_path
):
    workspace = tmp_path / f"ws-{cause}"
    workspace.mkdir()
    project = project_registry.register(f"cause-{cause}", str(workspace))
    pipeline = registry.register(str(workspace), "pipeline.yaml")
    seeded = _seed_run_data(store._db_path, pipeline.id, project.id)
    _append_call(
        IdentityStore(store._db_path), seeded["run_id"], "nr-1", _ENDED_CALL, partial_cause=cause
    )

    run = await _get_run(api, project, seeded["run_id"])

    assert run["node_runs"][0]["usage"]["partial_cause"] == cause


def test_the_server_records_only_the_termination_causes_it_knows(run_monitor, store):
    run_monitor.record_run_termination_cause("no-such-run", "run_timeout")

    with pytest.raises(ValueError, match="termination cause"):
        run_monitor.record_run_termination_cause("no-such-run", "wall_clock")
