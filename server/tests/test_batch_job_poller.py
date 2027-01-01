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

"""The batch job poller resumes waiting runs once their jobs end (REQ-PIPELINE-131 AC-003, AC-008).

The batch API is stubbed at the `build_client` seam over an `httpx2.MockTransport`, and each
test drives `tick()` directly instead of sleeping.
"""

import asyncio

import pytest

from artalized_server.batch_poller import BatchJobPoller
from artalized_server.run_monitor import RunMonitorStore
from tests.batch_api_stub import batch_api_fixture, seed_batch_job  # noqa: F401


class _RecordingRunner:
    """Stands in for `PipelineRunner`: records the runs the poller respawns."""

    def __init__(self) -> None:
        self.runs: list[str] = []

    async def run(self, pipeline_id: str, *, run_id: str, **kwargs) -> None:
        self.runs.append(run_id)


@pytest.fixture
def writer(tmp_path):
    return RunMonitorStore(tmp_path / "state.db")


@pytest.fixture
def runner():
    return _RecordingRunner()


@pytest.fixture
def poller(writer, runner):
    return BatchJobPoller(writer, runner, control_kwargs=lambda run: {}, interval_seconds=0.01)


def _lane(writer, *, cap: int = 1, on_cap_reached: str = "queue") -> str:
    return writer.get_or_create_branch(
        "pipe-A", "main", max_concurrent_runs=cap, on_cap_reached=on_cap_reached
    )["id"]


def _run(writer, branch_id: str, status: str) -> str:
    snapshot_id = writer.save_dag_snapshot("pipe-A", [], [])
    run = writer.create_run("pipe-A", branch_id, "api", snapshot_id)
    writer.transition_run(run["id"], status)
    return run["id"]


async def _settle() -> None:
    await asyncio.sleep(0)
    await asyncio.sleep(0)


async def test_an_ended_job_resumes_the_run_and_a_retrieve_error_is_retried(
    writer, runner, poller, batch_api
):
    run_id = _run(writer, _lane(writer), "waiting")
    seed_batch_job(writer, run_id, "msgbatch_1")
    batch_api.status_by_batch["msgbatch_1"] = "ended"
    batch_api.failing_retrievals = 1

    await poller.tick()
    await _settle()

    assert writer.get_run_raw(run_id)["status"] == "waiting"
    assert runner.runs == []

    await poller.tick()
    await _settle()

    assert batch_api.retrieved == ["msgbatch_1", "msgbatch_1"]
    assert writer.get_run_raw(run_id)["status"] == "running"
    assert runner.runs == [run_id]


async def test_a_run_whose_job_is_still_open_stays_waiting(writer, runner, poller, batch_api):
    run_id = _run(writer, _lane(writer), "waiting")
    seed_batch_job(writer, run_id, "msgbatch_1")

    await poller.tick()
    await _settle()

    assert writer.get_run_raw(run_id)["status"] == "waiting"
    assert runner.runs == []


@pytest.mark.parametrize("on_cap_reached", ["queue", "drop", "cancel_oldest"])
async def test_a_ready_run_at_a_full_lane_waits_cancels_nothing_and_resumes_first(
    writer, runner, poller, batch_api, on_cap_reached
):
    branch_id = _lane(writer, cap=1, on_cap_reached=on_cap_reached)
    holder_id = _run(writer, branch_id, "running")
    waiting_id = _run(writer, branch_id, "waiting")
    seed_batch_job(writer, waiting_id, "msgbatch_1")
    batch_api.status_by_batch["msgbatch_1"] = "ended"

    await poller.tick()
    await _settle()

    assert writer.get_run_raw(waiting_id)["status"] == "waiting"
    assert writer.get_run_raw(holder_id)["status"] == "running"
    assert runner.runs == []

    writer.transition_run(holder_id, "completed")
    assert writer.lane_has_free_slot(waiting_id) is True

    await poller.tick()
    await _settle()

    assert writer.get_run_raw(waiting_id)["status"] == "running"
    assert runner.runs == [waiting_id]


@pytest.mark.parametrize(
    ("on_cap_reached", "second_trigger_admitted"), [("drop", False), ("cancel_oldest", True)]
)
async def test_a_ready_run_holds_its_slot_and_is_never_the_cancel_oldest_victim(
    writer, tmp_path, on_cap_reached, second_trigger_admitted
):
    (tmp_path / "p.yaml").write_text(
        "pipeline:\n  id: p\n  nodes:\n    start:\n      type: start\n"
        f"      max_concurrent_runs: 1\n      on_cap_reached: {on_cap_reached}\n"
    )

    def trigger() -> str | None:
        return writer.activate_for_trigger(
            pipeline_id="pipe-A",
            workspace_path=str(tmp_path),
            pipeline_config="p.yaml",
            trigger_source="api",
        )

    first_run_id = trigger()
    writer.transition_run(first_run_id, "waiting")
    seed_batch_job(writer, first_run_id, "msgbatch_1", status="ended")

    second_run_id = trigger()

    assert (second_run_id is not None) is second_trigger_admitted
    assert writer.get_run_raw(first_run_id)["status"] == "waiting"


async def test_the_oldest_ready_run_takes_the_one_free_slot_first(
    writer, runner, poller, batch_api
):
    branch_id = _lane(writer, cap=1)
    older_id = _run(writer, branch_id, "waiting")
    newer_id = _run(writer, branch_id, "waiting")
    for run_id, batch_id in ((older_id, "msgbatch_old"), (newer_id, "msgbatch_new")):
        seed_batch_job(writer, run_id, batch_id)
        batch_api.status_by_batch[batch_id] = "ended"

    await poller.tick()
    await _settle()

    assert runner.runs == [older_id]
    assert writer.get_run_raw(newer_id)["status"] == "waiting"
