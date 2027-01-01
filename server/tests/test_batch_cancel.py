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

"""Cancelling a run with open Message Batches jobs ends the jobs and the waiting nodes (REQ-PIPELINE-131 AC-007)."""

import pytest

from artalized_server.batch_poller import cancel_open_batch_jobs
from artalized_server.run_monitor import RunMonitorStore
from tests.batch_api_stub import batch_api_fixture, seed_batch_job  # noqa: F401


@pytest.fixture
def writer(tmp_path):
    return RunMonitorStore(tmp_path / "state.db")


def _waiting_run(writer) -> str:
    branch = writer.get_or_create_branch("pipe-A", "main")
    snapshot_id = writer.save_dag_snapshot("pipe-A", [], [])
    run_id = writer.create_run("pipe-A", branch["id"], "api", snapshot_id)["id"]
    writer.transition_run(run_id, "waiting")
    return run_id


def test_cancel_calls_the_batch_cancel_for_each_open_job_and_ends_the_waiting_nodes(
    writer, batch_api
):
    run_id = _waiting_run(writer)
    seed_batch_job(writer, run_id, "msgbatch_1")
    seed_batch_job(writer, run_id, "msgbatch_2")

    writer.transition_run(run_id, "cancelled")
    writer.cancel_waiting_batch_node_runs(run_id)
    cancelled = cancel_open_batch_jobs(writer, run_id)

    assert cancelled == 2
    assert sorted(batch_api.cancelled) == ["msgbatch_1", "msgbatch_2"]
    assert writer.list_open_batch_jobs(run_id) == []
    assert writer.get_node_run("nr-msgbatch_1")["status"] == "cancelled"
    assert writer.get_node_run("nr-msgbatch_2")["status"] == "cancelled"
    assert writer.get_run_raw(run_id)["status"] == "cancelled"


def test_a_batch_api_error_on_cancel_does_not_stop_the_cancel(writer, batch_api):
    run_id = _waiting_run(writer)
    seed_batch_job(writer, run_id, "msgbatch_1")
    seed_batch_job(writer, run_id, "msgbatch_2")
    batch_api.cancel_fails = True

    cancelled = cancel_open_batch_jobs(writer, run_id)

    assert cancelled == 2
    assert sorted(batch_api.cancelled) == ["msgbatch_1", "msgbatch_2"]
    assert writer.list_open_batch_jobs(run_id) == []
