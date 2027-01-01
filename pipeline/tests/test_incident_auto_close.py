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

"""An incident closes by itself once the step that failed succeeds in a later run.

Runs go through the real engine against one shared state database, the way the server starts them.
"""

from pathlib import Path

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import NodeExecutionError, run_pipeline
from artalized_pipeline.identity import IdentityStore, RunStatus

ENGINE_PIPELINE_ID = "shared-engine-id"
FAIL_MARKER = "fail-now"


def _write_workspace(workspace: Path) -> None:
    """Write a pipeline that calls a sub-pipeline, whose only node fails while a marker exists."""
    workspace.mkdir(parents=True, exist_ok=True)
    h.write_model_mapping(workspace)
    h.write_binding(workspace, "callee", "default", {})
    pipelines = workspace / ".artalized" / "pipelines"
    pipelines.mkdir(parents=True, exist_ok=True)
    script = f"if [ -e '{workspace / FAIL_MARKER}' ]; then exit 1; fi\nprintf ok\n"
    callee = {
        "id": "callee",
        "nodes": {"flaky": {"type": "script", "script": script, "outputs": {"output": "stdout"}}},
    }
    (pipelines / "callee.yaml").write_text(yaml.dump({"pipeline": callee}))
    h.write_pipeline(
        workspace, h.minimal_pipeline({"call": {"type": "pipeline", "pipeline": "callee"}})
    )


@pytest.fixture
def stores(tmp_path):
    """Both stores on one database file, as on a server."""
    return h.make_store(tmp_path), IdentityStore(tmp_path / "state.db")


def _run(stores, workspace: Path, registered_pipeline_id: str, *, fails: bool) -> str:
    store, identity_store = stores
    marker = workspace / FAIL_MARKER
    marker.unlink(missing_ok=True)
    if fails:
        marker.touch()
    branch = identity_store.get_or_create_branch(registered_pipeline_id, "main")
    run_id = identity_store.create_run(
        pipeline_id=registered_pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )["id"]
    identity_store.transition_run(run_id, RunStatus.RUNNING)

    def execute() -> None:
        run_pipeline(
            ENGINE_PIPELINE_ID,
            workspace / "pipeline.yaml",
            workspace,
            store,
            run_id=run_id,
            identity_store=identity_store,
        )

    if fails:
        with pytest.raises(NodeExecutionError):
            execute()
    else:
        execute()
    return run_id


def _open_incidents(stores) -> list[dict]:
    return stores[0].list_incidents(resolved=False)


def test_a_later_success_closes_the_failed_step_and_the_step_that_called_it(stores, tmp_path):
    _write_workspace(tmp_path / "one")
    _run(stores, tmp_path / "one", "one", fails=True)
    _run(stores, tmp_path / "one", "one", fails=True)
    assert len(_open_incidents(stores)) == 4

    _run(stores, tmp_path / "one", "one", fails=False)

    assert _open_incidents(stores) == []
    assert len(stores[0].list_incidents(resolved=True)) == 4


def test_a_later_failure_keeps_every_incident_open(stores, tmp_path):
    _write_workspace(tmp_path / "one")
    _run(stores, tmp_path / "one", "one", fails=False)
    _run(stores, tmp_path / "one", "one", fails=True)
    _run(stores, tmp_path / "one", "one", fails=True)

    assert len(_open_incidents(stores)) == 4


def test_a_success_in_another_project_closes_nothing(stores, tmp_path):
    for name in ("one", "two"):
        _write_workspace(tmp_path / name)
    failed_run_id = _run(stores, tmp_path / "one", "one", fails=True)

    _run(stores, tmp_path / "two", "two", fails=False)

    assert {row["run_id"].split("/")[0] for row in _open_incidents(stores)} == {failed_run_id}


class TestWhatASuccessDoesNotProve:
    """Store-level cases that a whole run reaches only through timing or a fan-out."""

    @pytest.fixture
    def failed(self, stores):
        store, identity_store = stores
        branch = identity_store.get_or_create_branch("registered", "main")
        run_ids = [
            identity_store.create_run(
                pipeline_id="registered",
                branch_id=branch["id"],
                trigger_source="api",
                dag_snapshot_id="snap-test",
            )["id"]
            for _ in range(2)
        ]
        h.register(store, ENGINE_PIPELINE_ID)
        return run_ids

    def _fail(self, store, run_id: str, node_type: str | None = "script") -> None:
        store.record_incident(run_id, ENGINE_PIPELINE_ID, "boom", "build", node_type)

    def _start(self, store, run_id: str, instance_index: int = 0) -> None:
        store.record_node_start(ENGINE_PIPELINE_ID, "build", instance_index, run_id=run_id)

    def _complete(self, store, run_id: str, instance_index: int = 0, **kwargs) -> None:
        store.record_node_complete(
            ENGINE_PIPELINE_ID, "build", instance_index=instance_index, run_id=run_id, **kwargs
        )

    def test_a_step_that_started_before_the_failure(self, stores, failed):
        self._start(stores[0], failed[1])
        self._fail(stores[0], failed[0])
        self._complete(stores[0], failed[1])
        assert len(_open_incidents(stores)) == 1

    def test_another_branch_of_the_same_run(self, stores, failed):
        self._fail(stores[0], failed[0])
        self._start(stores[0], failed[0], instance_index=1)
        self._complete(stores[0], failed[0], instance_index=1)
        assert len(_open_incidents(stores)) == 1

    def test_a_step_whose_output_was_supplied(self, stores, failed):
        self._fail(stores[0], failed[0])
        self._start(stores[0], failed[1])
        self._complete(stores[0], failed[1], executed=False)
        assert len(_open_incidents(stores)) == 1

    def test_a_finding_an_agent_raised(self, stores, failed):
        self._fail(stores[0], failed[0], node_type=None)
        self._start(stores[0], failed[1])
        self._complete(stores[0], failed[1])
        assert len(_open_incidents(stores)) == 1

    def test_the_same_setup_without_an_exception_does_close(self, stores, failed):
        self._fail(stores[0], failed[0])
        self._start(stores[0], failed[1])
        self._complete(stores[0], failed[1])
        assert _open_incidents(stores) == []
