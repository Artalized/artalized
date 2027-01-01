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

"""REQ-PIPELINE-123: the reference-pack stand-ins for the watchdog `integration:` field.

Real engine, mock profile, no agent and no stub dispatch: `example-watchdog-integration`
recovers its deploy node with a proven repair, and `example-watchdog-integrate` (the stand-in
for `acme-ops:patch-integration`) accepts the finding it left or refuses a malformed one
with the production refusal marker.
"""

import json
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import RunStatus
from artalized_pipeline.runner import NodeExecutionError

REFERENCE = Path(__file__).resolve().parents[2] / "packs" / "reference"
INTEGRATION_PIPELINE = "reference:example-watchdog-integrate"


def _start_run(workspace: Path, pipeline_id: str):
    (workspace / ".artalized").mkdir(parents=True, exist_ok=True)
    store = h.make_store(workspace)
    store.register_pipeline(pipeline_id, str(workspace))
    identity_store = h.make_identity_store(workspace)
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    return store, identity_store, run["id"]


def _run_reference(workspace: Path, pipeline_id: str, initial_inputs: dict | None = None):
    store, identity_store, run_id = _start_run(workspace, pipeline_id)
    result = run_pipeline(
        pipeline_id,
        REFERENCE / "pipelines" / f"{pipeline_id}.yaml",
        workspace,
        store,
        run_id=run_id,
        identity_store=identity_store,
        binding_profile="mock",
        hitl_db_path=workspace / "state.db",
        initial_inputs=initial_inputs,
    )
    return result, store, identity_store, run_id


def _node_run(identity_store, run_id: str, short_id: str) -> dict:
    return next(
        node_run
        for node_run in identity_store.list_node_runs(run_id)
        if node_run["short_id"] == short_id
    )


@pytest.fixture
def recovered_deploy(tmp_path):
    workspace = tmp_path / "workspace"
    result, _store, identity_store, run_id = _run_reference(
        workspace, "example-watchdog-integration"
    )
    return workspace, result, identity_store, run_id


class TestIntegrationReferencePipeline:
    def test_the_deploy_node_is_recovered_and_the_run_reaches_announce(self, recovered_deploy):
        _workspace, result, identity_store, run_id = recovered_deploy

        deploy = _node_run(identity_store, run_id, "deploy")
        announce = _node_run(identity_store, run_id, "announce")

        assert "announce reached" in result
        assert json.loads(deploy["output_detail"])["recovered_by_watchdog"] is True
        assert announce["status"] == "completed"

    def test_the_recovered_node_run_marks_the_finding_and_the_integration_pipeline(
        self, recovered_deploy
    ):
        _workspace, _result, identity_store, run_id = recovered_deploy

        detail = json.loads(_node_run(identity_store, run_id, "deploy")["output_detail"])

        assert detail["repair_finding"]["integration_pipeline"] == INTEGRATION_PIPELINE
        assert Path(detail["repair_finding"]["path"]).is_file()


class TestIntegrateStandIn:
    def test_it_integrates_the_finding_the_repair_wrote(self, recovered_deploy):
        workspace, _result, identity_store, run_id = recovered_deploy
        detail = json.loads(_node_run(identity_store, run_id, "deploy")["output_detail"])
        finding_path = detail["repair_finding"]["path"]

        result, _store, integrate_identity, integrate_run_id = _run_reference(
            workspace,
            "example-watchdog-integrate",
            {"finding_path": finding_path},
        )

        assert f"integrated finding {finding_path}" in result
        assert _node_run(integrate_identity, integrate_run_id, "integrate")["status"] == "completed"

    def test_it_refuses_a_finding_without_schema_version_with_the_production_marker(self, tmp_path):
        workspace = tmp_path / "workspace"
        finding = workspace / ".artalized" / "finding.json"
        finding.parent.mkdir(parents=True)
        finding.write_text('{"summary": "no schema version"}')
        store, identity_store, run_id = _start_run(workspace, "example-watchdog-integrate")

        with pytest.raises(NodeExecutionError):
            run_pipeline(
                "example-watchdog-integrate",
                REFERENCE / "pipelines" / "example-watchdog-integrate.yaml",
                workspace,
                store,
                run_id=run_id,
                identity_store=identity_store,
                binding_profile="mock",
                hitl_db_path=workspace / "state.db",
                initial_inputs={"finding_path": str(finding)},
            )

        incident = store.list_incidents(run_id=run_id)[0]
        assert _node_run(identity_store, run_id, "integrate")["status"] == "failed"
        assert "patch-integration refused: guard schema_version" in incident["failure_reason"]
