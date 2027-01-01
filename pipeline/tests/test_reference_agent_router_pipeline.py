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

"""The shipped `example-agent-router` pipeline completes a real run on its mock binding.

The stub run of the shipped pipelines replaces every node, so it cannot notice a
script node that never delivers its declared output. This runs the nodes themselves.
"""

from artalized_pipeline.deploy import deploy_pack

from .conftest import REPO_ROOT

_PIPELINE_ID = "example-agent-router"


def test_mock_binding_routes_to_exactly_one_branch(e2e_harness, monkeypatch) -> None:
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    deploy_pack(REPO_ROOT, "reference", e2e_harness.workspace_root)
    path = (
        e2e_harness.workspace_root
        / ".artalized"
        / "packs-fetched"
        / "reference"
        / "pipelines"
        / f"{_PIPELINE_ID}.yaml"
    )

    result = e2e_harness.run(_PIPELINE_ID, path, binding_profile="mock")

    statuses = result.node_run_statuses()
    assert statuses.get("gate") == "completed"
    assert statuses.get("approved") == "completed"
    assert statuses.get("rejected") == "skipped"
