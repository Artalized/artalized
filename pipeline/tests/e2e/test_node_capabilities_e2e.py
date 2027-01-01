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

"""The reference capability pipeline, run end to end through the engine.

The unit-level proofs call ``execute_script_node`` directly. This one takes the
shipped ``reference`` pack exactly as a workspace receives it and runs the whole
pipeline, so it also covers the path a declaration travels between YAML on disk
and the sandbox: pack install, config load, startup validation, and dispatch.
"""

from pathlib import Path

from artalized_pipeline.deploy import deploy_pack
from artalized_pipeline.node_capabilities import NODE_CAPABILITY_NETWORK_ENV_VAR

_REPO_ROOT = Path(__file__).parent.parent.parent.parent
_PIPELINE_ID = "example-capabilities"


def _install(e2e_harness) -> Path:
    """Install the reference pack into the harness workspace as a project would."""
    workspace = e2e_harness.workspace_root
    deploy_pack(_REPO_ROOT, "reference", workspace)
    (workspace / ".artalized" / "config.json").write_text("{}")
    return (
        workspace
        / ".artalized"
        / "packs-fetched"
        / "reference"
        / "pipelines"
        / f"{_PIPELINE_ID}.yaml"
    )


class TestCapabilityDeclarationEndToEnd:
    def test_a_declared_grant_is_conveyed_and_an_undeclared_one_is_not(
        self, e2e_harness, monkeypatch
    ):
        monkeypatch.setenv("NO_PROXY", "conveyed-proxy-value")
        monkeypatch.delenv(NODE_CAPABILITY_NETWORK_ENV_VAR, raising=False)
        pipeline_path = _install(e2e_harness)

        result = e2e_harness.run(_PIPELINE_ID, pipeline_path)

        result.assert_complete()
        # Each probe prints one line: it is the node's ``outputs.output: "stdout"``
        # value, so both facts have to share the last stdout line.
        granted = result.node_output("granted")
        denied = result.node_output("denied")

        assert "[granted] resolver visible: yes" in granted
        assert "NO_PROXY injected: conveyed-proxy-value" in granted
        assert "[denied] resolver visible: no" in denied
        assert "NO_PROXY injected: absent" in denied

    def test_operator_policy_withholds_the_grant_without_touching_the_yaml(
        self, e2e_harness, monkeypatch
    ):
        monkeypatch.setenv("NO_PROXY", "conveyed-proxy-value")
        monkeypatch.setenv(NODE_CAPABILITY_NETWORK_ENV_VAR, "deny")
        pipeline_path = _install(e2e_harness)

        result = e2e_harness.run(_PIPELINE_ID, pipeline_path)

        result.assert_complete()
        assert "[granted] resolver visible: no" in result.node_output("granted")
