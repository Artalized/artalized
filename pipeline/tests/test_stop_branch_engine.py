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

"""A selector that picks a terminal stop branch ends the run without the join (REQ-EXTENSION-055).

Mirrors the emitted shape of a selector region with a terminal value: the
logic node routes to ``halt``, every arm and the converge join are branch-suppressed, and
the run still completes with the stop terminal as its only executed node.
"""

from unittest.mock import patch  # noqa: F401

import tests._helpers as h
from artalized_pipeline.identity import NodeRunStatus
from tests.test_edge_conditions import _run_with_identity, _typed_or_plain


def test_stop_branch_completes_the_run_and_suppresses_arms_and_join(tmp_path):
    h.write_default_binding(tmp_path, {"test-contract": "test-contract"})
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "seed": {"type": "script", "script": "echo seed", "outputs": {"output": "stdout"}},
                "selector": {
                    "type": "agent_router",
                    "contract": "test-contract",
                    "additional_context": "pick halt",
                    "input": {"upstream_output": "${nodes.seed.output}"},
                },
                "arm": {
                    "type": "script",
                    "script": "echo arm",
                    "outputs": {"output": "stdout"},
                    "input": {"upstream_output": "${nodes.selector.arm}"},
                },
                "other_arm": {
                    "type": "script",
                    "script": "echo other",
                    "outputs": {"output": "stdout"},
                    "input": {"upstream_output": "${nodes.selector.other}"},
                },
                "join": {"type": "merge", "converge": ["arm.output", "other_arm.output"]},
                "after_join": {
                    "type": "script",
                    "script": "echo after",
                    "outputs": {"output": "stdout"},
                    "input": {"upstream_output": "${nodes.join.output}"},
                },
                "stop": {
                    "type": "script",
                    "script": "echo stop",
                    "outputs": {"output": "stdout"},
                    "input": {"upstream_output": "${nodes.selector.halt}"},
                    "result": True,
                },
            }
        ),
    )

    def fake_execute(node, *args, **kwargs):
        if node.id == "selector":
            return "halt", None
        return _typed_or_plain(node, f"output-of-{node.id}"), None

    executed, by_id, store, _ = _run_with_identity(
        tmp_path, "pipe-stop", pipeline_path, fake_execute
    )

    assert "stop" in executed
    assert not {"arm", "other_arm", "after_join"} & set(executed)
    assert by_id["arm"]["status"] == NodeRunStatus.SKIPPED.value
    assert store.get_pipeline("pipe-stop")["status"] == "complete"
