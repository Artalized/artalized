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

"""Regression: a logic branch consumed ONLY by a merge ``converge`` entry.

This is the exact shape the shipped ``git-optimize`` pipeline uses for approval
gating: ``route_approval`` (logic) emits an ``auto`` branch that is referenced
only by ``merge_approval.converge: [route_approval.auto, hitl_approval.output]``
— there is no intermediate node consuming ``route_approval.auto`` via an
``input:`` map. The engine previously derived a logic node's branch keys (and
activated consumers) solely from ``input_map`` references, ignoring a
downstream merge's ``converge`` list, so routing to such a branch could not
activate the merge and the no-approval path stalled at runtime. Startup
validation does not catch this — only an engine-runtime run does, which is the
whole point of the e2e harness.
"""

from artalized_pipeline.runner import ScriptedFixture


def _converge_logic_branch_config(pipeline_id: str) -> dict:
    """Logic node whose ``auto`` branch is consumed ONLY by the converge join.

    Mirrors git-optimize: the ``approval-needed`` branch feeds an intermediate
    node (``gate``) via ``input:``, but the ``auto`` branch is referenced only
    by ``merge.converge``.
    """
    return {
        "pipeline": {
            "id": pipeline_id,
            "nodes": {
                "begin": {"type": "start", "run_lane": "main"},
                "route": {
                    "type": "agent_router",
                    "contract": "route",
                    "additional_context": "auto or approval-needed",
                    "input": {"upstream_output": "${nodes.begin.output}"},
                },
                "gate": {
                    "type": "script",
                    "script": "echo gated",
                    "outputs": {"output": "stdout"},
                    "input": {"upstream_output": "${nodes.route.approval-needed}"},
                },
                "merge": {
                    "type": "merge",
                    "converge": ["route.auto", "gate.output"],
                },
                "tail": {
                    "type": "script",
                    "script": "echo tail",
                    "input": {"upstream_output": "${nodes.merge.output}"},
                },
            },
        }
    }


class TestLogicBranchConsumedOnlyByConverge:
    """The merge must fire when the logic routes to a converge-only branch."""

    def test_auto_branch_only_in_converge_activates_merge(self, e2e_harness):
        """Routing to ``auto`` (referenced only by converge) fires the merge."""
        path = e2e_harness.write_pipeline(_converge_logic_branch_config("converge-auto"))
        result = e2e_harness.run(
            "converge-auto",
            path,
            scripted_fixture=ScriptedFixture(agent_router_routes={"route": "auto"}),
        )

        result.assert_complete()
        result.assert_node_output("route", "auto")
        result.assert_node_completed("merge")
        result.assert_node_completed("tail")
        # The approval-needed branch did not run on the auto route.
        assert not result.instance_rows("gate")

    def test_approval_branch_via_input_map_still_activates_merge(self, e2e_harness):
        """The other branch (consumed via input_map) still converges normally."""
        path = e2e_harness.write_pipeline(_converge_logic_branch_config("converge-needed"))
        result = e2e_harness.run(
            "converge-needed",
            path,
            scripted_fixture=ScriptedFixture(agent_router_routes={"route": "approval-needed"}),
        )

        result.assert_complete()
        result.assert_node_output("route", "approval-needed")
        result.assert_node_completed("gate")
        result.assert_node_completed("merge")
        result.assert_node_completed("tail")
