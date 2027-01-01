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

"""End-to-end tests for the generic engine-runtime e2e harness itself.

These exercise the harness (TC-001), the scripted ai_tool through the real
engine (TC-002 runtime path), the ordered HITL resolver (TC-003), and harness
genericity across multiple inline pipelines (TC-006).
"""

import json

from artalized_pipeline.runner import ScriptedFixture

# An interactive HITL script node body: writes a request to the dialog dir,
# waits for the harness resolver to drop a response, then echoes the answer.
_HITL_SCRIPT = (
    'printf \'{"prompt": "%s", "type": "text"}\' '
    '> "$ARTALIZED_DIALOG_DIR/request.json"\n'
    'until [ -f "$ARTALIZED_DIALOG_DIR/response.json" ]; do sleep 0.05; done\n'
    'python3 -c "import json,os; '
    "f=os.environ['ARTALIZED_DIALOG_DIR']+'/response.json'; "
    "d=json.load(open(f)); os.unlink(f); print(d['response'])\""
)


class TestHarnessRunsInlinePipeline:
    """TC-001 / AC-001: the harness drives a pipeline via the real engine."""

    def test_script_only_pipeline_runs_to_complete(self, e2e_harness):
        config = {
            "pipeline": {
                "id": "trivial",
                "nodes": {
                    "begin": {"type": "start", "run_lane": "main"},
                    "step_a": {
                        "type": "script",
                        "script": "echo hello",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "step_b": {
                        "type": "script",
                        "script": "echo world",
                        "input": {"upstream_output": "${nodes.step_a.output}"},
                    },
                },
            }
        }
        path = e2e_harness.write_pipeline(config)
        result = e2e_harness.run("trivial", path)

        result.assert_complete()
        result.assert_node_completed("step_a")
        result.assert_node_completed("step_b")
        assert result.completed_node_ids() >= {"begin", "step_a", "step_b"}
        assert "hello" in (result.node_output("step_a") or "")

    def test_scripted_agent_pipeline_runs_via_real_engine(self, e2e_harness):
        """An agent node resolves through the real binding + scripted ai_tool."""
        config = {
            "pipeline": {
                "id": "agent-pipe",
                "nodes": {
                    "begin": {"type": "start", "run_lane": "main"},
                    "analyze": {
                        "type": "agent",
                        "contract": "analyze",
                        "additional_context": "do work",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                },
            }
        }
        path = e2e_harness.write_pipeline(config)
        result = e2e_harness.run(
            "agent-pipe",
            path,
            scripted_fixture=ScriptedFixture(agent_outputs={"analyze": "ANALYZED"}),
        )

        result.assert_complete()
        result.assert_node_output("analyze", "ANALYZED")
        assert result.node_run_statuses().get("analyze") == "completed"


class TestHarnessGenericityInline:
    """TC-006 / AC-006: one harness drives several different pipelines.

    Demonstrates the harness has no pipeline-specific code: distinct topologies
    (a logic branch + converge join, and a linear agent chain) run through the
    same fixture and helpers with only their inline config differing.
    """

    @staticmethod
    def _branchy_config(pipeline_id: str) -> dict:
        """A logic split whose two branches converge at a merge join.

        Each branch is consumed via an ``input:`` reference (the engine derives
        a logic node's branch keys from ``input_map`` consumers, not from a
        merge's ``converge`` list), then both feed the converge join — the
        same shape the shipped git pipelines use for approval gating.
        """
        return {
            "pipeline": {
                "id": pipeline_id,
                "nodes": {
                    "begin": {"type": "start", "run_lane": "main"},
                    "route": {
                        "type": "agent_router",
                        "contract": "route",
                        "additional_context": "pick a route",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "auto_step": {
                        "type": "script",
                        "script": "echo auto-approved",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.route.auto}"},
                    },
                    "needs_review": {
                        "type": "agent",
                        "contract": "review",
                        "additional_context": "review it",
                        "input": {"upstream_output": "${nodes.route.approval-needed}"},
                    },
                    "join": {
                        "type": "merge",
                        "converge": ["auto_step.output", "needs_review.output"],
                    },
                    "finish": {
                        "type": "script",
                        "script": "echo done",
                        "input": {"upstream_output": "${nodes.join.output}"},
                    },
                },
            }
        }

    def test_converge_fires_from_approval_route(self, e2e_harness):
        path = e2e_harness.write_pipeline(self._branchy_config("branchy"))
        result = e2e_harness.run(
            "branchy",
            path,
            scripted_fixture=ScriptedFixture(
                agent_router_routes={"route": "approval-needed"},
                agent_outputs={"needs_review": "REVIEWED"},
            ),
        )

        result.assert_complete()
        result.assert_node_output("route", "approval-needed")
        result.assert_node_completed("needs_review")
        result.assert_node_completed("join")
        result.assert_node_completed("finish")
        # The auto branch did not run.
        assert not result.instance_rows("auto_step")

    def test_converge_fires_from_auto_route(self, e2e_harness):
        """The same converge join proven from the other branch (auto)."""
        path = e2e_harness.write_pipeline(self._branchy_config("branchy-auto"))
        result = e2e_harness.run(
            "branchy-auto",
            path,
            scripted_fixture=ScriptedFixture(
                agent_router_routes={"route": "auto"},
                agent_outputs={"needs_review": "REVIEWED"},
            ),
        )

        result.assert_complete()
        result.assert_node_output("route", "auto")
        result.assert_node_completed("auto_step")
        result.assert_node_completed("join")
        result.assert_node_completed("finish")
        # The approval-needed branch did not run on the auto route.
        assert not result.instance_rows("needs_review")

    def test_linear_agent_chain(self, e2e_harness):
        """A different topology (linear agents) runs through the same harness."""
        config = {
            "pipeline": {
                "id": "chain",
                "nodes": {
                    "begin": {"type": "start", "run_lane": "main"},
                    "first": {
                        "type": "agent",
                        "contract": "first",
                        "additional_context": "step one",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "second": {
                        "type": "agent",
                        "contract": "second",
                        "additional_context": "step two",
                        "input": {"upstream_output": "${nodes.first.output}"},
                    },
                },
            }
        }
        path = e2e_harness.write_pipeline(config)
        result = e2e_harness.run(
            "chain",
            path,
            scripted_fixture=ScriptedFixture(agent_outputs={"first": "ONE", "second": "TWO"}),
        )

        result.assert_complete()
        result.assert_node_output("first", "ONE")
        result.assert_node_output("second", "TWO")


class TestOrderedHitlResolver:
    """TC-003 / AC-003: HITL items resolved in order from an answer queue.

    No per-test SQLite writes or thread management — the harness drains the
    ``hitl_items`` table in declared order from the supplied answer list.
    """

    def test_multiple_hitl_nodes_resolved_in_order(self, e2e_harness):
        config = {
            "pipeline": {
                "id": "hitl-pipe",
                "nodes": {
                    "begin": {"type": "start", "run_lane": "main"},
                    "ask_source": {
                        "type": "script",
                        "interactive": True,
                        "label": "Source",
                        "script": _HITL_SCRIPT % "Source branch?",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "ask_target": {
                        "type": "script",
                        "interactive": True,
                        "label": "Target",
                        "script": _HITL_SCRIPT % "Target branch?",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.ask_source.output}"},
                    },
                    "ask_mode": {
                        "type": "script",
                        "interactive": True,
                        "label": "Mode",
                        "script": _HITL_SCRIPT % "Mode?",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.ask_target.output}"},
                    },
                },
            }
        }
        path = e2e_harness.write_pipeline(config)
        result = e2e_harness.run(
            "hitl-pipe",
            path,
            hitl_answers=["feature-x", "main", "fast"],
        )

        result.assert_complete()
        # Each HITL node echoes the answer it was given, in declared order.
        # REQ-PIPELINE-034 AC-010: each node declares a typed "output" via the
        # "stdout" shorthand (it is referenced downstream via ".output"), so
        # its raw recorded output is the captured JSON payload.
        assert json.loads(result.node_output("ask_source"))["output"].strip() == "feature-x"
        assert json.loads(result.node_output("ask_target"))["output"].strip() == "main"
        assert json.loads(result.node_output("ask_mode"))["output"].strip() == "fast"

    def test_single_hitl_node_completes_without_boilerplate(self, e2e_harness):
        config = {
            "pipeline": {
                "id": "one-hitl",
                "nodes": {
                    "begin": {"type": "start", "run_lane": "main"},
                    "confirm": {
                        "type": "script",
                        "interactive": True,
                        "label": "Confirm",
                        "script": _HITL_SCRIPT % "Proceed?",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                },
            }
        }
        path = e2e_harness.write_pipeline(config)
        result = e2e_harness.run("one-hitl", path, hitl_answers=["yes"])

        result.assert_complete()
        assert (result.node_output("confirm") or "").strip() == "yes"


class TestFanOutMergeRerunsAgainstPersistedStore:
    """REQ-PIPELINE-047 AC-003: the reference fan-out scenarios re-run.

    Both the static (``example-fan-out-static``) and dynamic
    (``example-fan-out-dynamic``) reference topologies must complete on a second
    consecutive trigger against a persisted (non-fresh) state DB, not only from
    fresh state. The harness reuses one state DB across ``run()`` calls, so a
    second run of the same pipeline is exactly a re-trigger against prior state.
    """

    def _static_config(self) -> dict:
        # Mirrors packs/reference/pipelines/example-fan-out-static.yaml:
        # start -> static fan-out (alpha, beta) -> merge sync barrier.
        return {
            "pipeline": {
                "id": "example-fan-out-static",
                "nodes": {
                    "begin": {"type": "start", "run_lane": "main"},
                    "regions": {
                        "type": "fan-out",
                        "items": ["alpha", "beta"],
                        "policy": "fail_fast",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                },
            }
        }

    def _dynamic_config(self) -> dict:
        # Mirrors packs/reference/pipelines/example-fan-out-dynamic.yaml:
        # start -> producer (script prints items) -> dynamic fan-out -> merge.
        return {
            "pipeline": {
                "id": "example-fan-out-dynamic",
                "nodes": {
                    "begin": {"type": "start", "run_lane": "main"},
                    "producer": {
                        "type": "script",
                        "script": 'printf "alpha\\nbeta\\n"',
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "policy": "fail_fast",
                        "input": {"upstream_output": "${nodes.producer.output}"},
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                },
            }
        }

    def test_static_fan_out_reference_reruns(self, e2e_harness):
        path = e2e_harness.write_pipeline(self._static_config())

        first = e2e_harness.run("example-fan-out-static", path)
        first.assert_complete()
        first.assert_node_completed("sync")

        # Second consecutive trigger against the now-persisted state DB.
        second = e2e_harness.run("example-fan-out-static", path)
        second.assert_complete()
        second.assert_node_completed("sync")

        # Both runs re-spawned their two branches, and the first run's rows are
        # preserved (per-run scoping, not a destructive clear-and-rewrite).
        assert first.run_id != second.run_id
        assert [r["output"] for r in first.instance_rows("regions")] == ["alpha", "beta"]
        assert [r["output"] for r in second.instance_rows("regions")] == ["alpha", "beta"]

    def test_dynamic_fan_out_reference_reruns(self, e2e_harness):
        path = e2e_harness.write_pipeline(self._dynamic_config())

        first = e2e_harness.run("example-fan-out-dynamic", path)
        first.assert_complete()
        first.assert_node_completed("producer")
        first.assert_node_completed("sync")

        # Second consecutive trigger against the now-persisted state DB.
        second = e2e_harness.run("example-fan-out-dynamic", path)
        second.assert_complete()
        second.assert_node_completed("producer")
        second.assert_node_completed("sync")

        assert first.run_id != second.run_id
        assert [r["output"] for r in first.instance_rows("regions")] == ["alpha", "beta"]
        assert [r["output"] for r in second.instance_rows("regions")] == ["alpha", "beta"]
