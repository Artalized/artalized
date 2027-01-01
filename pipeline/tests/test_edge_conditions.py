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

"""Deterministic edge-condition evaluation at edge-traversal time (REQ-EXTENSION-026, task-03).

Covers the `{from, when}` input-map object form: a consumer whose declared
condition is false is suppressed with the same branch-suppression semantics
an untaken `logic` arm gets (`never_ran`/`visited`, a `skipped` node_run row,
transitive suppression of whatever becomes unreachable with it) -- never the
`when:`-gate's hard-error path.
"""

import json
from unittest.mock import patch

import tests._helpers as h
from artalized_pipeline.engine import run_pipeline
from artalized_pipeline.identity import NodeRunStatus, RunStatus

_write_pipeline = h.write_pipeline
_minimal_pipeline = h.minimal_pipeline
_make_store = h.make_store
_register = h.register
_make_identity_store = h.make_identity_store
_write_default_binding = h.write_default_binding


def _typed_or_plain(node, value: str):
    """Return ``value`` the way the runner would deliver it for ``node``.

    REQ-PIPELINE-034 AC-010: a script node referenced downstream via
    ``${nodes.<id>.output}`` declares ``outputs.output: "stdout"``, so the
    engine expects its captured output as the JSON payload for that key. A
    node with no declared schema still returns the plain text.
    """
    if node.output_schema:
        return json.dumps({"output": value})
    return value


def _run_with_identity(tmp_path, pipeline_id, pipeline_path, fake_execute, store=None):
    """Run *pipeline_path* under a real identity_store.

    Returns ``(executed, node_runs_by_id, store, run_id)`` -- callers reading
    the variable store back must scope their `get_variable` calls to the
    returned `run_id` (the engine's `variable_scope_run_id`), not
    `pipeline_id`, since a run given an explicit `run_id` scopes variables to
    it rather than to the bare pipeline id.
    """
    store = store or _make_store(tmp_path)
    _register(store, pipeline_id)
    identity_store = _make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id=f"snap-{pipeline_id}",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    executed: list[str] = []

    def _tracking_execute(node, *args, **kwargs):
        executed.append(node.id)
        return fake_execute(node, *args, **kwargs)

    with patch("artalized_pipeline.engine.execute_node", side_effect=_tracking_execute):
        run_pipeline(
            pipeline_id,
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )

    by_id = {nr["short_id"] or nr["node_id"]: nr for nr in identity_store.list_node_runs(run["id"])}
    return executed, by_id, store, run["id"]


class TestEdgeConditionEvaluation:
    def test_condition_true_routes_consumer(self, tmp_path):
        """AC-001: a consumer whose edge condition evaluates true runs normally."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "echo produce",
                        "outputs": {"score": {"type": "number"}},
                    },
                    "consumer": {
                        "type": "script",
                        "script": "echo consumer",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": {
                                "from": "${nodes.produce.score}",
                                "when": "nodes.produce.score > 5",
                            }
                        },
                    },
                }
            ),
        )

        def fake_execute(node, *args, **kwargs):
            if node.id == "produce":
                return json.dumps({"score": 10}), None
            return _typed_or_plain(node, "ok"), None

        executed, by_id, _, _ = _run_with_identity(
            tmp_path, "pipe-cond-true", pipeline_path, fake_execute
        )

        assert "consumer" in executed
        assert by_id["consumer"]["status"] == NodeRunStatus.COMPLETED.value

    def test_condition_false_suppresses_consumer(self, tmp_path):
        """AC-002: a consumer whose edge condition evaluates false is never
        enqueued and is suppressed with the same `skipped` node_run contract
        an untaken `logic` arm gets -- not a hard NodeExecutionError."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "echo produce",
                        "outputs": {"score": {"type": "number"}},
                    },
                    "consumer": {
                        "type": "script",
                        "script": "echo consumer",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": {
                                "from": "${nodes.produce.score}",
                                "when": "nodes.produce.score > 5",
                            }
                        },
                    },
                }
            ),
        )

        def fake_execute(node, *args, **kwargs):
            if node.id == "produce":
                return json.dumps({"score": 2}), None
            return _typed_or_plain(node, "ok"), None

        executed, by_id, store, _ = _run_with_identity(
            tmp_path, "pipe-cond-false", pipeline_path, fake_execute
        )

        assert "consumer" not in executed
        assert by_id["consumer"]["status"] == NodeRunStatus.SKIPPED.value
        assert store.get_pipeline("pipe-cond-false")["status"] == "complete"

    def test_transitive_suppression(self, tmp_path):
        """A node whose ONLY producer is a condition-suppressed consumer becomes
        unreachable and is suppressed with it (`_unreachable_after_suppression`),
        exactly like the descendants of an untaken `logic` arm."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "echo produce",
                        "outputs": {"score": {"type": "number"}},
                    },
                    "consumer": {
                        "type": "script",
                        "script": "echo consumer",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": {
                                "from": "${nodes.produce.score}",
                                "when": "nodes.produce.score > 5",
                            }
                        },
                    },
                    "reader": {
                        "type": "script",
                        "script": "echo reader",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.consumer.output}"},
                    },
                }
            ),
        )

        def fake_execute(node, *args, **kwargs):
            if node.id == "produce":
                return json.dumps({"score": 2}), None
            return _typed_or_plain(node, "ok"), None

        executed, by_id, _, _ = _run_with_identity(
            tmp_path, "pipe-cond-transitive", pipeline_path, fake_execute
        )

        assert "consumer" not in executed
        assert "reader" not in executed
        assert by_id["consumer"]["status"] == NodeRunStatus.SKIPPED.value
        assert by_id["reader"]["status"] == NodeRunStatus.SKIPPED.value

    def test_live_consumer_runs_when_its_other_producer_finished_before_the_suppression(
        self, tmp_path
    ):
        """A consumer keeping a live producer runs whatever the queue order.

        `after` reads the suppressed `gated` and the entry node `early`. `early`
        completes first and enqueues `after`, which is dequeued while `gated` is
        still unvisited and set aside; `produce` then suppresses `gated`, which
        never completes and so never enqueues `after` itself. The suppression
        has to re-enqueue it, or `after` silently vanishes from the run with no
        row at all -- the same consumer that runs when the queue happens to
        reach it after the suppression.
        """
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "early": {
                        "type": "script",
                        "script": "echo early",
                        "outputs": {"output": "stdout"},
                    },
                    "mid": {
                        "type": "script",
                        "script": "echo mid",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.early.output}"},
                    },
                    "produce": {
                        "type": "script",
                        "script": "echo produce",
                        "outputs": {"score": {"type": "number"}},
                        "input": {"upstream_output": "${nodes.mid.output}"},
                    },
                    "gated": {
                        "type": "script",
                        "script": "echo gated",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": {
                                "from": "${nodes.produce.score}",
                                "when": "nodes.produce.score > 5",
                            }
                        },
                    },
                    "after": {
                        "type": "script",
                        "script": "echo after",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.gated.output}",
                            "early": "${nodes.early.output}",
                        },
                    },
                }
            ),
        )

        def fake_execute(node, *args, **kwargs):
            if node.id == "produce":
                return json.dumps({"score": 2}), None
            return _typed_or_plain(node, "ok"), None

        executed, by_id, _, _ = _run_with_identity(
            tmp_path, "pipe-cond-requeue", pipeline_path, fake_execute
        )

        assert "gated" not in executed
        assert by_id["gated"]["status"] == NodeRunStatus.SKIPPED.value
        assert "after" in executed
        assert by_id["after"]["status"] == NodeRunStatus.COMPLETED.value

    def test_empty_string_resolution_of_suppressed_producer(self, tmp_path):
        """A node with more than one producer, only one of which is
        condition-suppressed, still runs (it keeps a live producer) and its
        reference to the suppressed one resolves to "" via `never_ran` --
        never the `when:`-gate's hard `NodeExecutionError` (engine.py:7900-7912's
        deliberate distinction)."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "echo produce",
                        "outputs": {"score": {"type": "number"}},
                    },
                    "arm_true": {
                        "type": "script",
                        "script": "echo arm_true",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.produce.score}"},
                    },
                    "arm_false": {
                        "type": "script",
                        "script": "echo arm_false",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": {
                                "from": "${nodes.produce.score}",
                                "when": "nodes.produce.score > 100",
                            }
                        },
                    },
                    "joiner": {
                        "type": "script",
                        "script": "echo joiner",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "a": "${nodes.arm_true.output}",
                            "b": "${nodes.arm_false.output}",
                        },
                    },
                }
            ),
        )

        def fake_execute(node, *args, **kwargs):
            if node.id == "produce":
                return json.dumps({"score": 10}), None
            return _typed_or_plain(node, f"output-of-{node.id}"), None

        executed, by_id, store, run_id = _run_with_identity(
            tmp_path, "pipe-cond-empty-resolve", pipeline_path, fake_execute
        )

        assert "arm_true" in executed
        assert "arm_false" not in executed
        assert "joiner" in executed
        assert by_id["arm_false"]["status"] == NodeRunStatus.SKIPPED.value
        assert by_id["joiner"]["status"] == NodeRunStatus.COMPLETED.value

        resolved_b = store.get_variable(run_id, "nodes.joiner.input", "b")
        assert resolved_b == ""

    def test_converge_with_one_arm_suppressed_reaches_terminal(self, tmp_path):
        """AC-006: when a condition suppresses one whole converge arm, the
        merge's existing OR semantics still resolve from the surviving arm and
        the run reaches a terminal rather than stalling.

        A ``converge`` merge requires at least one listed upstream to be an
        actual ``logic`` branch channel (``_validate_merge_upstream``), so
        both arms read `logic_gate`'s chosen channel `a` -- the channel
        filter passes for both. `arm_false` additionally carries its own
        deterministic edge condition on `produce`, false here, so the
        condition filter suppresses it even though its channel matched
        (subtask 4: channel first, condition second, both must pass).
        """
        _write_default_binding(tmp_path, {"test-contract": "test-contract"})
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "echo produce",
                        "outputs": {"score": {"type": "number"}},
                    },
                    "logic_gate": {
                        "type": "agent_router",
                        "contract": "test-contract",
                        "additional_context": "always a",
                        "input": {"upstream_output": "${nodes.produce.score}"},
                    },
                    "arm_true": {
                        "type": "script",
                        "script": "echo arm_true",
                        "outputs": {"output": "stdout"},
                        "input": {"from_logic": "${nodes.logic_gate.a}"},
                    },
                    "arm_false": {
                        "type": "script",
                        "script": "echo arm_false",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "from_logic": "${nodes.logic_gate.a}",
                            "gated": {
                                "from": "${nodes.produce.score}",
                                "when": "nodes.produce.score > 100",
                            },
                        },
                    },
                    "join": {
                        "type": "merge",
                        "converge": ["arm_true.output", "arm_false.output"],
                    },
                    "final": {
                        "type": "script",
                        "script": "echo final",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.join.output}"},
                    },
                }
            ),
        )

        def fake_execute(node, *args, **kwargs):
            if node.id == "produce":
                return json.dumps({"score": 10}), None
            if node.id == "logic_gate":
                return "a", None
            return _typed_or_plain(node, f"output-of-{node.id}"), None

        executed, by_id, store, _ = _run_with_identity(
            tmp_path, "pipe-cond-converge", pipeline_path, fake_execute
        )

        assert "arm_true" in executed
        assert "arm_false" not in executed
        assert "final" in executed
        assert by_id["arm_false"]["status"] == NodeRunStatus.SKIPPED.value
        assert store.get_pipeline("pipe-cond-converge")["status"] == "complete"

    def test_end_to_end_run_terminal_differs_by_condition_value_only(self, tmp_path):
        """The same pipeline reaches a different terminal depending solely on
        the resolved condition value -- no structural change between runs."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "echo produce",
                        "outputs": {"score": {"type": "number"}},
                    },
                    "sink_high": {
                        "type": "script",
                        "script": "echo sink_high",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": {
                                "from": "${nodes.produce.score}",
                                "when": "nodes.produce.score > 5",
                            }
                        },
                    },
                    "sink_low": {
                        "type": "script",
                        "script": "echo sink_low",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": {
                                "from": "${nodes.produce.score}",
                                "when": "nodes.produce.score <= 5",
                            }
                        },
                    },
                }
            ),
        )

        def make_fake_execute(score):
            def fake_execute(node, *args, **kwargs):
                if node.id == "produce":
                    return json.dumps({"score": score}), None
                return _typed_or_plain(node, "ok"), None

            return fake_execute

        executed_high, by_id_high, _, _ = _run_with_identity(
            tmp_path, "pipe-cond-terminal-high", pipeline_path, make_fake_execute(10)
        )
        assert "sink_high" in executed_high
        assert "sink_low" not in executed_high
        assert by_id_high["sink_low"]["status"] == NodeRunStatus.SKIPPED.value

        executed_low, by_id_low, _, _ = _run_with_identity(
            tmp_path, "pipe-cond-terminal-low", pipeline_path, make_fake_execute(2)
        )
        assert "sink_low" in executed_low
        assert "sink_high" not in executed_low
        assert by_id_low["sink_high"]["status"] == NodeRunStatus.SKIPPED.value

    def test_fan_out_interior_conditional_edge(self, tmp_path):
        """A conditional edge inside a fan-out region behaves identically to
        one at the top level: `_make_branch_resolver`/`_make_branch_type_resolver`
        feed the same `_condition_holds` evaluation."""
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "splitter": {"type": "fan-out", "items": ["1", "-1"]},
                    "decide": {
                        "type": "script",
                        "script": "echo decide",
                        "input": {"item": "${nodes.splitter.output}"},
                        "outputs": {"value": {"type": "number"}},
                    },
                    "gated": {
                        "type": "script",
                        "script": "echo gated",
                        "input": {
                            "upstream_output": {
                                "from": "${nodes.decide.value}",
                                "when": "nodes.decide.value > 0",
                            }
                        },
                    },
                }
            ),
        )
        store = _make_store(tmp_path)
        _register(store, "pipe-fanout-cond")
        executed: list[str] = []

        def fake_execute(
            node,
            config,
            workspace_root,
            model_mapping,
            pipeline_id,
            predecessor_session_id=None,
            branch_keys=None,
            upstream_input=None,
            **kwargs,
        ):
            executed.append(node.id)
            if node.id == "decide":
                return json.dumps({"value": int(upstream_input)}), None
            return "gated-ran", None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-fanout-cond", pipeline_path, tmp_path, store)

        assert executed.count("decide") == 2

        positive_branch_output = store.get_variable(
            "pipe-fanout-cond", "nodes.splitter.branches.0.nodes.gated.output", "output"
        )
        negative_branch_output = store.get_variable(
            "pipe-fanout-cond", "nodes.splitter.branches.1.nodes.gated.output", "output"
        )
        assert positive_branch_output == "gated-ran"
        assert negative_branch_output == ""
