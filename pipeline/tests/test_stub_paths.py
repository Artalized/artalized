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

"""Unit tests for REQ-PIPELINE-071 static path enumeration (`stub_paths.py`)."""

import tests._helpers as h
from artalized_pipeline.engine import validate_pipeline_startup
from artalized_pipeline.stub_paths import decision_values, enumerate_paths

_minimal_pipeline = h.minimal_pipeline
_write_model_mapping = h.write_model_mapping
_write_pipeline = h.write_pipeline


class TestNoDecisionPoints:
    def test_linear_pipeline_yields_one_default_path(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "build": {
                        "type": "script",
                        "script": "echo hi",
                        "outputs": {"output": "stdout"},
                    },
                    "report": {
                        "type": "script",
                        "script": "echo report",
                        "input": {"upstream_output": "${nodes.build.output}"},
                    },
                }
            ),
        )
        result = enumerate_paths(tmp_path, pipeline_path)
        assert len(result.paths) == 1
        path = result.paths[0]
        assert path.forced_node_id == ""
        assert path.expected_terminals == ("report",)
        assert result.fanout_overrides == {}
        assert result.non_derivable_fanouts == ()


class TestLogicDecisionPoint:
    def test_two_branches_yield_two_paths_with_distinct_terminals(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "gate": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "input": {"raw_text": "choose"},
                        "additional_context": "choose a branch",
                    },
                    "left": {
                        "type": "script",
                        "script": "echo left",
                        "input": {"upstream_output": "${nodes.gate.approve}"},
                    },
                    "right": {
                        "type": "script",
                        "script": "echo right",
                        "input": {"upstream_output": "${nodes.gate.reject}"},
                    },
                }
            ),
        )
        result = enumerate_paths(tmp_path, pipeline_path)
        by_value = {p.forced_value: p for p in result.paths}
        assert set(by_value) == {"approve", "reject"}
        assert by_value["approve"].expected_terminals == ("left",)
        assert by_value["reject"].expected_terminals == ("right",)
        assert all(p.forced_node_id == "gate" for p in result.paths)

    def test_result_marked_node_wins_over_untraversed_sink_fallback(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "gate": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "input": {"raw_text": "choose"},
                        "additional_context": "choose a branch",
                    },
                    "left": {
                        "type": "script",
                        "script": "echo left",
                        "input": {"upstream_output": "${nodes.gate.approve}"},
                    },
                    "audit": {
                        "type": "script",
                        "script": "echo audit",
                        "result": True,
                        "input": {"upstream_output": "${nodes.gate.approve}"},
                    },
                }
            ),
        )
        result = enumerate_paths(tmp_path, pipeline_path)
        approve_path = next(p for p in result.paths if p.forced_value == "approve")
        assert approve_path.expected_terminals == ("audit",)


class TestRoutingScriptDecisionPoint:
    def test_return_code_routing_channels_each_get_a_path(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "check": {
                        "type": "script",
                        "script": "exit 0",
                        "outputs": {
                            "mode": "return_code",
                            "map": {"0": "success", "1": "failure"},
                        },
                    },
                    "on_success": {
                        "type": "script",
                        "script": "echo ok",
                        "input": {"upstream_output": "${nodes.check.success}"},
                    },
                    "on_failure": {
                        "type": "script",
                        "script": "echo bad",
                        "input": {"upstream_output": "${nodes.check.failure}"},
                    },
                }
            ),
        )
        result = enumerate_paths(tmp_path, pipeline_path)
        by_value = {p.forced_value: p for p in result.paths}
        assert set(by_value) == {"success", "failure"}
        assert by_value["success"].expected_terminals == ("on_success",)
        assert by_value["failure"].expected_terminals == ("on_failure",)


class TestMultipleIndependentDecisionPoints:
    def test_path_count_is_sum_not_product(self, tmp_path):
        """Decision coverage: N + M paths, not N * M (no combinatorial explosion)."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "gate_a": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "input": {"raw_text": "choose"},
                        "additional_context": "choose a",
                    },
                    "a_yes": {
                        "type": "script",
                        "script": "echo a-yes",
                        "input": {"upstream_output": "${nodes.gate_a.yes}"},
                    },
                    "a_no": {
                        "type": "script",
                        "script": "echo a-no",
                        "input": {"upstream_output": "${nodes.gate_a.no}"},
                    },
                    "gate_b": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "input": {"raw_text": "choose"},
                        "additional_context": "choose b",
                    },
                    "b_up": {
                        "type": "script",
                        "script": "echo b-up",
                        "input": {"upstream_output": "${nodes.gate_b.up}"},
                    },
                    "b_down": {
                        "type": "script",
                        "script": "echo b-down",
                        "input": {"upstream_output": "${nodes.gate_b.down}"},
                    },
                }
            ),
        )
        result = enumerate_paths(tmp_path, pipeline_path)
        assert len(result.paths) == 4
        forced_nodes = {p.forced_node_id for p in result.paths}
        assert forced_nodes == {"gate_a", "gate_b"}


class TestWhenSkippedNodes:
    def test_skipped_node_never_appears_as_terminal(self, tmp_path):
        _write_model_mapping(tmp_path)
        (tmp_path / ".artalized").mkdir(parents=True, exist_ok=True)
        (tmp_path / ".artalized" / "config.json").write_text('{"feature_on": false}')
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "build": {
                        "type": "script",
                        "script": "echo hi",
                        "outputs": {"output": "stdout"},
                    },
                    "gated": {
                        "type": "script",
                        "script": "echo gated",
                        "when": "config.feature_on == true",
                        "input": {"upstream_output": "${nodes.build.output}"},
                    },
                }
            ),
        )
        result = enumerate_paths(tmp_path, pipeline_path)
        assert result.paths[0].expected_terminals == ("build",)


class TestDynamicFanOutSizing:
    def test_declared_stub_arity_on_plain_producer_is_derivable(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "printf 'a\\nb\\n'"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "stub_arity": 3,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                }
            ),
        )
        result = enumerate_paths(tmp_path, pipeline_path)
        assert result.non_derivable_fanouts == ()
        assert "producer" in result.fanout_overrides
        assert result.fanout_overrides["producer"].count("\n") == 2  # 3 items

    def test_missing_stub_arity_is_non_derivable(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "printf 'a\\nb\\n'"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                }
            ),
        )
        result = enumerate_paths(tmp_path, pipeline_path)
        assert result.non_derivable_fanouts == ("regions",)
        assert result.fanout_overrides == {}

    def test_typed_producer_is_non_derivable(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {
                        "type": "script",
                        "script": "echo hi",
                        "outputs": {"items": {"type": "list"}},
                    },
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "stub_arity": 2,
                        "input": {"upstream_output": "${nodes.producer.items}"},
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                }
            ),
        )
        result = enumerate_paths(tmp_path, pipeline_path)
        assert result.non_derivable_fanouts == ("regions",)

    def test_static_fan_out_is_never_flagged(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "regions": {"type": "fan-out", "items": ["a", "b"]},
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                }
            ),
        )
        result = enumerate_paths(tmp_path, pipeline_path)
        assert result.non_derivable_fanouts == ()
        assert result.fanout_overrides == {}


class TestFanOutRegionBulkCompletion:
    def test_downstream_of_merge_completes_once_fanout_fires(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "producer": {"type": "script", "script": "printf 'a\\nb\\n'"},
                    "regions": {
                        "type": "fan-out",
                        "dynamic": True,
                        "stub_arity": 2,
                        "input": {"upstream_output": "${nodes.producer.output}"},
                    },
                    "work": {
                        "type": "script",
                        "script": "echo work",
                        "input": {
                            "upstream_output": "${nodes.regions.output}",
                            "value": "${item.value}",
                        },
                        "outputs": {"output": "stdout"},
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.work.output}"},
                    },
                    "report": {
                        "type": "script",
                        "script": "echo report",
                        "input": {"upstream_output": "${nodes.sync.output}"},
                    },
                }
            ),
        )
        result = enumerate_paths(tmp_path, pipeline_path)
        assert result.paths[0].expected_terminals == ("report",)


class TestMergeConvergeOrSemantics:
    def test_terminal_follows_whichever_upstream_actually_fires(self, tmp_path):
        # Two DISTINCT upstream producers converge on one merge (the common
        # multi-source join shape); only the one that actually completes in
        # a given trace satisfies the merge's OR-activation.
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "gate": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "input": {"raw_text": "choose"},
                        "additional_context": "choose a branch",
                    },
                    "approve_flow": {
                        "type": "script",
                        "script": "echo approve",
                        "input": {"upstream_output": "${nodes.gate.approve}"},
                        "outputs": {"output": "stdout"},
                    },
                    "reject_flow": {
                        "type": "script",
                        "script": "echo reject",
                        "input": {"upstream_output": "${nodes.gate.reject}"},
                        "outputs": {"output": "stdout"},
                    },
                    "sync": {
                        "type": "merge",
                        "converge": ["approve_flow.output", "reject_flow.output"],
                    },
                    "report": {
                        "type": "script",
                        "script": "echo report",
                        "input": {"upstream_output": "${nodes.sync.output}"},
                    },
                }
            ),
        )
        result = enumerate_paths(tmp_path, pipeline_path)
        for path in result.paths:
            assert path.expected_terminals == ("report",)


class TestAlternativePathConsumerReferencingBothArms:
    """A consumer downstream of a converge join may deliberately reference an
    output of BOTH arms -- the alternative-path projection does exactly that,
    so the consumer can read whichever arm actually ran. Only one arm ever
    completes, so requiring every reference to have arrived would predict the
    join itself as the terminal while the real run walks straight past it."""

    def _pipeline(self, tmp_path):
        _write_model_mapping(tmp_path)
        return _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "mode": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "input": {"raw_text": "choose"},
                        "additional_context": "choose a branch",
                    },
                    "left_arm": {
                        "type": "script",
                        "script": "echo left",
                        "input": {"upstream_output": "${nodes.mode.left}"},
                        "outputs": {
                            "output": "stdout",
                            "RESULTS": {"type": "string", "required": False},
                        },
                    },
                    "right_arm": {
                        "type": "script",
                        "script": "echo right",
                        "input": {"upstream_output": "${nodes.mode.right}"},
                        "outputs": {
                            "output": "stdout",
                            "RESULTS": {"type": "string", "required": False},
                        },
                    },
                    "join": {
                        "type": "merge",
                        "converge": ["left_arm.output", "right_arm.output"],
                    },
                    "consume": {
                        "type": "script",
                        "script": "echo consume",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.join.output}",
                            "results_left": "${nodes.left_arm.RESULTS}",
                            "results_right": "${nodes.right_arm.RESULTS}",
                        },
                    },
                }
            ),
        )

    def test_the_consumer_is_reached_on_every_arm(self, tmp_path):
        result = enumerate_paths(tmp_path, self._pipeline(tmp_path))
        assert {path.path_id for path in result.paths} == {"mode=left", "mode=right"}
        for path in result.paths:
            assert path.expected_terminals == ("consume",)

    def test_a_node_whose_every_input_is_unreachable_never_activates(self, tmp_path):
        """The vacuous-reference rule must not activate a node that has nothing
        to run on. ``left_only`` hangs off one arm alone, so it is a sink on the
        left trace and absent entirely from the right one."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "mode": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "input": {"raw_text": "choose"},
                        "additional_context": "choose a branch",
                    },
                    "left_arm": {
                        "type": "script",
                        "script": "echo left",
                        "input": {"upstream_output": "${nodes.mode.left}"},
                        "outputs": {"RESULTS": {"type": "string", "required": False}},
                    },
                    "right_arm": {
                        "type": "script",
                        "script": "echo right",
                        "input": {"upstream_output": "${nodes.mode.right}"},
                        "outputs": {"RESULTS": {"type": "string", "required": False}},
                    },
                    "left_only": {
                        "type": "script",
                        "script": "echo left only",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.left_arm.RESULTS}"},
                    },
                }
            ),
        )
        terminals = {
            path.path_id: path.expected_terminals
            for path in enumerate_paths(tmp_path, pipeline_path).paths
        }
        assert terminals["mode=left"] == ("left_only",)
        assert terminals["mode=right"] == ("right_arm",)


class TestOnlyAnUntakenProducerIsVacuous:
    """bug-005: the join gate treats a reference as vacuous only when the
    producer is established as being ON a path this trace did not take. Every
    other uncompleted producer still blocks, so the gate is genuinely stricter
    than a plain ``any(satisfied)`` and cannot predict a terminal the engine
    would never dispatch."""

    def _pipeline(self, tmp_path):
        """``left_join`` converges the two left arms; ``consume`` reads it plus
        the right arm. On the right trace every one of the join's arms is on the
        untaken path, so the join is untaken too and ``consume`` runs (bug-009:
        this is what the engine does -- ``_unreachable_after_suppression`` kills
        a join with no live arm and the reference resolves empty)."""
        _write_model_mapping(tmp_path)
        return _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "mode": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "input": {"raw_text": "choose"},
                        "additional_context": "choose a branch",
                    },
                    "left_arm": {
                        "type": "script",
                        "script": "echo left",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.mode.left}"},
                    },
                    "right_arm": {
                        "type": "script",
                        "script": "echo right",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.mode.right}"},
                    },
                    "left_note": {
                        "type": "script",
                        "script": "echo note",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.mode.left}"},
                    },
                    "left_join": {
                        "type": "merge",
                        "converge": ["left_arm.output", "left_note.output"],
                    },
                    "consume": {
                        "type": "script",
                        "script": "echo consume",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.right_arm.output}",
                            "joined": "${nodes.left_join.output}",
                        },
                    },
                }
            ),
        )

    def test_a_producer_uncompleted_for_a_non_branch_reason_still_blocks(self, tmp_path):
        """bug-009: the gate stays genuinely stricter than a plain
        ``any(satisfied)``. A ``when:``-gated producer is uncompleted for a
        reason that is NOT "on the untaken path" -- static configuration, not a
        runtime branch decision -- so it still blocks its consumer, exactly as
        the engine keeps such a reference a fail-fast resolution error rather
        than resolving it empty."""
        _write_model_mapping(tmp_path)
        (tmp_path / ".artalized").mkdir(parents=True, exist_ok=True)
        (tmp_path / ".artalized" / "config.json").write_text('{"feature_on": false}')
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "mode": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "input": {"raw_text": "choose"},
                        "additional_context": "choose a branch",
                    },
                    "left_arm": {
                        "type": "script",
                        "script": "echo left",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.mode.left}"},
                    },
                    "right_arm": {
                        "type": "script",
                        "script": "echo right",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.mode.right}"},
                    },
                    "gated": {
                        "type": "script",
                        "script": "echo gated",
                        "outputs": {"output": "stdout"},
                        "when": "config.feature_on == true",
                        "input": {"upstream_output": "${nodes.mode.right}"},
                    },
                    "consume": {
                        "type": "script",
                        "script": "echo consume",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.right_arm.output}",
                            "gated": "${nodes.gated.output}",
                        },
                    },
                }
            ),
        )
        terminals = {
            path.path_id: path.expected_terminals
            for path in enumerate_paths(tmp_path, pipeline_path).paths
        }
        assert terminals["mode=right"] == ("right_arm",)

    def test_a_join_whose_every_arm_is_untaken_is_itself_untaken(self, tmp_path):
        """bug-009: engine and simulator must agree on a converge join whose
        arms were all suppressed. The engine records the arms AND the join as
        skipped and completes the consumer with the join reference resolving
        empty; the simulator has to predict that same terminal, or the stub run
        it drives fails on a topology the engine handles fine."""
        terminals = {
            path.path_id: path.expected_terminals
            for path in enumerate_paths(tmp_path, self._pipeline(tmp_path)).paths
        }
        assert terminals["mode=right"] == ("consume",)

    def test_the_same_consumer_completes_once_that_producer_fires(self, tmp_path):
        """On the left trace ``left_join`` fires and the OTHER reference -- the
        untaken right arm -- is the vacuous one, so ``consume`` completes."""
        terminals = {
            path.path_id: path.expected_terminals
            for path in enumerate_paths(tmp_path, self._pipeline(tmp_path)).paths
        }
        assert terminals["mode=left"] == ("consume",)

    def test_an_unfired_branch_channel_blocks_its_own_target(self, tmp_path):
        """The branch mechanism itself: a reference to a routing node that
        COMPLETED on a different channel is never vacuous, so an arm reading an
        ordinary producer alongside its channel still runs on its arm only. A
        plain ``any(satisfied)`` gate would run every arm on every trace."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "context": {
                        "type": "script",
                        "script": "echo context",
                        "outputs": {"output": "stdout"},
                    },
                    "mode": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "input": {"raw_text": "${nodes.context.output}"},
                        "additional_context": "choose a branch",
                    },
                    "left_arm": {
                        "type": "script",
                        "script": "echo left",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.mode.left}",
                            "context": "${nodes.context.output}",
                        },
                    },
                    "right_arm": {
                        "type": "script",
                        "script": "echo right",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.mode.right}",
                            "context": "${nodes.context.output}",
                        },
                    },
                }
            ),
        )
        terminals = {
            path.path_id: path.expected_terminals
            for path in enumerate_paths(tmp_path, pipeline_path).paths
        }
        assert terminals["mode=left"] == ("left_arm",)
        assert terminals["mode=right"] == ("right_arm",)


class TestConditionalEdgeDecisionPoint:
    """REQ-EXTENSION-026 task-05: a deterministic edge condition's producer
    is a two-outcome (true/false) decision point, structurally the same as a
    `logic` node's chosen branch."""

    def test_true_and_false_outcomes_yield_distinct_terminals(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "echo produce",
                        "outputs": {"score": {"type": "number"}},
                    },
                    "consume_ok": {
                        "type": "script",
                        "script": "echo ok",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": {
                                "from": "${nodes.produce.score}",
                                "when": "nodes.produce.score > 5",
                            }
                        },
                    },
                    "consume_fallback": {
                        "type": "script",
                        "script": "echo fallback",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.produce.score}"},
                    },
                }
            ),
        )
        result = enumerate_paths(tmp_path, pipeline_path)
        by_value = {p.forced_value: p for p in result.paths}
        assert set(by_value) == {"true", "false"}
        assert all(p.forced_node_id == "produce" for p in result.paths)
        # True: both the conditioned and the unconditioned consumer complete.
        assert by_value["true"].expected_terminals == (
            "consume_fallback",
            "consume_ok",
        )
        # False: the conditioned consumer is suppressed; the unconditioned
        # sibling still completes.
        assert by_value["false"].expected_terminals == ("consume_fallback",)

    def test_decision_values_reports_true_false(self, tmp_path):
        _write_model_mapping(tmp_path)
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
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        assert decision_values(config)["produce"] == ["true", "false"]
        assert enumerate_paths(tmp_path, pipeline_path)  # sanity: still enumerable


class TestConditionalEdgeConvergeSuppression:
    """A false edge condition suppresses its consumer with the same
    `untaken` propagation an untaken `logic` arm gets through a converge
    join: the join still fires on its live arm, and anything past it is
    still reached."""

    def _pipeline(self, tmp_path):
        # `join`'s converge list must include at least one arm traced back to
        # a `logic` node's own branch channel (an unrelated engine.py
        # validation rule for converge joins) -- `mode`/`right_arm` supplies
        # that, always firing on `mode`'s single declared branch default, so
        # the edge condition under test can gate `left_arm` in isolation.
        _write_model_mapping(tmp_path)
        return _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "mode": {
                        "type": "agent_router",
                        "contract": "noop:pass",
                        "input": {"raw_text": "choose"},
                        "additional_context": "choose a branch",
                    },
                    "produce": {
                        "type": "script",
                        "script": "echo produce",
                        "outputs": {"score": {"type": "number"}},
                    },
                    "left_arm": {
                        "type": "script",
                        "script": "echo left",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": {
                                "from": "${nodes.produce.score}",
                                "when": "nodes.produce.score > 5",
                            }
                        },
                    },
                    "right_arm": {
                        "type": "script",
                        "script": "echo right",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.mode.go}"},
                    },
                    "join": {
                        "type": "merge",
                        "converge": ["left_arm.output", "right_arm.output"],
                    },
                    "consume": {
                        "type": "script",
                        "script": "echo consume",
                        "outputs": {"output": "stdout"},
                        "input": {"upstream_output": "${nodes.join.output}"},
                    },
                }
            ),
        )

    def test_join_still_fires_and_consumer_is_reached_when_condition_false(self, tmp_path):
        result = enumerate_paths(tmp_path, self._pipeline(tmp_path))
        by_value = {p.forced_value: p for p in result.paths}
        # `mode` contributes its own single-value decision (`go`, `right_arm`'s
        # only declared branch key) alongside `produce`'s true/false.
        assert set(by_value) == {"go", "true", "false"}
        assert by_value["true"].expected_terminals == ("consume",)
        # False: `left_arm` is suppressed and, with no other consumer of
        # `produce`, `produce` itself becomes a second sink -- but the join
        # still fires on `right_arm` and `consume` is still reached (the
        # propagation this test exists to prove).
        assert by_value["false"].expected_terminals == ("consume", "produce")
        # `go` leaves `produce` unforced, so it carries the stub's synthesized
        # placeholder (`0` for a number), which fails `score > 5` exactly as
        # the stubbed run's real value does: the same two sinks as `false`.
        assert by_value["go"].expected_terminals == ("consume", "produce")


class TestBoundedRetryDecisionPoint:
    """REQ-EXTENSION-026 task-05: a node-level `retry:` block contributes
    exactly two static outcomes (retried, exhausted) -- never one path per
    attempt -- and both predict the same downstream terminal, since a retry
    is not a branch over this node's own consumers."""

    def _pipeline(self, max_attempts: int) -> dict:
        return {
            "entry": {"type": "script", "script": "entry.sh", "outputs": {"output": "stdout"}},
            "decide": {
                "type": "script",
                "script": "decide.sh",
                "input": {"value": "${nodes.entry.output}"},
                "outputs": {"verdict": {"type": "string"}},
                "retry": {
                    "max_attempts": max_attempts,
                    "from": "entry",
                    "when": "nodes.decide.verdict == 'retry'",
                },
            },
            "downstream": {
                "type": "script",
                "script": "downstream.sh",
                "outputs": {"output": "stdout"},
                "input": {"value": "${nodes.decide.verdict}"},
            },
        }

    def test_retry_contributes_exactly_two_outcomes_with_the_same_terminal(self, tmp_path):
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(tmp_path, _minimal_pipeline(self._pipeline(max_attempts=3)))
        result = enumerate_paths(tmp_path, pipeline_path)
        assert len(result.paths) == 2
        by_value = {p.forced_value: p for p in result.paths}
        assert set(by_value) == {"retry-taken", "retry-exhausted"}
        assert all(p.forced_node_id == "decide" for p in result.paths)
        assert (
            by_value["retry-taken"].expected_terminals
            == by_value["retry-exhausted"].expected_terminals
            == ("downstream",)
        )

    def test_a_large_bound_does_not_multiply_the_path_count(self, tmp_path):
        """`enumerate_paths` is decision coverage: raising `max_attempts` from
        3 to 50 must not change the number of paths this retry contributes."""
        _write_model_mapping(tmp_path)
        pipeline_path = _write_pipeline(
            tmp_path, _minimal_pipeline(self._pipeline(max_attempts=50))
        )
        result = enumerate_paths(tmp_path, pipeline_path)
        assert len(result.paths) == 2
