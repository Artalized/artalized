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

"""Declaration-layer tests for the two REQ-EXTENSION-026 constructs.

Covers schema/model/parse/startup-validation only (task-02): the
deterministic per-edge condition (``input: {from, when}``) and the
node-level bounded ``retry:`` block. Runtime evaluation (task-03/task-04) is
out of scope here.
"""

from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    _build_adjacency,
    _compute_parallel_levels,
    _detect_cycle,
    _producers_by_consumer,
    load_pipeline_config,
    topological_order,
    validate_pipeline_startup,
)

_write_pipeline = h.write_pipeline
_minimal_pipeline = h.minimal_pipeline


def _nested_fan_out_pipeline_with_retry(deciding_node: str, from_node: str) -> dict:
    """Return a pipeline with a nested fan-out and one ``retry:`` block.

    ``before -> outer [work -> inner [deep_work -> deep_decide] -> inner_sync ->
    branch_decide] -> outer_sync -> after_decide``, where the brackets enclose
    the branch scope of the fan-out in front of them.
    """

    def script(upstream: str | None) -> dict:
        node: dict = {
            "type": "script",
            "script": "x.sh",
            "outputs": {"verdict": {"type": "string"}},
        }
        if upstream is not None:
            node["input"] = {"value": f"${{nodes.{upstream}}}"}
        return node

    def fan_out(upstream: str) -> dict:
        return {
            "type": "fan-out",
            "items": ["a", "b"],
            "input": {"value": f"${{nodes.{upstream}}}"},
        }

    def merge(upstream: str) -> dict:
        return {"type": "merge", "input": {"value": f"${{nodes.{upstream}}}"}}

    nodes = {
        "before": script(None),
        "outer": fan_out("before.verdict"),
        "work": script("outer.output"),
        "inner": fan_out("work.verdict"),
        "deep_work": script("inner.output"),
        "deep_decide": script("deep_work.verdict"),
        "inner_sync": merge("deep_decide.verdict"),
        "branch_decide": script("inner_sync.output"),
        "outer_sync": merge("branch_decide.verdict"),
        "after_decide": script("outer_sync.output"),
    }
    nodes[deciding_node]["retry"] = {
        "max_attempts": 1,
        "from": from_node,
        "when": f"nodes.{deciding_node}.verdict == 'retry'",
    }
    return _minimal_pipeline(nodes)


class TestEdgeConditionParsing:
    def test_object_form_parses_from_and_when(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "x.sh",
                        "outputs": {"decision": {"type": "string"}},
                    },
                    "consume": {
                        "type": "script",
                        "script": "y.sh",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "value": {
                                "from": "${nodes.produce.decision}",
                                "when": "nodes.produce.decision == 'go'",
                            }
                        },
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        consume = next(n for n in config.nodes if n.id == "consume")
        assert consume.input_map["value"] == "${nodes.produce.decision}"
        assert consume.input_conditions["value"].raw == "nodes.produce.decision == 'go'"

    def test_plain_string_form_still_accepted(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "x.sh",
                        "outputs": {"output": "stdout"},
                    },
                    "consume": {
                        "type": "script",
                        "script": "y.sh",
                        "outputs": {"output": "stdout"},
                        "input": {"value": "${nodes.produce.output}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        consume = next(n for n in config.nodes if n.id == "consume")
        assert consume.input_conditions == {}

    def test_object_form_without_from_is_rejected(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "x.sh",
                        "outputs": {"output": "stdout"},
                    },
                    "consume": {
                        "type": "script",
                        "script": "y.sh",
                        "outputs": {"output": "stdout"},
                        "input": {"value": {"when": "nodes.produce.decision == 'go'"}},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError):
            load_pipeline_config(pipeline_path, workspace_root=tmp_path)

    def test_edge_condition_referencing_unknown_output_is_rejected(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "x.sh",
                        "outputs": {"decision": {"type": "string"}},
                    },
                    "consume": {
                        "type": "script",
                        "script": "y.sh",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "value": {
                                "from": "${nodes.produce.decision}",
                                "when": "nodes.produce.nonexistent == 'go'",
                            }
                        },
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "not a declared output" in str(exc_info.value)

    def test_edge_condition_type_mismatch_is_rejected(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "x.sh",
                        "outputs": {"decision": {"type": "number"}},
                    },
                    "consume": {
                        "type": "script",
                        "script": "y.sh",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "value": {
                                "from": "${nodes.produce.decision}",
                                "when": "nodes.produce.decision == 'go'",
                            }
                        },
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "compares" in str(exc_info.value)

    def test_edge_condition_naming_a_different_node_than_from_is_rejected(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "produce": {
                        "type": "script",
                        "script": "x.sh",
                        "outputs": {"decision": {"type": "string"}},
                    },
                    "other": {
                        "type": "script",
                        "script": "z.sh",
                        "outputs": {"decision": {"type": "string"}},
                    },
                    "consume": {
                        "type": "script",
                        "script": "y.sh",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "value": {
                                "from": "${nodes.produce.decision}",
                                "when": "nodes.other.decision == 'go'",
                            }
                        },
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "must reference the same upstream node" in str(exc_info.value)


class TestRetryConfigParsing:
    def test_valid_retry_block_parses(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "entry": {"type": "script", "script": "x.sh", "outputs": {"output": "stdout"}},
                    "decide": {
                        "type": "script",
                        "script": "y.sh",
                        "input": {"value": "${nodes.entry.output}"},
                        "outputs": {"verdict": {"type": "string"}},
                        "retry": {
                            "max_attempts": 3,
                            "from": "entry",
                            "when": "nodes.decide.verdict == 'retry'",
                        },
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        decide = next(n for n in config.nodes if n.id == "decide")
        assert decide.retry.max_attempts == 3
        assert decide.retry.from_node == "entry"

    def test_max_attempts_zero_is_legal(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "entry": {"type": "script", "script": "x.sh", "outputs": {"output": "stdout"}},
                    "decide": {
                        "type": "script",
                        "script": "y.sh",
                        "input": {"value": "${nodes.entry.output}"},
                        "outputs": {"verdict": {"type": "string"}},
                        "retry": {
                            "max_attempts": 0,
                            "from": "entry",
                            "when": "nodes.decide.verdict == 'retry'",
                        },
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert next(n for n in config.nodes if n.id == "decide").retry.max_attempts == 0

    def test_negative_max_attempts_is_rejected(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "entry": {"type": "script", "script": "x.sh", "outputs": {"output": "stdout"}},
                    "decide": {
                        "type": "script",
                        "script": "y.sh",
                        "input": {"value": "${nodes.entry.output}"},
                        "outputs": {"verdict": {"type": "string"}},
                        "retry": {
                            "max_attempts": -1,
                            "from": "entry",
                            "when": "nodes.decide.verdict == 'retry'",
                        },
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "non-negative integer" in str(exc_info.value)

    def test_from_naming_unknown_node_is_rejected(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "entry": {"type": "script", "script": "x.sh", "outputs": {"output": "stdout"}},
                    "decide": {
                        "type": "script",
                        "script": "y.sh",
                        "input": {"value": "${nodes.entry.output}"},
                        "outputs": {"verdict": {"type": "string"}},
                        "retry": {
                            "max_attempts": 1,
                            "from": "does-not-exist",
                            "when": "nodes.decide.verdict == 'retry'",
                        },
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "unknown node" in str(exc_info.value)

    def test_from_naming_a_non_ancestor_is_rejected(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "entry": {"type": "script", "script": "x.sh", "outputs": {"output": "stdout"}},
                    "sibling": {
                        "type": "script",
                        "script": "s.sh",
                        "outputs": {"output": "stdout"},
                    },
                    "decide": {
                        "type": "script",
                        "script": "y.sh",
                        "input": {"value": "${nodes.entry.output}"},
                        "outputs": {"verdict": {"type": "string"}},
                        "retry": {
                            "max_attempts": 1,
                            "from": "sibling",
                            "when": "nodes.decide.verdict == 'retry'",
                        },
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "must be an ancestor" in str(exc_info.value)

    def test_when_referencing_a_different_node_is_rejected(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "entry": {
                        "type": "script",
                        "script": "x.sh",
                        "outputs": {"verdict": {"type": "string"}},
                    },
                    "decide": {
                        "type": "script",
                        "script": "y.sh",
                        "input": {"value": "${nodes.entry.verdict}"},
                        "outputs": {"verdict": {"type": "string"}},
                        "retry": {
                            "max_attempts": 1,
                            "from": "entry",
                            "when": "nodes.entry.verdict == 'retry'",
                        },
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "own outputs" in str(exc_info.value)

    def test_retry_on_node_with_no_declared_outputs_is_rejected(self, tmp_path: Path):
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "entry": {"type": "script", "script": "x.sh", "outputs": {"output": "stdout"}},
                    "decide": {
                        # Deliberately declares no outputs: that absence is what
                        # the retry validation must reject.
                        "type": "script",
                        "script": "y.sh",
                        "input": {"value": "${nodes.entry.output}"},
                        "retry": {
                            "max_attempts": 1,
                            "from": "entry",
                            "when": "nodes.decide.verdict == 'retry'",
                        },
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "no declared outputs" in str(exc_info.value)

    @pytest.mark.parametrize(
        ("deciding_node", "from_node"),
        [
            pytest.param("branch_decide", "outer", id="enclosing-fan-out"),
            pytest.param("branch_decide", "before", id="step-before-the-fan-out"),
            pytest.param("after_decide", "work", id="step-inside-a-fan-out-from-outside"),
            pytest.param("deep_decide", "work", id="outer-branch-step-from-nested-branch"),
            pytest.param("branch_decide", "deep_work", id="nested-branch-step-from-outer-branch"),
        ],
    )
    def test_from_outside_the_branch_scope_is_rejected(
        self, tmp_path: Path, deciding_node: str, from_node: str
    ):
        pipeline_path = _write_pipeline(
            tmp_path, _nested_fan_out_pipeline_with_retry(deciding_node, from_node)
        )

        with pytest.raises(PipelineStartupError) as exc_info:
            validate_pipeline_startup(tmp_path, pipeline_path)

        message = str(exc_info.value)
        assert f"node '{deciding_node}': 'retry.from' node '{from_node}'" in message
        assert "same fan-out branch scope" in message

    @pytest.mark.parametrize(
        ("deciding_node", "from_node"),
        [
            pytest.param("branch_decide", "work", id="same-branch"),
            pytest.param("deep_decide", "deep_work", id="same-nested-branch"),
            pytest.param("after_decide", "outer", id="fan-out-from-after-its-merge"),
            pytest.param("branch_decide", "inner", id="nested-fan-out-from-after-its-merge"),
        ],
    )
    def test_from_within_the_branch_scope_is_accepted(
        self, tmp_path: Path, deciding_node: str, from_node: str
    ):
        pipeline_path = _write_pipeline(
            tmp_path, _nested_fan_out_pipeline_with_retry(deciding_node, from_node)
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        retry = next(node for node in config.nodes if node.id == deciding_node).retry
        assert retry.from_node == from_node


class TestEdgeViewsAgreeWithBothConstructs:
    def test_four_edge_views_agree_on_a_pipeline_with_both_constructs(self, tmp_path: Path):
        # The retry back-edge is not expressed via input_map/converge, so it
        # never participates in these four views; both constructs coexist
        # here with no cycle and no view disagreement.
        pipeline_path = _write_pipeline(
            tmp_path,
            _minimal_pipeline(
                {
                    "entry": {
                        "type": "script",
                        "script": "x.sh",
                        "outputs": {"decision": {"type": "string"}},
                    },
                    "decide": {
                        "type": "script",
                        "script": "y.sh",
                        "input": {
                            "value": {
                                "from": "${nodes.entry.decision}",
                                "when": "nodes.entry.decision == 'go'",
                            }
                        },
                        "outputs": {"verdict": {"type": "string"}},
                        "retry": {
                            "max_attempts": 2,
                            "from": "entry",
                            "when": "nodes.decide.verdict == 'retry'",
                        },
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert _detect_cycle(config) == []
        adjacency = _build_adjacency(config)
        producers = _producers_by_consumer(config)
        for consumer, produced_by in producers.items():
            for producer_id in produced_by:
                assert consumer in adjacency[producer_id]
        order = [n.id for n in topological_order(config)]
        assert order.index("entry") < order.index("decide")
        levels = _compute_parallel_levels(config)
        flattened = [n_id for level in levels for n_id in level]
        assert flattened.index("entry") < flattened.index("decide")
