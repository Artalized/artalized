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

"""A ``when`` gate accepts a conjunction of conditions (REQ-PIPELINE-142).

One grammar and one evaluation path serve the node ``when:``, the edge ``when``
and ``retry.when``. These tests pin the behaviors that could regress silently:
the grammar and its rejections, startup validation naming the failing clause,
the node gate's unchanged prune/continue semantics, a mixed ``config`` and
node-output conjunction on an edge and on ``retry.when``.
"""

import json
from pathlib import Path

import pytest

import tests._helpers as h
from artalized_pipeline.engine import PipelineStartupError, validate_pipeline_startup
from artalized_pipeline.identity import NodeRunStatus
from artalized_pipeline.when_expr import (
    WhenExpressionError,
    evaluate_when_expression,
    parse_when_expression,
    validate_when_expression,
)
from tests.test_bounded_retry_execution import _run_with_identity as _run_retry
from tests.test_bounded_retry_execution import _typed_or_plain
from tests.test_edge_conditions import _run_with_identity as _run_edge
from tests.test_when import _run, _write_config


@pytest.mark.parametrize(
    "raw,config,expected",
    [
        ("config.a && config.b", {"a": True, "b": True}, True),
        ("config.a && config.b", {"a": True, "b": False}, False),
        ("config.a && config.b", {"a": False, "b": True}, False),
        (
            "config.n >= 2 && config.mode == 'full' && config.on",
            {"n": 2, "mode": "full", "on": 1},
            True,
        ),
        (
            "config.n >= 2 && config.mode == 'full' && config.on",
            {"n": 2, "mode": "lite", "on": 1},
            False,
        ),
        # A combinator written inside a quoted literal is part of the literal.
        ("config.label == 'a && b' && config.on", {"label": "a && b", "on": True}, True),
        ("config.label == 'a || b'", {"label": "a || b"}, True),
    ],
)
def test_conjunction_holds_only_when_every_clause_holds(
    raw: str, config: dict, expected: bool
) -> None:
    parsed = parse_when_expression(raw)
    assert validate_when_expression(parsed, config) is None
    assert evaluate_when_expression(parsed, config) is expected


@pytest.mark.parametrize(
    "raw",
    [
        "config.a || config.b",
        "!config.a",
        "(config.a && config.b)",
        "config.a &&",
        "&& config.a",
        "config.a && && config.b",
    ],
)
def test_disjunction_negation_parentheses_and_empty_clauses_are_rejected(raw: str) -> None:
    with pytest.raises(WhenExpressionError):
        parse_when_expression(raw)


def test_a_failing_clause_is_named_by_its_own_text() -> None:
    parsed = parse_when_expression("config.known && config.absent == 3 && config.text == 1")
    reason = validate_when_expression(parsed, {"known": True, "text": "x"})
    assert reason is not None
    assert "'config.absent == 3'" in reason
    type_mismatch = validate_when_expression(parsed, {"known": True, "absent": 3, "text": "x"})
    assert type_mismatch is not None
    assert "'config.text == 1'" in type_mismatch


def test_a_malformed_clause_of_a_conjunction_names_clause_and_expression() -> None:
    with pytest.raises(WhenExpressionError) as exc:
        parse_when_expression("config.a && config.b ~ 2")
    assert "config.b ~ 2" in str(exc.value)
    assert "config.a && config.b ~ 2" in str(exc.value)


def test_unknown_key_in_a_later_clause_fails_startup_naming_node_and_clause(tmp_path: Path) -> None:
    _write_config(tmp_path, {"known": True})
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "a": {
                    "type": "script",
                    "script": "echo a",
                    "outputs": {"output": {"type": "string"}},
                },
                "b": {
                    "type": "script",
                    "script": "echo b",
                    "when": "config.known && config.missing == 1",
                    "input": {"x": "${nodes.a.output}"},
                },
            }
        ),
    )
    with pytest.raises(PipelineStartupError) as exc:
        validate_pipeline_startup(tmp_path, pipeline_path)
    assert "node 'b'" in str(exc.value)
    assert "config.missing == 1" in str(exc.value)


_GATED_CHAIN = {
    "a": {"type": "script", "script": "echo a", "outputs": {"output": {"type": "string"}}},
    "gated": {
        "type": "script",
        "script": "echo gated",
        "outputs": {"output": {"type": "string"}},
        "when": "config.first == true && config.second == 'yes'",
        "input": {"x": "${nodes.a.output}"},
    },
    "downstream": {
        "type": "script",
        "script": "echo downstream",
        "input": {"x": "${nodes.gated.output}"},
    },
}


@pytest.mark.parametrize(
    "config,runs",
    [
        ({"first": True, "second": "yes"}, True),
        ({"first": True, "second": "no"}, False),
        ({"first": False, "second": "yes"}, False),
    ],
)
def test_false_conjunction_prunes_exactly_like_a_false_single_gate(
    tmp_path: Path, config: dict, runs: bool
) -> None:
    by_id, executed = _run(tmp_path, "pipe-conj-prune", _GATED_CHAIN, config=config)
    expected = NodeRunStatus.COMPLETED if runs else NodeRunStatus.SKIPPED
    assert by_id["gated"]["status"] == expected.value
    assert by_id["downstream"]["status"] == expected.value
    assert ("gated" in executed) is runs


def test_false_conjunction_with_when_false_continue_skips_only_the_gated_node(
    tmp_path: Path,
) -> None:
    nodes = json.loads(json.dumps(_GATED_CHAIN))
    nodes["gated"]["when_false"] = "continue"
    by_id, executed = _run(
        tmp_path, "pipe-conj-continue", nodes, config={"first": True, "second": "no"}
    )
    assert by_id["gated"]["status"] == NodeRunStatus.SKIPPED.value
    assert by_id["downstream"]["status"] == NodeRunStatus.COMPLETED.value
    assert "gated" not in executed
    assert "downstream" in executed


def _edge_pipeline(when: str) -> dict:
    return {
        "produce": {
            "type": "script",
            "script": "echo produce",
            "outputs": {"score": {"type": "number"}},
        },
        "consumer": {
            "type": "script",
            "script": "echo consumer",
            "outputs": {"output": "stdout"},
            "input": {"upstream": {"from": "${nodes.produce.score}", "when": when}},
        },
    }


@pytest.mark.parametrize(
    "enabled,score,runs",
    [(True, 10, True), (False, 10, False), (True, 1, False)],
)
def test_edge_conjunction_mixes_config_and_node_output_clauses(
    tmp_path: Path, enabled: bool, score: int, runs: bool
) -> None:
    _write_config(tmp_path, {"enabled": enabled})
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(_edge_pipeline("config.enabled == true && nodes.produce.score > 5")),
    )

    def fake_execute(node, *args, **kwargs):
        if node.id == "produce":
            return json.dumps({"score": score}), None
        return _typed_or_plain(node, "ok"), None

    executed, by_id, _, _ = _run_edge(tmp_path, "pipe-conj-edge", pipeline_path, fake_execute)

    assert ("consumer" in executed) is runs
    expected = NodeRunStatus.COMPLETED if runs else NodeRunStatus.SKIPPED
    assert by_id["consumer"]["status"] == expected.value


def test_edge_conjunction_clause_on_another_producer_fails_startup(tmp_path: Path) -> None:
    _write_config(tmp_path, {"enabled": True})
    h.write_model_mapping(tmp_path)
    nodes = _edge_pipeline("config.enabled && nodes.other.score > 5")
    nodes["other"] = {
        "type": "script",
        "script": "echo other",
        "outputs": {"score": {"type": "number"}},
    }
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
    with pytest.raises(PipelineStartupError, match="same upstream node as 'from'"):
        validate_pipeline_startup(tmp_path, pipeline_path)


@pytest.mark.parametrize("retry_enabled,attempts", [(True, 2), (False, 1)])
def test_retry_conjunction_retries_only_while_every_clause_holds(
    tmp_path: Path, retry_enabled: bool, attempts: int
) -> None:
    _write_config(tmp_path, {"retry_enabled": retry_enabled})
    nodes = {
        "entry": {"type": "script", "script": "entry.sh", "outputs": {"output": "stdout"}},
        "decide": {
            "type": "script",
            "script": "decide.sh",
            "input": {"value": "${nodes.entry.output}"},
            "outputs": {"verdict": {"type": "string"}},
            "retry": {
                "max_attempts": 1,
                "from": "entry",
                "when": "config.retry_enabled == true && nodes.decide.verdict == 'retry'",
            },
        },
    }
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))

    def fake_execute(node, *args, **kwargs):
        if node.id == "decide":
            return json.dumps({"verdict": "retry"}), None
        return _typed_or_plain(node, "ok"), None

    executed, _by_id, _, _, _ = _run_retry(tmp_path, "pipe-conj-retry", pipeline_path, fake_execute)

    assert executed.count("decide") == attempts
