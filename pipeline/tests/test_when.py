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

"""Tests for the declarative ``when`` gate (REQ-PIPELINE-021).

Covers the AC-005 matrix: per-operator truthy/falsy evaluation, single- and
multi-hop skip-and-prune, fail-fast on a missing config key, and fail-fast on a
comparison operand type mismatch.
"""

import json
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    load_pipeline_config,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import NodeRunStatus, RunStatus
from artalized_pipeline.output_schema import OutputField
from artalized_pipeline.runner import NodeExecutionError
from artalized_pipeline.when_expr import (
    NAMESPACE_CONFIG,
    NAMESPACE_NODES,
    WhenExpressionError,
    evaluate_node_when_expression,
    evaluate_when_expression,
    parse_when_expression,
    validate_node_when_expression,
    validate_when_expression,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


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


def _write_config(workspace: Path, data: dict) -> None:
    artalized_dir = workspace / ".artalized"
    artalized_dir.mkdir(parents=True, exist_ok=True)
    (artalized_dir / "config.json").write_text(json.dumps(data))


def _run(
    tmp_path: Path,
    pipeline_id: str,
    nodes: dict,
    config: dict,
):
    """Run a script-only pipeline with node_runs recording and return the rows.

    ``execute_node`` is patched to a no-op so the run is deterministic and the
    call log can be asserted (no skipped node's handler is invoked, AC-003).
    Returns ``(node_runs_by_id, executed_node_ids)``.
    """
    _write_config(tmp_path, config)
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes, id=pipeline_id))
    store = h.make_store(tmp_path)
    h.register(store, pipeline_id)
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)

    executed: list[str] = []

    def fake_execute(
        node,
        config,
        workspace_root,
        model_mapping,
        pipeline_id,
        predecessor_session_id=None,
        branch_keys=None,
        **kwargs,
    ):
        executed.append(node.id)
        return '{"output": "ok"}', None

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        run_pipeline(
            pipeline_id,
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )

    by_id = {nr["node_id"]: nr for nr in identity_store.list_node_runs(run["id"])}
    return by_id, executed


# ---------------------------------------------------------------------------
# Grammar / parsing (AC-001)
# ---------------------------------------------------------------------------


def test_parse_truthy_reference() -> None:
    expr = parse_when_expression("config.enabled").clauses[0]
    assert expr.key == "enabled"
    assert expr.operator is None
    assert expr.literal is None


@pytest.mark.parametrize("operator", ["==", "!=", ">", "<", ">=", "<="])
def test_parse_every_operator(operator: str) -> None:
    expr = parse_when_expression(f"config.threshold {operator} 5").clauses[0]
    assert expr.key == "threshold"
    assert expr.operator == operator
    assert expr.literal == 5
    assert expr.literal_kind == "number"


def test_parse_string_literal_requires_quotes() -> None:
    expr = parse_when_expression('config.env == "prod"').clauses[0]
    assert expr.literal == "prod"
    assert expr.literal_kind == "string"


def test_parse_boolean_literal() -> None:
    expr = parse_when_expression("config.flag == false").clauses[0]
    assert expr.literal is False
    assert expr.literal_kind == "boolean"


def test_parse_float_literal() -> None:
    expr = parse_when_expression("config.ratio >= 0.5").clauses[0]
    assert expr.literal == 0.5
    assert expr.literal_kind == "number"


@pytest.mark.parametrize(
    "raw",
    [
        "config.a || config.b",
        "config.a == 1 && config.b == 2 || config.c",
        "!config.a",
        "(config.a)",
        "config.a && (config.b)",
        "config.a &&",
    ],
)
def test_parse_rejects_combinators(raw: str) -> None:
    with pytest.raises(WhenExpressionError):
        parse_when_expression(raw)


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "enabled",  # missing config. prefix
        "config.",  # missing key
        "config.x ~ 1",  # unknown operator
        "config.x == prod",  # unquoted string literal
    ],
)
def test_parse_rejects_malformed(raw: str) -> None:
    with pytest.raises(WhenExpressionError):
        parse_when_expression(raw)


# ---------------------------------------------------------------------------
# Evaluation — truthy and falsy for each operator (AC-005)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "expr,config,expected",
    [
        # truthy reference
        ("config.on", {"on": True}, True),
        ("config.on", {"on": False}, False),
        ("config.count", {"count": 0}, False),
        ("config.count", {"count": 3}, True),
        ("config.name", {"name": ""}, False),
        ("config.name", {"name": "x"}, True),
        # ==
        ("config.n == 5", {"n": 5}, True),
        ("config.n == 5", {"n": 4}, False),
        # !=
        ("config.n != 5", {"n": 4}, True),
        ("config.n != 5", {"n": 5}, False),
        # >
        ("config.n > 5", {"n": 6}, True),
        ("config.n > 5", {"n": 5}, False),
        # <
        ("config.n < 5", {"n": 4}, True),
        ("config.n < 5", {"n": 5}, False),
        # >=
        ("config.n >= 5", {"n": 5}, True),
        ("config.n >= 5", {"n": 4}, False),
        # <=
        ("config.n <= 5", {"n": 5}, True),
        ("config.n <= 5", {"n": 6}, False),
        # string equality
        ('config.env == "prod"', {"env": "prod"}, True),
        ('config.env == "prod"', {"env": "dev"}, False),
        # boolean equality
        ("config.flag == true", {"flag": True}, True),
        ("config.flag == true", {"flag": False}, False),
    ],
)
def test_evaluate_truthy_and_falsy(expr: str, config: dict, expected: bool) -> None:
    parsed = parse_when_expression(expr)
    assert validate_when_expression(parsed, config) is None
    assert evaluate_when_expression(parsed, config) is expected


# ---------------------------------------------------------------------------
# Registration validation (AC-002 / AC-001a)
# ---------------------------------------------------------------------------


def test_validate_missing_key_is_registration_error(tmp_path: Path) -> None:
    _write_config(tmp_path, {"other": 1})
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
                    "when": "config.missing",
                    "input": {"x": "${nodes.a.output}"},
                },
            }
        ),
    )
    with pytest.raises(PipelineStartupError) as exc:
        validate_pipeline_startup(tmp_path, pipeline_path)
    message = str(exc.value)
    assert "field=when" in message
    assert "node 'b'" in message
    assert "missing" in message


def test_validate_type_mismatch_is_registration_error(tmp_path: Path) -> None:
    _write_config(tmp_path, {"threshold": "not-a-number"})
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
                    "when": "config.threshold > 5",
                    "input": {"x": "${nodes.a.output}"},
                },
            }
        ),
    )
    with pytest.raises(PipelineStartupError) as exc:
        validate_pipeline_startup(tmp_path, pipeline_path)
    message = str(exc.value)
    assert "field=when" in message
    assert "node 'b'" in message
    assert "type" in message


def test_validate_boolean_is_not_a_number(tmp_path: Path) -> None:
    # bool must not satisfy a numeric comparison operand (AC-001a).
    _write_config(tmp_path, {"threshold": True})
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
                    "when": "config.threshold > 5",
                    "input": {"x": "${nodes.a.output}"},
                },
            }
        ),
    )
    with pytest.raises(PipelineStartupError, match="field=when"):
        validate_pipeline_startup(tmp_path, pipeline_path)


def test_validate_accepts_matching_types(tmp_path: Path) -> None:
    _write_config(tmp_path, {"threshold": 10, "env": "prod", "flag": True})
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
                    "when": "config.threshold > 5",
                    "input": {"x": "${nodes.a.output}"},
                },
            }
        ),
    )
    config = validate_pipeline_startup(tmp_path, pipeline_path)
    node_b = next(n for n in config.nodes if n.id == "b")
    assert node_b.when is not None


def test_parse_error_surfaces_at_load(tmp_path: Path) -> None:
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "a": {
                    "type": "script",
                    "script": "echo a",
                    "when": "config.a || config.b",
                    "outputs": {"output": {"type": "string"}},
                },
            }
        ),
    )
    with pytest.raises(PipelineStartupError, match="combinator"):
        load_pipeline_config(pipeline_path)


# ---------------------------------------------------------------------------
# Runtime skip-and-prune (AC-003 / AC-004)
# ---------------------------------------------------------------------------


def test_falsy_gate_skips_node_and_single_downstream(tmp_path: Path) -> None:
    by_id, executed = _run(
        tmp_path,
        "pipe-when-single",
        {
            "a": {"type": "script", "script": "echo a", "outputs": {"output": {"type": "string"}}},
            "gated": {
                "type": "script",
                "script": "echo gated",
                "outputs": {"output": {"type": "string"}},
                "when": "config.enabled == true",
                "input": {"x": "${nodes.a.output}"},
            },
            "downstream": {
                "type": "script",
                "script": "echo downstream",
                "input": {"x": "${nodes.gated.output}"},
            },
            "sibling": {
                "type": "script",
                "script": "echo sibling",
                "input": {"x": "${nodes.a.output}"},
            },
        },
        config={"enabled": False},
    )
    assert by_id["a"]["status"] == NodeRunStatus.COMPLETED.value
    assert by_id["sibling"]["status"] == NodeRunStatus.COMPLETED.value
    assert by_id["gated"]["status"] == NodeRunStatus.SKIPPED.value
    assert by_id["downstream"]["status"] == NodeRunStatus.SKIPPED.value
    # No skipped node's handler ran.
    assert "gated" not in executed
    assert "downstream" not in executed
    assert set(executed) == {"a", "sibling"}


def test_falsy_gate_prunes_multi_hop_chain(tmp_path: Path) -> None:
    by_id, executed = _run(
        tmp_path,
        "pipe-when-multi",
        {
            "a": {"type": "script", "script": "echo a", "outputs": {"output": {"type": "string"}}},
            "gated": {
                "type": "script",
                "script": "echo gated",
                "outputs": {"output": {"type": "string"}},
                "when": "config.stage >= 3",
                "input": {"x": "${nodes.a.output}"},
            },
            "hop1": {
                "type": "script",
                "script": "echo hop1",
                "outputs": {"output": {"type": "string"}},
                "input": {"x": "${nodes.gated.output}"},
            },
            "hop2": {
                "type": "script",
                "script": "echo hop2",
                "input": {"x": "${nodes.hop1.output}"},
            },
        },
        config={"stage": 1},
    )
    assert by_id["gated"]["status"] == NodeRunStatus.SKIPPED.value
    assert by_id["hop1"]["status"] == NodeRunStatus.SKIPPED.value
    assert by_id["hop2"]["status"] == NodeRunStatus.SKIPPED.value
    assert executed == ["a"]


def test_truthy_gate_runs_node_and_downstream(tmp_path: Path) -> None:
    by_id, executed = _run(
        tmp_path,
        "pipe-when-truthy",
        {
            "a": {"type": "script", "script": "echo a", "outputs": {"output": {"type": "string"}}},
            "gated": {
                "type": "script",
                "script": "echo gated",
                "outputs": {"output": {"type": "string"}},
                "when": "config.enabled == true",
                "input": {"x": "${nodes.a.output}"},
            },
            "downstream": {
                "type": "script",
                "script": "echo downstream",
                "input": {"x": "${nodes.gated.output}"},
            },
        },
        config={"enabled": True},
    )
    assert by_id["gated"]["status"] == NodeRunStatus.COMPLETED.value
    assert by_id["downstream"]["status"] == NodeRunStatus.COMPLETED.value
    assert set(executed) == {"a", "gated", "downstream"}


def test_descendant_with_live_upstream_is_still_skipped(tmp_path: Path) -> None:
    # A node downstream of a skipped node is pruned even when it also has a live
    # upstream (AC-003: every transitive descendant of a skipped node is skipped).
    by_id, executed = _run(
        tmp_path,
        "pipe-when-join",
        {
            "a": {"type": "script", "script": "echo a", "outputs": {"output": {"type": "string"}}},
            "gated": {
                "type": "script",
                "script": "echo gated",
                "outputs": {"output": {"type": "string"}},
                "when": "config.enabled",
                "input": {"x": "${nodes.a.output}"},
            },
            "join": {
                "type": "script",
                "script": "echo join",
                # references both the (skipped) gated node and the (live) a node
                "input": {
                    "x": "${nodes.gated.output}",
                    "y": "${nodes.a.output}",
                },
            },
        },
        config={"enabled": False},
    )
    assert by_id["gated"]["status"] == NodeRunStatus.SKIPPED.value
    assert by_id["join"]["status"] == NodeRunStatus.SKIPPED.value
    assert "join" not in executed


def test_when_evaluated_exactly_once_per_gate(tmp_path: Path) -> None:
    _write_config(tmp_path, {"enabled": True})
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
                    "when": "config.enabled == true",
                    "input": {"x": "${nodes.a.output}"},
                },
            },
            id="pipe-when-once",
        ),
    )
    store = h.make_store(tmp_path)
    h.register(store, "pipe-when-once")
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch("pipe-when-once", "main")
    run = identity_store.create_run(
        pipeline_id="pipe-when-once",
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)

    def fake_execute(
        node,
        config,
        workspace_root,
        model_mapping,
        pipeline_id,
        predecessor_session_id=None,
        branch_keys=None,
        **kwargs,
    ):
        return '{"output": "ok"}', None

    with (
        patch(
            "artalized_pipeline.engine.evaluate_when_expression", wraps=evaluate_when_expression
        ) as spy,
        patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute),
    ):
        run_pipeline(
            "pipe-when-once",
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )
    assert spy.call_count == 1


def test_missing_config_file_is_registration_error(tmp_path: Path) -> None:
    # With no .artalized/config.json present, a referenced key is absent, so
    # registration fails fast (AC-002) rather than silently running the node.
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
                    "when": "config.enabled",
                    "input": {"x": "${nodes.a.output}"},
                },
            },
            id="pipe-when-noconfig",
        ),
    )
    with pytest.raises(PipelineStartupError, match="field=when"):
        validate_pipeline_startup(tmp_path, pipeline_path)


def test_a_reference_to_a_when_skipped_node_still_fails_fast(tmp_path: Path) -> None:
    """arch-003: a `when:` gate is static configuration, evaluated once at
    startup, so a reference to a node it gated off is a configuration error and
    must stay a fail-fast resolution failure -- only a runtime branch decision
    (which arm of a `logic` split ran) resolves a reference to an empty string.

    A subpipeline call site's ``inputs:`` bindings resolve in the parent's scope
    but are not DAG edges, so such a reference reaches the resolver instead of
    being pruned away with the gated node's descendants.
    """
    _write_config(tmp_path, {"enabled": False})
    h.write_model_mapping(tmp_path)
    nested_dir = tmp_path / ".artalized" / "pipelines"
    nested_dir.mkdir(parents=True, exist_ok=True)
    (nested_dir / "inner.yaml").write_text(
        yaml.dump(
            {
                "pipeline": {
                    "id": "inner",
                    "variables": {"artifact": "default-value"},
                    "nodes": {
                        "consumer": {
                            "type": "script",
                            "script": "echo ok",
                            "outputs": {"output": "stdout"},
                            "input": {"artifact": "${pipeline.artifact}"},
                        }
                    },
                }
            }
        )
    )
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
                "gated": {
                    "type": "script",
                    "script": "echo gated",
                    "outputs": {"output": "stdout"},
                    "when": "config.enabled == true",
                    "input": {"x": "${nodes.a.output}"},
                },
                "sub": {
                    "type": "pipeline",
                    "pipeline": "inner",
                    "input": {"upstream_output": "${nodes.a.output}"},
                    "inputs": {"artifact": "${nodes.gated.output}"},
                },
            },
            id="pipe-when-fail-fast",
        ),
    )
    store = h.make_store(tmp_path)
    h.register(store, "pipe-when-fail-fast")

    def fake_execute(
        node,
        config,
        workspace_root,
        model_mapping,
        pipeline_id,
        predecessor_session_id=None,
        branch_keys=None,
        **kwargs,
    ):
        return _typed_or_plain(node, f"output-of-{node.id}"), None

    with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
        with pytest.raises(NodeExecutionError, match="has no recorded output"):
            run_pipeline("pipe-when-fail-fast", pipeline_path, tmp_path, store)


# ---------------------------------------------------------------------------
# REQ-EXTENSION-034: the ``when`` gate resolves against the pipeline's own
# declared config settings (REQ-PIPELINE-055) before falling back to
# ``.artalized/config.json``.
# ---------------------------------------------------------------------------

_REPO_ROOT = Path(__file__).parent.parent.parent
_EXAMPLE_WHEN_PIPELINE = _REPO_ROOT / "packs" / "reference" / "pipelines" / "example-when.yaml"


def _write_pipeline_config_file(root: Path, settings: dict) -> None:
    """Write the sibling ``pipeline.config.json`` matching ``h.write_pipeline``'s
    fixed ``pipeline.yaml`` filename."""
    (root / "pipeline.config.json").write_text(json.dumps(settings))


def test_pipeline_declared_setting_satisfies_gate_absent_from_project_config(
    tmp_path: Path,
) -> None:
    """A key the pipeline declares needs no matching project config entry."""
    _write_pipeline_config_file(tmp_path, {"enabled": True})
    by_id, executed = _run(
        tmp_path,
        "pipe-when-declared-only",
        {
            "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
            "gated": {
                "type": "script",
                "script": "echo gated",
                "outputs": {"output": "stdout"},
                "when": "config.enabled == true",
                "input": {"x": "${nodes.a.output}"},
            },
        },
        config={},
    )
    assert by_id["gated"]["status"] == NodeRunStatus.COMPLETED.value
    assert "gated" in executed


def test_pipeline_declared_setting_shadows_same_named_project_key(
    tmp_path: Path,
) -> None:
    """A pipeline-declared setting wins over a same-named project config key."""
    _write_pipeline_config_file(tmp_path, {"enabled": True})
    by_id, executed = _run(
        tmp_path,
        "pipe-when-shadow",
        {
            "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
            "gated": {
                "type": "script",
                "script": "echo gated",
                "outputs": {"output": "stdout"},
                "when": "config.enabled == true",
                "input": {"x": "${nodes.a.output}"},
            },
        },
        # Project config disagrees; the pipeline's own value must win.
        config={"enabled": False},
    )
    assert by_id["gated"]["status"] == NodeRunStatus.COMPLETED.value
    assert "gated" in executed


def test_key_in_neither_source_fails_at_startup_naming_both(tmp_path: Path) -> None:
    """A key declared by neither the pipeline nor the project fails fast,
    naming both sources so an operator knows where to declare or set it."""
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "a": {"type": "script", "script": "echo a"},
                "b": {
                    "type": "script",
                    "script": "echo b",
                    "when": "config.missing",
                    "input": {"x": "${nodes.a.output}"},
                },
            }
        ),
    )
    with pytest.raises(PipelineStartupError) as exc:
        validate_pipeline_startup(tmp_path, pipeline_path)
    message = str(exc.value)
    assert "declared config settings" in message
    assert ".artalized/config.json" in message


def test_boolean_setting_compares_correctly_against_true_and_false(
    tmp_path: Path,
) -> None:
    """The declared string form (e.g. ``"True"``) is coerced back to a real
    boolean before the operand-type check runs (the string-coercion trap)."""
    _write_pipeline_config_file(tmp_path, {"flag": True})
    by_id, _ = _run(
        tmp_path,
        "pipe-when-bool-true",
        {
            "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
            "gated": {
                "type": "script",
                "script": "echo gated",
                "outputs": {"output": "stdout"},
                "when": "config.flag == true",
                "input": {"x": "${nodes.a.output}"},
            },
        },
        config={},
    )
    assert by_id["gated"]["status"] == NodeRunStatus.COMPLETED.value


def test_boolean_setting_false_does_not_satisfy_true_comparison(
    tmp_path: Path,
) -> None:
    _write_pipeline_config_file(tmp_path, {"flag": False})
    by_id, _ = _run(
        tmp_path,
        "pipe-when-bool-false",
        {
            "a": {"type": "script", "script": "echo a", "outputs": {"output": "stdout"}},
            "gated": {
                "type": "script",
                "script": "echo gated",
                "outputs": {"output": "stdout"},
                "when": "config.flag == true",
                "input": {"x": "${nodes.a.output}"},
            },
        },
        config={},
    )
    assert by_id["gated"]["status"] == NodeRunStatus.SKIPPED.value


def test_example_when_with_no_sibling_config_file_is_unchanged(tmp_path: Path) -> None:
    """``packs/reference/pipelines/example-when.yaml`` ships no sibling
    ``.config.json``, so its gate must keep resolving from
    ``.artalized/config.json`` exactly as before this change."""
    h.write_model_mapping(tmp_path)
    (tmp_path / ".artalized" / "config.json").write_text(
        json.dumps({"enable_optional_stage": False})
    )
    config = validate_pipeline_startup(tmp_path, _EXAMPLE_WHEN_PIPELINE)
    assert config.declared_config == {}
    optional_node = next(n for n in config.nodes if n.id == "optional")
    project_config = json.loads((tmp_path / ".artalized" / "config.json").read_text())
    assert evaluate_when_expression(optional_node.when, project_config) is False


# ---------------------------------------------------------------------------
# nodes.<id>.<key> operand namespace (REQ-EXTENSION-026 task-01)
# ---------------------------------------------------------------------------


def test_config_expression_still_parses_byte_identically() -> None:
    """A ``config.`` expression must parse exactly as before this change."""
    expr = parse_when_expression("config.flag == true").clauses[0]
    assert expr.namespace == NAMESPACE_CONFIG
    assert expr.node_id is None
    assert expr.key == "flag"
    assert expr.operator == "=="
    assert expr.literal is True


def test_bare_node_reference_parses_with_nodes_namespace() -> None:
    expr = parse_when_expression("nodes.decide.outcome").clauses[0]
    assert expr.namespace == NAMESPACE_NODES
    assert expr.node_id == "decide"
    assert expr.key == "outcome"
    assert expr.operator is None
    assert expr.literal is None


@pytest.mark.parametrize(
    "raw,operator,literal,literal_kind",
    [
        ("nodes.decide.score == 3", "==", 3, "number"),
        ("nodes.decide.score != 3", "!=", 3, "number"),
        ("nodes.decide.score > 3", ">", 3, "number"),
        ("nodes.decide.score < 3", "<", 3, "number"),
        ("nodes.decide.score >= 3", ">=", 3, "number"),
        ("nodes.decide.score <= 3", "<=", 3, "number"),
        ("nodes.decide.flag == true", "==", True, "boolean"),
        ("nodes.decide.flag == false", "==", False, "boolean"),
        ("nodes.decide.label == 'approved'", "==", "approved", "string"),
        ('nodes.decide.label == "approved"', "==", "approved", "string"),
    ],
)
def test_node_expression_every_operator_and_literal_kind(
    raw: str, operator: str, literal: object, literal_kind: str
) -> None:
    expr = parse_when_expression(raw).clauses[0]
    assert expr.namespace == NAMESPACE_NODES
    assert expr.node_id == "decide"
    assert expr.operator == operator
    assert expr.literal == literal
    assert expr.literal_kind == literal_kind


@pytest.mark.parametrize(
    "raw",
    [
        "nodes..key",
        "nodes.decide",
        "nodes.decide.",
        "nodes.1decide.key",
        "nodes.decide.key ~~ 3",
        "nodes.decide.key == unquoted",
    ],
)
def test_malformed_node_references_are_rejected(raw: str) -> None:
    with pytest.raises(WhenExpressionError):
        parse_when_expression(raw)


def test_disjunction_still_rejected_for_node_expressions() -> None:
    with pytest.raises(WhenExpressionError, match="combinator"):
        parse_when_expression("nodes.a.x || nodes.b.y")


def test_validate_node_expression_unknown_key_is_reported() -> None:
    expr = parse_when_expression("nodes.decide.missing")
    schema = {"outcome": OutputField(type="enum", values=("approve", "reject"))}
    reason = validate_node_when_expression(expr, schema)
    assert reason is not None
    assert "missing" in reason
    assert "not a declared output" in reason


def test_validate_node_expression_type_mismatch_is_reported() -> None:
    expr = parse_when_expression("nodes.decide.score == 'high'")
    schema = {"score": OutputField(type="number")}
    reason = validate_node_when_expression(expr, schema)
    assert reason is not None
    assert "operand types must be compatible" in reason


def test_validate_node_expression_enum_field_accepts_string_literal() -> None:
    expr = parse_when_expression("nodes.decide.outcome == 'approve'")
    schema = {"outcome": OutputField(type="enum", values=("approve", "reject"))}
    assert validate_node_when_expression(expr, schema) is None


@pytest.mark.parametrize(
    "raw,resolved_value,expected",
    [
        ("nodes.decide.score == 3", 3, True),
        ("nodes.decide.score == 3", 4, False),
        ("nodes.decide.score != 3", 4, True),
        ("nodes.decide.score > 3", 4, True),
        ("nodes.decide.score < 3", 4, False),
        ("nodes.decide.score >= 3", 3, True),
        ("nodes.decide.score <= 3", 3, True),
        ("nodes.decide.outcome == 'approve'", "approve", True),
        ("nodes.decide.outcome == 'approve'", "reject", False),
        ("nodes.decide.flag == true", True, True),
        ("nodes.decide.flag == true", False, False),
    ],
)
def test_evaluate_node_expression_operators(
    raw: str, resolved_value: object, expected: bool
) -> None:
    expr = parse_when_expression(raw)
    assert evaluate_node_when_expression(expr, lambda _node_id, _key: resolved_value) is expected


@pytest.mark.parametrize(
    "raw,resolved_value,expected",
    [
        ("nodes.decide.outcome", "approve", True),
        ("nodes.decide.outcome", "", False),
        ("nodes.decide.score", 0, False),
        ("nodes.decide.score", 1, True),
        ("nodes.decide.flag", True, True),
        ("nodes.decide.flag", False, False),
    ],
)
def test_evaluate_node_expression_bare_truthiness(
    raw: str, resolved_value: object, expected: bool
) -> None:
    """A bare ``nodes.<id>.<key>`` reference is a truthiness test of the
    resolved typed value, defined explicitly for string/number/boolean."""
    expr = parse_when_expression(raw)
    assert evaluate_node_when_expression(expr, lambda _node_id, _key: resolved_value) is expected
