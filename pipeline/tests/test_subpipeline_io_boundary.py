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

"""Subpipeline I/O boundary: explicit inputs and outputs pass-through (REQ-PIPELINE-030).

Covers the AC-007 engine unit-test matrix: a subpipeline reads only its
declared inputs and cannot reach the parent's ``${pipeline.*}``; the parent
reads only the subpipeline's declared outputs; a mismatched output reference is
rejected at registration; nesting applies the same rules per level; an omitted
optional input falls back to its declared default; and an omitted required
input is rejected at registration.
"""

import json

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    SubpipelineExecutionError,
    load_pipeline_config,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import RunStatus
from artalized_pipeline.runner import (
    ScriptedFixture,
    clear_scripted_fixture,
    register_scripted_fixture,
)
from artalized_pipeline.stream import StreamRegistry


def _write_sub(workspace, name, body):
    """Write a named subpipeline YAML into ``.artalized/pipelines/``."""
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True, exist_ok=True)
    path = pipeline_dir / f"{name}.yaml"
    body = {"id": name, **body}
    path.write_text(yaml.dump({"pipeline": body}))
    return path


def _external(label="param"):
    """A declared external pipeline input with no default."""
    return {"type": "text", "label": label, "source": "external"}


def _echo_executor(outputs):
    """Return a fake ``execute_node`` that emits ``outputs[node.id]``."""

    def _execute(node, *args, **kwargs):
        return outputs.get(node.id, f"{node.id}-output"), None

    return _execute


def _scoped_executor(outputs):
    """Fake ``execute_node`` keyed by ``(pipeline id, node id)``.

    Lets a test give the parent and the subpipeline different outputs for nodes
    that deliberately share a short id.
    """

    def _execute(node, config, *args, **kwargs):
        return outputs.get((config.id, node.id), f"{node.id}-output"), None

    return _execute


def _run_server_driven(
    tmp_path,
    store,
    pipeline_path,
    executor,
    trigger_metadata=None,
    pipeline_id="test-pipeline",
):
    """Run a pipeline the way the server does: ``run_id`` AND ``identity_store``.

    This is the path that turns on ``record_node_runs`` and the
    ``trigger_metadata`` input source — neither of which the plain ``_run``
    helper reaches. Returns ``(run_id, identity_store)``.
    """
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
        trigger_metadata=(json.dumps(trigger_metadata) if trigger_metadata is not None else None),
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("artalized_pipeline.engine.execute_node", executor)
        run_pipeline(
            pipeline_id,
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )
    return run["id"], identity_store


def _run_server_driven_real_runner(
    tmp_path,
    store,
    pipeline_path,
    fixtures,
    pipeline_id="test-pipeline",
    registry=None,
    binding_profile=None,
):
    """Run server-style (``run_id`` + ``identity_store``) through the REAL runner.

    Unlike :func:`_run_server_driven`, ``execute_node`` is not stubbed, so an
    ``agent`` node dispatches into the runner's ``scripted`` ai_tool branch,
    which seeds the node's declared outputs into the variable store exactly
    where the real MCP server's ``write_output`` would — through the same
    identity values the engine hands the MCP config. That makes this the only
    helper in this module that can observe an agent node's output boundary.

    ``fixtures`` maps a RUNNING pipeline id to its :class:`ScriptedFixture`; a
    sub-run's running id is ``"<parent id>/<invocation node id>"``, not the
    subpipeline's own ``id:``.

    ``registry`` and ``binding_profile`` are the two runtime parameters the
    server supplies alongside ``run_id`` — the live-output stream registry and
    the trigger-time binding-profile override — so a test can observe whether
    they reach a sub-run (bug-008).

    Returns ``(run_id, identity_store)``.
    """
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    for fixture_pipeline_id, fixture in fixtures.items():
        register_scripted_fixture(fixture_pipeline_id, fixture)
    try:
        run_pipeline(
            pipeline_id,
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
            hitl_db_path=tmp_path / "state.db",
            registry=registry,
            binding_profile=binding_profile,
        )
    finally:
        for fixture_pipeline_id in fixtures:
            clear_scripted_fixture(fixture_pipeline_id)
    return run["id"], identity_store


def _run(tmp_path, store, pipeline_path, outputs, pipeline_id="test-pipeline", run_id="run-1"):
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("artalized_pipeline.engine.execute_node", _echo_executor(outputs))
        return run_pipeline(pipeline_id, pipeline_path, tmp_path, store, run_id=run_id)


class TestCallSiteInputParsing:
    """AC-001 / AC-001a / AC-001b: the three accepted call-site input forms."""

    def test_expression_and_literal_forms_parse_as_bindings(self, tmp_path):
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "inputs": {
                            "artifact": "${nodes.begin.output}",
                            "mode": "fast",
                            "retries": 3,
                        },
                    }
                }
            ),
        )

        cfg = load_pipeline_config(pipeline_path).nodes[0].pipeline_node_config

        assert cfg.inputs == {
            "artifact": "${nodes.begin.output}",
            "mode": "fast",
            "retries": "3",
        }
        assert cfg.defaults == {}

    def test_longhand_default_form_parses_as_default(self, tmp_path):
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "inputs": {"mode": {"default": "fast"}},
                    }
                }
            ),
        )

        cfg = load_pipeline_config(pipeline_path).nodes[0].pipeline_node_config

        assert cfg.inputs == {}
        assert cfg.defaults == {"mode": "fast"}
        assert cfg.bound_names == {"mode"}

    def test_longhand_rejects_unknown_key(self, tmp_path):
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "inputs": {"mode": {"value": "fast"}},
                    }
                }
            ),
        )

        with pytest.raises(PipelineStartupError, match="only 'default'"):
            load_pipeline_config(pipeline_path)


class TestOutputsBlockParsing:
    """AC-001 / AC-003a: the top-level ``outputs:`` declaration."""

    def test_shorthand_and_longhand_forms_parse(self, tmp_path):
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                outputs={
                    "verdict": "${nodes.step.output}",
                    "findings": {
                        "type": "list[string]",
                        "value": "${nodes.step.all_findings}",
                    },
                },
            ),
        )

        config = load_pipeline_config(pipeline_path)

        assert config.outputs["verdict"].type == "string"
        assert config.outputs["verdict"].value == "${nodes.step.output}"
        assert config.outputs["findings"].type == "list[string]"
        assert config.outputs["findings"].is_list is True

    def test_absent_outputs_block_is_valid(self, tmp_path):
        """A fire-and-forget subpipeline declares zero outputs."""
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline({"step": {"type": "script", "script": "echo ok"}}),
        )

        assert load_pipeline_config(pipeline_path).outputs == {}

    def test_unknown_declared_type_rejected(self, tmp_path):
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                outputs={"verdict": {"type": "timestamp", "value": "${nodes.step.output}"}},
            ),
        )

        with pytest.raises(PipelineStartupError, match="outputs.verdict.type"):
            load_pipeline_config(pipeline_path)

    def test_output_bound_to_unknown_node_rejected(self, tmp_path):
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {"step": {"type": "script", "script": "echo ok"}},
                outputs={"verdict": "${nodes.ghost.output}"},
            ),
        )

        with pytest.raises(PipelineStartupError, match="unknown node 'ghost'"):
            validate_pipeline_startup(tmp_path, pipeline_path)


class TestInputBoundary:
    """AC-002: the subpipeline sees its declared inputs and nothing else."""

    def test_subpipeline_reads_only_declared_inputs(self, tmp_path):
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "target",
            {
                "inputs": {"artifact": _external()},
                "variables": {"own": "local"},
                "outputs": {"seen": "${nodes.inner.value}"},
                "nodes": {
                    "inner": {
                        "type": "script",
                        "script": "echo inner",
                        "outputs": {"value": {"type": "string"}},
                        "input": {
                            "artifact": "${pipeline.artifact}",
                            "own": "${pipeline.own}",
                        },
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "seed": {
                        "type": "script",
                        "script": "echo seed",
                        "outputs": {"value": {"type": "string"}},
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.seed.value}"},
                        "inputs": {"artifact": "${nodes.seed.value}"},
                    },
                },
                variables={"secret": "parent-only"},
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")

        _run(
            tmp_path,
            store,
            pipeline_path,
            {
                "seed": json.dumps({"value": "seed-value"}),
                "inner": json.dumps({"value": "inner-value"}),
            },
        )

        # The sub-run's variables live in its OWN namespace, qualified by the
        # invocation node — never in the parent run's scope (bug-003).
        assert store.get_variable("run-1/sub", "nodes.inner.input", "artifact") == "seed-value"
        assert store.get_variable("run-1/sub", "nodes.inner.input", "own") == "local"
        assert store.get_variable("run-1", "nodes.inner.input", "artifact") is None

    def test_parent_scope_reference_inside_subpipeline_rejected(self, tmp_path):
        """The parent's variables are not ambient — referencing one fails startup."""
        h.write_model_mapping(tmp_path)
        sub_path = _write_sub(
            tmp_path,
            "target",
            {
                "nodes": {
                    "inner": {
                        "type": "script",
                        "script": "echo inner",
                        "input": {"leaked": "${pipeline.secret}"},
                    }
                },
            },
        )

        with pytest.raises(PipelineStartupError, match="pipeline.secret"):
            validate_pipeline_startup(tmp_path, sub_path)

    def test_optional_input_omitted_at_call_site_uses_declared_default(self, tmp_path):
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "target",
            {
                "inputs": {"mode": _external("Mode")},
                "outputs": {"seen": "${nodes.inner.value}"},
                "nodes": {
                    "inner": {
                        "type": "script",
                        "script": "echo inner",
                        "outputs": {"value": "stdout"},
                        "input": {"mode": "${pipeline.mode}"},
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                        "inputs": {"mode": {"default": "thorough"}},
                    },
                }
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")

        _run(tmp_path, store, pipeline_path, {"inner": json.dumps({"value": "inner-output"})})

        assert store.get_variable("run-1/sub", "nodes.inner.input", "mode") == "thorough"

    def test_required_input_omitted_at_call_site_rejected(self, tmp_path):
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "target",
            {
                "inputs": {"mode": _external("Mode")},
                "nodes": {
                    "inner": {
                        "type": "script",
                        "script": "echo inner",
                        "input": {"mode": "${pipeline.mode}"},
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError, match="requires input 'mode'"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_unresolvable_call_site_expression_rejected(self, tmp_path):
        """AC-004: a call-site binding must resolve in the parent's own scope."""
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "target",
            {
                "inputs": {"mode": _external("Mode")},
                "nodes": {
                    "inner": {
                        "type": "script",
                        "script": "echo inner",
                        "input": {"mode": "${pipeline.mode}"},
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                        "inputs": {"mode": "${pipeline.undeclared}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError, match="inputs.mode"):
            validate_pipeline_startup(tmp_path, pipeline_path)


class TestOutputBoundary:
    """AC-003 / AC-004: the parent reads only the subpipeline's declared outputs."""

    def test_declared_output_readable_by_downstream_parent_node(self, tmp_path):
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "target",
            {
                "outputs": {"verdict": "${nodes.inner.value}"},
                "nodes": {
                    "inner": {
                        "type": "script",
                        "script": "echo inner",
                        "outputs": {"value": "stdout"},
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "after": {
                        "type": "script",
                        "script": "echo after",
                        "input": {"verdict": "${nodes.sub.verdict}"},
                    },
                }
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")

        _run(tmp_path, store, pipeline_path, {"inner": json.dumps({"value": "PASS"})})

        assert store.get_variable("run-1", "nodes.sub.output", "verdict") == "PASS"
        assert store.get_variable("run-1", "nodes.after.input", "verdict") == "PASS"

    def test_undeclared_output_reference_rejected_at_registration(self, tmp_path):
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "target",
            {
                "outputs": {"verdict": "${nodes.inner.value}"},
                "nodes": {
                    "inner": {
                        "type": "script",
                        "script": "echo inner",
                        "outputs": {"value": "stdout"},
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "after": {
                        "type": "script",
                        "script": "echo after",
                        "input": {"score": "${nodes.sub.score}"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError, match="declares no output 'score'"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_undeclared_scope_key_not_exposed_to_parent(self, tmp_path):
        """Only the declared keys land in the invocation node's output scope."""
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "target",
            {
                "outputs": {"verdict": "${nodes.inner.value}"},
                "nodes": {
                    "inner": {
                        "type": "script",
                        "script": "echo inner",
                        "outputs": {"value": "stdout"},
                    },
                    "other": {
                        "type": "script",
                        "script": "echo other",
                        "input": {"upstream_output": "${nodes.inner.value}"},
                    },
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                }
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")

        _run(
            tmp_path,
            store,
            pipeline_path,
            {"inner": json.dumps({"value": "PASS"}), "other": "SIDE"},
        )

        exposed = store.list_variables("run-1", "nodes.sub.output")
        assert set(exposed) == {"verdict"}

    def test_implicit_output_channel_still_readable(self, tmp_path):
        """A pipeline node's own terminal output stays addressable as `.output`."""
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "target",
            {
                "nodes": {"inner": {"type": "script", "script": "echo inner"}},
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "after": {
                        "type": "script",
                        "script": "echo after",
                        "input": {"upstream_output": "${nodes.sub.output}"},
                    },
                }
            ),
        )

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.id == "test-pipeline"


class TestFanOutAggregatedOutputCrossesBoundary:
    """AC-003a: an aggregated fan-out output crosses the boundary unchanged."""

    def test_aggregated_list_reaches_the_parent(self, tmp_path):
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "target",
            {
                "outputs": {
                    "labels": {
                        "type": "list[string]",
                        "value": "${nodes.regions.collected}",
                    }
                },
                "nodes": {
                    "regions": {
                        "type": "fan-out",
                        "items": ["alpha", "beta"],
                        "outputs": {"collected": "${nodes.label.value}[]"},
                    },
                    "label": {
                        "type": "script",
                        "script": "echo label",
                        "outputs": {"value": "stdout"},
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.label.value}"},
                    },
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "after": {
                        "type": "script",
                        "script": "echo after",
                        "input": {"labels": "${nodes.sub.labels}"},
                    },
                }
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")

        _run(
            tmp_path,
            store,
            pipeline_path,
            {"label": json.dumps({"value": "labelled"})},
        )

        assert json.loads(store.get_variable("run-1", "nodes.sub.output", "labels")) == [
            "labelled",
            "labelled",
        ]

    def test_non_list_type_on_aggregated_binding_rejected(self, tmp_path):
        h.write_model_mapping(tmp_path)
        sub_path = _write_sub(
            tmp_path,
            "target",
            {
                "outputs": {"labels": {"type": "string", "value": "${nodes.regions.collected}"}},
                "nodes": {
                    "regions": {
                        "type": "fan-out",
                        "items": ["alpha"],
                        "outputs": {"collected": "${nodes.label.output}[]"},
                    },
                    "label": {
                        "type": "script",
                        "script": "echo label",
                        "input": {"upstream_output": "${nodes.regions.output}"},
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"upstream_output": "${nodes.label.output}"},
                    },
                },
            },
        )

        with pytest.raises(PipelineStartupError, match="declare 'list\\[<inner_type>\\]'"):
            validate_pipeline_startup(tmp_path, sub_path)


class TestNestedSubpipelines:
    """AC-007: the same boundary rules apply per nesting level."""

    def test_nested_invocation_applies_the_boundary_per_level(self, tmp_path):
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "leaf",
            {
                "inputs": {"token": _external("Token")},
                "outputs": {"echoed": "${nodes.emit.value}"},
                "nodes": {
                    "emit": {
                        "type": "script",
                        "script": "echo emit",
                        "outputs": {"value": "stdout"},
                        "input": {"token": "${pipeline.token}"},
                    }
                },
            },
        )
        _write_sub(
            tmp_path,
            "middle",
            {
                "inputs": {"carried": _external("Carried")},
                "outputs": {"relayed": "${nodes.deeper.echoed}"},
                "nodes": {
                    "deeper": {
                        "type": "pipeline",
                        "pipeline": "leaf",
                        "inputs": {"token": "${pipeline.carried}"},
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "seed": {
                        "type": "script",
                        "script": "echo seed",
                        "outputs": {"value": "stdout"},
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "middle",
                        "input": {"upstream_output": "${nodes.seed.value}"},
                        "inputs": {"carried": "${nodes.seed.value}"},
                    },
                    "after": {
                        "type": "script",
                        "script": "echo after",
                        "input": {"relayed": "${nodes.sub.relayed}"},
                    },
                }
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")

        _run(
            tmp_path,
            store,
            pipeline_path,
            {
                "seed": json.dumps({"value": "seed"}),
                "emit": json.dumps({"value": "leaf-value"}),
            },
        )

        # Each level gets its own namespace, qualified by the invocation node at
        # that level: parent -> `sub` -> `deeper` (bug-003).
        assert store.get_variable("run-1/sub/deeper", "nodes.emit.input", "token") == "seed"
        assert store.get_variable("run-1", "nodes.sub.output", "relayed") == "leaf-value"

    def test_inner_level_omitting_a_required_input_rejected(self, tmp_path):
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "leaf",
            {
                "inputs": {"token": _external("Token")},
                "nodes": {
                    "emit": {
                        "type": "script",
                        "script": "echo emit",
                        "input": {"token": "${pipeline.token}"},
                    }
                },
            },
        )
        middle_path = _write_sub(
            tmp_path,
            "middle",
            {
                "nodes": {"deeper": {"type": "pipeline", "pipeline": "leaf"}},
            },
        )

        with pytest.raises(PipelineStartupError, match="requires input 'token'"):
            validate_pipeline_startup(tmp_path, middle_path)


class TestFailureAttribution:
    """AC-005: a subpipeline failure names the inner failing node."""

    def test_envelope_carries_inner_node_identity_and_message(self, tmp_path):
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "target",
            {
                "nodes": {"boom": {"type": "script", "script": "exit 1"}},
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                }
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")

        def _failing(node, *args, **kwargs):
            if node.id == "boom":
                raise RuntimeError("static analysis crashed")
            return f"{node.id}-output", None

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr("artalized_pipeline.engine.execute_node", _failing)
            with pytest.raises(SubpipelineExecutionError) as excinfo:
                run_pipeline("test-pipeline", pipeline_path, tmp_path, store, run_id="run-1")

        envelope = excinfo.value.envelope()
        assert envelope["error"] == "subpipeline_failed"
        assert envelope["invocation_node"] == "sub"
        assert envelope["subpipeline"] == "target"
        assert envelope["inner_node"] == "boom"
        assert "static analysis crashed" in envelope["inner_message"]

    def test_invocation_node_failure_reason_records_the_envelope(self, tmp_path):
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "target",
            {
                "nodes": {"boom": {"type": "script", "script": "exit 1"}},
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                    },
                }
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")

        def _failing(node, *args, **kwargs):
            if node.id == "boom":
                raise RuntimeError("static analysis crashed")
            return f"{node.id}-output", None

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr("artalized_pipeline.engine.execute_node", _failing)
            with pytest.raises(SubpipelineExecutionError):
                run_pipeline("test-pipeline", pipeline_path, tmp_path, store, run_id="run-1")

        recorded = store.get_pipeline("test-pipeline")
        assert recorded["status"] == "failed"
        assert recorded["current_node"] == "sub"


class TestServerDrivenRuntimePath:
    """The boundary on the real runtime path: ``run_id`` AND ``identity_store``.

    The rest of this module drives ``run_pipeline`` with a ``run_id`` only, which
    leaves ``record_node_runs`` false and never reaches the ``trigger_metadata``
    input source. The server (and the demo) always supply both, and three
    defects lived exclusively behind that combination: the parent's trigger
    inputs leaking into the sub-scope (bug-001), the invocation node crashing
    with ``UnboundLocalError`` on completion (bug-002), and the two sides
    sharing one variable namespace (bug-003).
    """

    def test_parent_trigger_metadata_does_not_leak_into_subpipeline_scope(self, tmp_path):
        """bug-001: the sub-run must not read the PARENT run's trigger inputs."""
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "target",
            {
                "inputs": {"artifact": _external("Artifact")},
                "variables": {"environment": "sub-own-value"},
                "outputs": {"env_seen": "${pipeline.environment}"},
                "nodes": {
                    "inner": {
                        "type": "script",
                        "script": "echo inner",
                        "input": {
                            "env": "${pipeline.environment}",
                            "artifact": "${pipeline.artifact}",
                        },
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "seed": {
                        "type": "script",
                        "script": "echo seed",
                        "outputs": {"value": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.begin.output}",
                            "env": "${pipeline.environment}",
                        },
                    },
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.seed.value}"},
                        "inputs": {"artifact": "${nodes.seed.value}"},
                    },
                },
                variables={"environment": "parent-default"},
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")

        run_id, _ = _run_server_driven(
            tmp_path,
            store,
            pipeline_path,
            _scoped_executor({("test-pipeline", "seed"): json.dumps({"value": "seed-value"})}),
            trigger_metadata={"environment": "PARENT-TRIGGER-LEAK"},
        )

        # The parent still binds its own trigger inputs...
        assert store.get_variable(run_id, "nodes.seed.input", "env") == "PARENT-TRIGGER-LEAK"
        # ...but they stop at the boundary: the subpipeline sees its own
        # declared value, and only the call site's binding crosses over.
        assert store.get_variable(f"{run_id}/sub", "nodes.inner.input", "env") == "sub-own-value"
        assert store.get_variable(f"{run_id}/sub", "nodes.inner.input", "artifact") == "seed-value"
        assert store.get_variable(run_id, "nodes.sub.output", "env_seen") == "sub-own-value"

    def test_pipeline_node_completes_and_returns_outputs_to_the_parent(self, tmp_path):
        """bug-002: a `pipeline` node used to crash the run right after finishing."""
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "target",
            {
                "inputs": {"artifact": _external("Artifact")},
                "outputs": {"verdict": "${nodes.check.value}"},
                "nodes": {
                    "check": {
                        "type": "script",
                        "script": "echo check",
                        "outputs": {"value": "stdout"},
                        "input": {"artifact": "${pipeline.artifact}"},
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                        "inputs": {"artifact": "release-notes"},
                    },
                    "after": {
                        "type": "script",
                        "script": "echo after",
                        "input": {"verdict": "${nodes.sub.verdict}"},
                    },
                }
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")

        run_id, identity_store = _run_server_driven(
            tmp_path,
            store,
            pipeline_path,
            _scoped_executor({("target", "check"): json.dumps({"value": "PASS"})}),
        )

        # The invocation node reached a terminal COMPLETED node_run instead of
        # aborting the run with UnboundLocalError...
        statuses = {nr["node_id"]: nr["status"] for nr in identity_store.list_node_runs(run_id)}
        assert statuses["sub"] == "completed"
        # ...and the declared output crossed the boundary into the downstream
        # parent node, which only runs because the run survived.
        assert store.get_variable(run_id, "nodes.sub.output", "verdict") == "PASS"
        assert store.get_variable(run_id, "nodes.after.input", "verdict") == "PASS"
        assert statuses["after"] == "completed"
        assert store.get_pipeline("test-pipeline")["status"] == "complete"

    def test_colliding_node_ids_across_the_boundary_stay_isolated(self, tmp_path):
        """bug-003: a shared short id must not make either side see the other."""
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "target",
            {
                "inputs": {"artifact": _external("Artifact")},
                "outputs": {"verdict": "${nodes.check.value}"},
                "nodes": {
                    # Deliberately the same short id as the parent's node below.
                    "check": {
                        "type": "script",
                        "script": "echo check",
                        "outputs": {"value": "stdout"},
                        "input": {"src": "${pipeline.artifact}"},
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "check": {
                        "type": "script",
                        "script": "echo check",
                        "outputs": {"output": "stdout"},
                        "input": {
                            "upstream_output": "${nodes.begin.output}",
                            "src": "parent-source",
                        },
                    },
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.check.output}"},
                        "inputs": {"artifact": "sub-source"},
                    },
                    "after": {
                        "type": "script",
                        "script": "echo after",
                        "input": {"verdict": "${nodes.sub.verdict}"},
                    },
                }
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")

        run_id, _ = _run_server_driven(
            tmp_path,
            store,
            pipeline_path,
            _scoped_executor(
                {
                    ("test-pipeline", "check"): json.dumps({"output": "parent-verdict"}),
                    ("target", "check"): json.dumps({"value": "sub-verdict"}),
                }
            ),
        )

        # Each side's per-key values live in its own namespace; neither write
        # lands on the other's row.
        assert store.get_variable(run_id, "nodes.check.input", "src") == "parent-source"
        assert store.get_variable(f"{run_id}/sub", "nodes.check.input", "src") == "sub-source"
        # The subpipeline's `check` really ran (it is not skipped as "already
        # completed" just because the parent completed a node of that name).
        assert store.get_variable(run_id, "nodes.sub.output", "verdict") == "sub-verdict"
        # Each `check` node's own recorded RAW output (the typed-output JSON
        # payload -- REQ-PIPELINE-034 AC-010 requires a declared schema for a
        # node referenced via ".output", so the raw completed-node text is the
        # JSON blob, not the bare value) stays with its own run scope.
        assert store.get_node_output("test-pipeline", "check", run_id=run_id) == json.dumps(
            {"output": "parent-verdict"}
        )
        assert store.get_node_output(
            "test-pipeline/sub", "check", run_id=f"{run_id}/sub"
        ) == json.dumps({"value": "sub-verdict"})

    def test_declared_outputs_resolve_against_the_scope_the_sub_run_used(self, tmp_path):
        """arch-001: the return contract binds to the live sub-run scope.

        The subpipeline's `outputs:` and its own nodes read the same names.
        Resolving the outputs against a reconstruction of the sub-scope let the
        two disagree; resolving them inside the sub-run cannot.
        """
        h.write_model_mapping(tmp_path)
        _write_sub(
            tmp_path,
            "target",
            {
                "inputs": {
                    "artifact": _external("Artifact"),
                    "mode": {**_external("Mode"), "default": "declared-default"},
                },
                "variables": {"analyser": "static"},
                "outputs": {
                    "mode_seen": "${pipeline.mode}",
                    "analyser_seen": "${pipeline.analyser}",
                    "artifact_seen": "${pipeline.artifact}",
                },
                "nodes": {
                    "inner": {
                        "type": "script",
                        "script": "echo inner",
                        "input": {
                            "mode": "${pipeline.mode}",
                            "analyser": "${pipeline.analyser}",
                            "artifact": "${pipeline.artifact}",
                        },
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                        "inputs": {"artifact": "bound-artifact"},
                    },
                },
                variables={"mode": "parent-mode", "analyser": "parent-analyser"},
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")

        run_id, _ = _run_server_driven(
            tmp_path,
            store,
            pipeline_path,
            _scoped_executor({}),
            trigger_metadata={"mode": "PARENT-MODE-LEAK"},
        )

        for name in ("mode", "analyser", "artifact"):
            returned = store.get_variable(run_id, "nodes.sub.output", f"{name}_seen")
            resolved_inside = store.get_variable(f"{run_id}/sub", "nodes.inner.input", name)
            assert returned == resolved_inside, name
        assert store.get_variable(run_id, "nodes.sub.output", "mode_seen") == "declared-default"


class TestAgentNodeInsideSubpipeline:
    """bug-006: an agent node's MCP-written outputs must land in the sub-run scope.

    Every other server-driven case here puts only ``script`` nodes inside the
    subpipeline. A script node's typed outputs are parsed straight out of its own
    stdout blob, so the script path never touches the scope the MCP writes to and
    cannot see a divergence between the two. An ``agent`` node can: the engine
    collects its outputs from the variable store the MCP wrote into, so the
    sub-run's qualified variable namespace (bug-003) is only correct if the MCP
    identity contract is scoped to the same namespace.
    """

    def test_agent_output_inside_subpipeline_reaches_the_declared_outputs(self, tmp_path):
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "target", "default", {}, ai_tool="scripted")
        _write_sub(
            tmp_path,
            "target",
            {
                "inputs": {"artifact": _external("Artifact")},
                "outputs": {"summary": "${nodes.brain.summary}"},
                "nodes": {
                    "brain": {
                        "type": "agent",
                        "prompt": "Summarise the artifact.",
                        "input": {"artifact": "${pipeline.artifact}"},
                        "outputs": {"summary": {"type": "string"}},
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                        "inputs": {"artifact": "release-notes"},
                    },
                    "after": {
                        "type": "script",
                        "script": "echo after",
                        "input": {"summary": "${nodes.sub.summary}"},
                    },
                }
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")

        run_id, identity_store = _run_server_driven_real_runner(
            tmp_path,
            store,
            pipeline_path,
            {
                "test-pipeline/sub": ScriptedFixture(
                    agent_outputs={"brain": json.dumps({"summary": "AGENT-SUMMARY"})}
                )
            },
        )

        # The agent's write landed in the sub-run's own namespace, so the engine's
        # post-execution collection found it and the node completed instead of
        # burning its retry budget on a "required output is missing" failure.
        statuses = {nr["node_id"]: nr["status"] for nr in identity_store.list_node_runs(run_id)}
        assert statuses["brain"] == "completed"
        assert (
            store.get_variable(f"{run_id}/sub", "nodes.brain.output", "summary") == "AGENT-SUMMARY"
        )
        # ...and the value crossed the boundary through the declared `outputs:`
        # into the downstream parent node.
        assert store.get_variable(run_id, "nodes.sub.output", "summary") == "AGENT-SUMMARY"
        assert store.get_variable(run_id, "nodes.after.input", "summary") == "AGENT-SUMMARY"
        assert statuses["sub"] == "completed"
        assert store.get_pipeline("test-pipeline")["status"] == "complete"


class _RecordingRegistry(StreamRegistry):
    """A registry that keeps every chunk it is handed, then forwards it."""

    def __init__(self):
        super().__init__()
        self.chunks = []

    def emit(self, chunk):
        self.chunks.append(chunk)
        super().emit(chunk)


class TestNestedRunInheritsCallerRuntime:
    """bug-008: the nested run must receive the caller's runtime parameters.

    A sub-run shares the parent's ``run_id`` and is invoked from inside the
    parent's dispatch loop, so the two runtime parameters the server supplies for
    that run -- the live-output ``StreamRegistry`` and the trigger-time
    ``binding_profile`` override -- belong to the whole run tree. Dropping them
    at the invocation node left every node inside a subpipeline dark in the
    monitor and resolving its bindings against the wrong profile.
    """

    def test_nested_node_output_chunks_reach_the_callers_registry(self, tmp_path):
        _write_sub(
            tmp_path,
            "target",
            {
                "inputs": {"artifact": _external("Artifact")},
                "outputs": {"line": "${nodes.emit.line}"},
                "nodes": {
                    "emit": {
                        "type": "script",
                        "script": "echo NESTED-CHUNK",
                        "outputs": {"line": "stdout"},
                        "input": {"artifact": "${pipeline.artifact}"},
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                        "inputs": {"artifact": "release-notes"},
                    },
                }
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")
        registry = _RecordingRegistry()

        run_id, identity_store = _run_server_driven_real_runner(
            tmp_path,
            store,
            pipeline_path,
            {},
            registry=registry,
        )

        node_run_ids = {nr["node_id"]: nr["id"] for nr in identity_store.list_node_runs(run_id)}
        nested_chunks = [
            chunk for chunk in registry.chunks if chunk.node_run_id == node_run_ids["emit"]
        ]
        assert nested_chunks, (
            "no chunk from the node inside the subpipeline reached the registry; "
            f"recorded: {[c.node_run_id for c in registry.chunks]}"
        )
        assert "NESTED-CHUNK" in "".join(chunk.text for chunk in nested_chunks)
        # The chunk is tagged with the run the caller subscribed to -- a sub-run
        # shares the parent's run_id, so the monitor's (run_id, node_run_id)
        # subscription key matches without special-casing the boundary.
        assert nested_chunks[0].run_id == run_id

    def test_trigger_time_binding_profile_override_reaches_the_subpipeline(self, tmp_path):
        h.write_model_mapping(tmp_path)
        # Only the 'scripted' profile has a binding file. The subpipeline declares
        # a different profile as its own static default, so the run can only
        # succeed if the caller's override is what selects the binding.
        h.write_binding(tmp_path, "target", "scripted", {}, ai_tool="scripted")
        _write_sub(
            tmp_path,
            "target",
            {
                "binding_profile": "unbound",
                "inputs": {"artifact": _external("Artifact")},
                "outputs": {"summary": "${nodes.brain.summary}"},
                "nodes": {
                    "brain": {
                        "type": "agent",
                        "prompt": "Summarise the artifact.",
                        "input": {"artifact": "${pipeline.artifact}"},
                        "outputs": {"summary": {"type": "string"}},
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                        "inputs": {"artifact": "release-notes"},
                    },
                    "after": {
                        "type": "script",
                        "script": "echo after",
                        "input": {"summary": "${nodes.sub.summary}"},
                    },
                }
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")

        run_id, identity_store = _run_server_driven_real_runner(
            tmp_path,
            store,
            pipeline_path,
            {
                "test-pipeline/sub": ScriptedFixture(
                    agent_outputs={"brain": json.dumps({"summary": "PROFILED"})}
                )
            },
            binding_profile="scripted",
        )

        statuses = {nr["node_id"]: nr["status"] for nr in identity_store.list_node_runs(run_id)}
        assert statuses["brain"] == "completed"
        assert statuses["sub"] == "completed"
        assert store.get_variable(run_id, "nodes.sub.output", "summary") == "PROFILED"


class TestNodeRunVariableScope:
    """arch-002: a node run must expose the variable scope its I/O was written under.

    A sub-run's `node_runs` rows are recorded under the parent's bare `run_id`
    (they belong to the same run) while its variables live in the qualified
    `<run_id>/<invocation_key>` namespace (bug-003). Without the scope persisted
    on the row, no consumer of the public API can find a subpipeline node's
    resolved inputs or outputs -- the qualification was engine-internal knowledge
    handed out only over an env var at MCP spawn time.
    """

    def _run_parent_with_subpipeline(self, tmp_path):
        _write_sub(
            tmp_path,
            "target",
            {
                "inputs": {"artifact": _external("Artifact")},
                "outputs": {"line": "${nodes.inner.line}"},
                "nodes": {
                    "inner": {
                        "type": "script",
                        "script": "echo inner",
                        "outputs": {"line": "stdout"},
                        "input": {"artifact": "${pipeline.artifact}"},
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                        "inputs": {"artifact": "PARENT-VALUE"},
                    },
                }
            ),
        )
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")
        return _run_server_driven_real_runner(tmp_path, store, pipeline_path, {})

    def test_subpipeline_node_run_records_the_qualified_scope(self, tmp_path):
        run_id, identity_store = self._run_parent_with_subpipeline(tmp_path)

        scopes = {
            nr["node_id"]: nr["variable_scope"] for nr in identity_store.list_node_runs(run_id)
        }

        # A parent node's variables live in the bare run scope...
        assert scopes["begin"] == run_id
        assert scopes["sub"] == run_id
        # ...while the node inside the subpipeline names the qualified namespace
        # its inputs and outputs were actually written to.
        assert scopes["inner"] == f"{run_id}/sub"

    def test_recorded_scope_locates_the_nodes_resolved_inputs(self, tmp_path):
        run_id, identity_store = self._run_parent_with_subpipeline(tmp_path)
        store = h.make_store(tmp_path)

        inner = next(nr for nr in identity_store.list_node_runs(run_id) if nr["node_id"] == "inner")

        # The public contract: read the row's scope, then read the variables. This
        # is exactly what the server's `_attach_resolved_inputs` does, and it is
        # the only way a consumer outside the engine can find these values.
        assert store.list_variables(inner["variable_scope"], "nodes.inner.input") == {
            "artifact": "PARENT-VALUE"
        }
        # The bare run scope holds nothing for this node, which is what made the
        # Resolved Inputs panel permanently empty for every subpipeline node.
        assert store.list_variables(run_id, "nodes.inner.input") == {}


class TestForwardedBindingProfileIsValidatedAtStartup:
    """arch-003 / AC-009: the propagation contract is checked before any node runs.

    A trigger-time ``binding_profile`` override binds the whole run tree, so a
    subpipeline that has no binding file for that profile cannot run. The nested
    ``validate_pipeline_startup`` only executes when the invocation node is
    reached, which surfaced that configuration error mid-run -- after arbitrary
    parent work had already happened -- in violation of the TRD's "Fail Fast at
    Startup" principle. The parent's startup validation therefore resolves every
    reachable subpipeline's binding under the profile that will actually be in
    force.
    """

    def _write_parent_invoking_agent_subpipeline(self, tmp_path, callee_extra=None):
        _write_sub(
            tmp_path,
            "target",
            {
                **(callee_extra or {}),
                "inputs": {"artifact": _external("Artifact")},
                "outputs": {"summary": "${nodes.brain.summary}"},
                "nodes": {
                    "brain": {
                        "type": "agent",
                        "prompt": "Summarise the artifact.",
                        "input": {"artifact": "${pipeline.artifact}"},
                        "outputs": {"summary": {"type": "string"}},
                    }
                },
            },
        )
        return h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "target",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                        "inputs": {"artifact": "release-notes"},
                    },
                }
            ),
        )

    def test_missing_nested_binding_for_the_override_is_rejected_at_startup(self, tmp_path):
        h.write_model_mapping(tmp_path)
        # The subpipeline is perfectly registerable on its own: it has a binding
        # for the profile it declares. Only the run's profile is unbound.
        h.write_binding(tmp_path, "target", "default", {}, ai_tool="scripted")
        pipeline_path = self._write_parent_invoking_agent_subpipeline(tmp_path)

        with pytest.raises(PipelineStartupError) as excinfo:
            validate_pipeline_startup(tmp_path, pipeline_path, binding_profile="scripted")

        message = str(excinfo.value)
        # Structured enough to act on: which call site, which subpipeline, which
        # profile, and the exact file that would satisfy it.
        assert "'sub'" in message
        assert "'target'" in message
        assert "'scripted'" in message
        assert "does not provide binding profile 'scripted'" in message
        assert "it offers: default" in message

    def test_absent_override_resolves_every_pipeline_on_the_default_profile(self, tmp_path):
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "target", "default", {}, ai_tool="scripted")
        pipeline_path = self._write_parent_invoking_agent_subpipeline(tmp_path)

        config = validate_pipeline_startup(tmp_path, pipeline_path)

        assert config.binding_profile == "default"

    def test_a_callee_declaring_another_profile_is_not_resolved_on_it(self, tmp_path):
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "target", "declared", {}, ai_tool="scripted")
        pipeline_path = self._write_parent_invoking_agent_subpipeline(
            tmp_path, callee_extra={"binding_profile": "declared"}
        )

        with pytest.raises(PipelineStartupError) as excinfo:
            validate_pipeline_startup(tmp_path, pipeline_path)

        assert "does not provide binding profile 'default'" in str(excinfo.value)

    def test_bound_override_passes_startup_validation(self, tmp_path):
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "target", "scripted", {}, ai_tool="scripted")
        pipeline_path = self._write_parent_invoking_agent_subpipeline(tmp_path)

        config = validate_pipeline_startup(tmp_path, pipeline_path, binding_profile="scripted")

        assert config.binding_profile == "scripted"

    def test_missing_binding_deeper_in_the_tree_is_rejected_at_startup(self, tmp_path):
        """The override binds the WHOLE tree, so validation recurses per level."""
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "deep", "default", {}, ai_tool="scripted")
        _write_sub(
            tmp_path,
            "deep",
            {
                "inputs": {"artifact": _external("Artifact")},
                "outputs": {"summary": "${nodes.brain.summary}"},
                "nodes": {
                    "brain": {
                        "type": "agent",
                        "prompt": "Summarise the artifact.",
                        "input": {"artifact": "${pipeline.artifact}"},
                        "outputs": {"summary": {"type": "string"}},
                    }
                },
            },
        )
        _write_sub(
            tmp_path,
            "middle",
            {
                "inputs": {"artifact": _external("Artifact")},
                "outputs": {"summary": "${nodes.deeper.summary}"},
                "nodes": {
                    "deeper": {
                        "type": "pipeline",
                        "pipeline": "deep",
                        "inputs": {"artifact": "${pipeline.artifact}"},
                    }
                },
            },
        )
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "sub": {
                        "type": "pipeline",
                        "pipeline": "middle",
                        "input": {"upstream_output": "${nodes.begin.output}"},
                        "inputs": {"artifact": "release-notes"},
                    },
                }
            ),
        )

        with pytest.raises(PipelineStartupError) as excinfo:
            validate_pipeline_startup(tmp_path, pipeline_path, binding_profile="scripted")

        message = str(excinfo.value)
        assert "'deep'" in message
        assert "'scripted'" in message

    def test_the_run_refuses_to_start_instead_of_failing_mid_run(self, tmp_path):
        """No parent node may execute before the configuration error surfaces."""
        h.write_model_mapping(tmp_path)
        h.write_binding(tmp_path, "target", "default", {}, ai_tool="scripted")
        pipeline_path = self._write_parent_invoking_agent_subpipeline(tmp_path)
        store = h.make_store(tmp_path)
        h.register(store, "test-pipeline")
        identity_store = h.make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch("test-pipeline", "main")
        run = identity_store.create_run(
            pipeline_id="test-pipeline",
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        with pytest.raises(PipelineStartupError):
            run_pipeline(
                "test-pipeline",
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
                binding_profile="scripted",
            )

        # The failure is a startup refusal, not a mid-run subpipeline failure:
        # nothing executed, so no node run was ever recorded.
        assert identity_store.list_node_runs(run["id"]) == []
