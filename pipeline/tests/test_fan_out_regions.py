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

"""Per-branch fan-out region execution and explicit aggregation (REQ-PIPELINE-031).

Covers the AC-007 engine unit-test matrix: in-branch reference resolves to the
per-branch value; outside/sibling references are rejected at registration;
aggregated outputs preserve branch order; nested fan-out ``as:`` aliases
disambiguate; and ``partial_success`` produces a positionally-aligned
``<name>_errors`` list.
"""

import json

import pytest
import yaml

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    _dynamic_items_source,
    _resolve_dynamic_items,
    _split_dynamic_items,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.engine_config import EngineConfig
from artalized_pipeline.identity import RunStatus
from artalized_pipeline.models import FanOutConfig, NodeType, PipelineNode
from artalized_pipeline.runner import NodeExecutionError
from artalized_pipeline.state import SQLiteStateStore


def _run(tmp_path, nodes, pipeline_id, fake_execute):
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
    store = h.make_store(tmp_path)
    h.register(store, pipeline_id)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("artalized_pipeline.engine.execute_node", fake_execute)
        run_pipeline(pipeline_id, pipeline_path, tmp_path, store)
    return store


def _run_with_identity(tmp_path, nodes, pipeline_id, fake_execute):
    """Run the way the server does: real ``run_id`` + ``identity_store``.

    REQ-PIPELINE-062 AC-003: this is the path that turns on
    ``record_node_runs``, needed to assert that an interior ``agent`` node's
    ``node_runs`` row is created per branch rather than collapsing onto one
    shared row. Returns ``(store, identity_store, run_id)``.
    """
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
    store = h.make_store(tmp_path)
    h.register(store, pipeline_id)
    identity_store = h.make_identity_store(tmp_path)
    branch = identity_store.get_or_create_branch(pipeline_id, "main")
    run = identity_store.create_run(
        pipeline_id=pipeline_id,
        branch_id=branch["id"],
        trigger_source="api",
        dag_snapshot_id="snap-test",
    )
    identity_store.transition_run(run["id"], RunStatus.RUNNING)
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("artalized_pipeline.engine.execute_node", fake_execute)
        run_pipeline(
            pipeline_id,
            pipeline_path,
            tmp_path,
            store,
            run_id=run["id"],
            identity_store=identity_store,
        )
    return store, identity_store, run["id"]


def _write_sub_pipeline(workspace, name, body):
    """Write a named subpipeline YAML into ``.artalized/pipelines/``."""
    pipeline_dir = workspace / ".artalized" / "pipelines"
    pipeline_dir.mkdir(parents=True, exist_ok=True)
    path = pipeline_dir / f"{name}.yaml"
    path.write_text(yaml.dump({"pipeline": {"id": name, **body}}))
    return path


class TestAggregationSchema:
    def test_startup_accepts_fan_out_outputs_and_as_alias(self, tmp_path):
        """AC-001 / AC-005: a fan-out with outputs aggregation and as: validates."""
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "begin": {"type": "start", "run_lane": "main"},
                    "regions": {
                        "type": "fan-out",
                        "items": ["a", "b"],
                        "as": "region",
                        "outputs": {"collected": "${nodes.work.output}[]"},
                        "input": {"u": "${nodes.begin.output}"},
                    },
                    "work": {
                        "type": "script",
                        "script": "echo",
                        "input": {
                            "src": "${nodes.regions.output}",
                            "item": "${item.value}",
                        },
                        "outputs": {"output": "stdout"},
                    },
                    "sync": {
                        "type": "merge",
                        "input": {"u": "${nodes.work.output}"},
                    },
                }
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        region = config.fan_out_regions["regions"]
        assert region.interior_ids == ("work",)
        assert region.merge_id == "sync"
        assert config.nodes[1].fan_out_config.as_alias == "region"

    def test_missing_collect_suffix_rejected(self, tmp_path):
        from artalized_pipeline.engine import load_pipeline_config

        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "regions": {
                        "type": "fan-out",
                        "items": ["a"],
                        "outputs": {"collected": "${nodes.work.output}"},
                    },
                }
            ),
        )
        with pytest.raises((ValueError, PipelineStartupError), match=r"\[\]"):
            load_pipeline_config(pipeline_path, workspace_root=tmp_path)


class TestPerBranchExecution:
    def test_in_branch_reference_resolves_to_branch_local_value(self, tmp_path):
        """AC-002 / AC-003: interior nodes run per branch; a sibling reference
        resolves branch-locally and aggregation preserves branch order."""
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["a", "b", "c"],
                "outputs": {"results": "${nodes.step_b.result}[]"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "step_a": {
                "type": "script",
                "script": "echo",
                "outputs": {"result": {"type": "string"}},
                "input": {
                    "src": "${nodes.regions.output}",
                    "item": "${item.value}",
                },
            },
            "step_b": {
                "type": "script",
                "script": "echo",
                "outputs": {"result": {"type": "string"}},
                "input": {"prev": "${nodes.step_a.result}"},
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.step_b.result}"}},
        }
        executed: list[str] = []

        def fake_execute(node, *args, **kwargs):
            executed.append(node.id)
            ui = kwargs.get("upstream_input")
            if node.id == "step_a":
                return json.dumps({"result": f"A-{json.loads(ui)['item']}"}), None
            if node.id == "step_b":
                return json.dumps({"result": f"B-{ui}"}), None
            return "done", None

        store = _run(tmp_path, nodes, "pipe-branch", fake_execute)

        # Each interior node ran once per branch (3 branches).
        assert executed.count("step_a") == 3
        assert executed.count("step_b") == 3
        # step_b in each branch saw its OWN branch's step_a value (no collision).
        collected = store.get_variable("pipe-branch", "nodes.regions.output", "results")
        assert json.loads(collected) == ["B-A-a", "B-A-b", "B-A-c"]

    def test_parent_side_reference_reads_aggregated_output(self, tmp_path):
        """AC-003 / AC-006: a node outside the fan-out reads the fan-out's
        declared aggregated output via ${nodes.<fanout>.<name>}."""
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["us-east", "eu-west", "ap-south"],
                "outputs": {"assessments": "${nodes.assess.result}[]"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "assess": {
                "type": "script",
                "script": "echo",
                "outputs": {"result": {"type": "string"}},
                "input": {
                    "u": "${nodes.regions.output}",
                    "region": "${item.value}",
                },
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.assess.result}"}},
            "report": {
                "type": "script",
                "script": "echo",
                "input": {
                    "u": "${nodes.sync.output}",
                    "summary": "${nodes.regions.assessments}",
                },
            },
        }
        seen: dict[str, str] = {}

        def fake_execute(node, *args, **kwargs):
            ui = kwargs.get("upstream_input")
            if node.id == "assess":
                return json.dumps({"result": f"assessed:{json.loads(ui)['region']}"}), None
            if node.id == "report":
                seen["report"] = ui
                return "reported", None
            return "done", None

        _run(tmp_path, nodes, "pipe-parent-ref", fake_execute)

        # "report" has 2 input_map keys, so its resolved_inputs is delivered
        # as a single JSON object on stdin (REQ-PIPELINE-035); "summary" is a
        # bare ${nodes.regions.assessments} reference to the fan-out's own
        # list-typed aggregated output, so the engine decodes it back to a
        # native JSON array before that outer encoding -- a single
        # json.loads on the whole payload is enough; the "summary" field is
        # not itself JSON-encoded text.
        summary = json.loads(seen["report"])["summary"]
        assert summary == [
            "assessed:us-east",
            "assessed:eu-west",
            "assessed:ap-south",
        ]

    def test_partial_success_produces_aligned_errors_list(self, tmp_path):
        """AC-003 / AC-003a: a failed branch contributes null in the value list
        and an envelope in the positionally-aligned _errors list."""
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["a", "b", "c"],
                "policy": "partial_success",
                "outputs": {"results": "${nodes.work.result}[]"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "work": {
                "type": "script",
                "script": "echo",
                "outputs": {"result": {"type": "string"}},
                "input": {
                    "src": "${nodes.regions.output}",
                    "item": "${item.value}",
                },
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.work.result}"}},
        }

        def fake_execute(node, *args, **kwargs):
            if node.id == "work":
                item = json.loads(kwargs["upstream_input"])["item"]
                if item == "b":
                    raise NodeExecutionError("branch b failed")
                return json.dumps({"result": f"out-{item}"}), None
            return "done", None

        store = _run(tmp_path, nodes, "pipe-partial", fake_execute)

        values = json.loads(store.get_variable("pipe-partial", "nodes.regions.output", "results"))
        errors = json.loads(
            store.get_variable("pipe-partial", "nodes.regions.output", "results_errors")
        )
        assert values == ["out-a", None, "out-c"]
        assert len(errors) == len(values)
        # Positional alignment: exactly one of value/error is non-null per index.
        for index in range(len(values)):
            assert (values[index] is None) != (errors[index] is None)
        assert errors[0] is None and errors[2] is None
        assert errors[1] is not None
        assert store.get_pipeline("pipe-partial")["status"] == "complete"

    def test_fail_fast_aborts_run_on_branch_failure(self, tmp_path):
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["a", "b"],
                "policy": "fail_fast",
                "outputs": {"results": "${nodes.work.result}[]"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "work": {
                "type": "script",
                "script": "echo",
                "outputs": {"result": {"type": "string"}},
                "input": {
                    "src": "${nodes.regions.output}",
                    "item": "${item.value}",
                },
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.work.result}"}},
        }

        def fake_execute(node, *args, **kwargs):
            if node.id == "work":
                raise NodeExecutionError("boom")
            return "done", None

        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        store = h.make_store(tmp_path)
        h.register(store, "pipe-ff")
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr("artalized_pipeline.engine.execute_node", fake_execute)
            with pytest.raises(NodeExecutionError, match="boom"):
                run_pipeline("pipe-ff", pipeline_path, tmp_path, store)
        assert store.get_pipeline("pipe-ff")["status"] == "failed"


class TestNestedFanOut:
    def test_nested_as_alias_disambiguates(self, tmp_path):
        """AC-005: a nested fan-out's ${item.*} binds the innermost iteration
        while the outer ${<alias>.*} binds the outer iteration; aggregation
        composes across the two levels."""
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "outer": {
                "type": "fan-out",
                "items": ["x", "y"],
                "as": "o",
                "outputs": {"outer_all": "${nodes.inner.inner_all}[]"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "inner": {
                "type": "fan-out",
                "items": ["p", "q"],
                "outputs": {"inner_all": "${nodes.work.result}[]"},
                "input": {"u": "${nodes.outer.output}"},
            },
            "work": {
                "type": "script",
                "script": "echo",
                "outputs": {"result": {"type": "string"}},
                "input": {
                    "up": "${nodes.inner.output}",
                    "o": "${o.value}",
                    "i": "${item.value}",
                },
            },
            "m_inner": {"type": "merge", "input": {"u": "${nodes.work.result}"}},
            "m_outer": {"type": "merge", "input": {"u": "${nodes.m_inner.output}"}},
        }

        def fake_execute(node, *args, **kwargs):
            if node.id == "work":
                data = json.loads(kwargs["upstream_input"])
                return json.dumps({"result": f"w-{data['o']}-{data['i']}"}), None
            return "done", None

        store = _run(tmp_path, nodes, "pipe-nested", fake_execute)

        outer_all = json.loads(store.get_variable("pipe-nested", "nodes.outer.output", "outer_all"))
        assert outer_all == [["w-x-p", "w-x-q"], ["w-y-p", "w-y-q"]]


class TestReferenceBoundaryValidation:
    def _startup_errors(self, tmp_path, nodes):
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        with pytest.raises(PipelineStartupError) as exc:
            validate_pipeline_startup(tmp_path, pipeline_path)
        return str(exc.value)

    def test_outside_reference_to_inner_node_rejected(self, tmp_path):
        """AC-004(b): a reference from outside the fan-out to an inner node is
        rejected with a hint to use the aggregated output."""
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["a", "b"],
                "outputs": {"results": "${nodes.work.output}[]"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "work": {
                "type": "script",
                "script": "echo",
                "input": {
                    "src": "${nodes.regions.output}",
                    "item": "${item.value}",
                },
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.work.output}"}},
            "report": {
                "type": "script",
                "script": "echo",
                "input": {
                    "s": "${nodes.sync.output}",
                    "leaked": "${nodes.work.output}",
                },
            },
        }
        message = self._startup_errors(tmp_path, nodes)
        assert "inner node of fan-out 'regions'" in message
        assert "aggregated output" in message

    def test_sibling_branch_reference_rejected(self, tmp_path):
        """AC-004(c): a reference from one fan-out region into a sibling region's
        inner node is rejected as a cross-branch reference."""
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "f1": {
                "type": "fan-out",
                "items": ["a", "b"],
                "outputs": {"r1": "${nodes.a1.output}[]"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "a1": {
                "type": "script",
                "script": "echo",
                "input": {"u": "${nodes.f1.output}", "i": "${item.value}"},
            },
            "m1": {"type": "merge", "input": {"u": "${nodes.a1.output}"}},
            "f2": {
                "type": "fan-out",
                "items": ["c", "d"],
                "outputs": {"r2": "${nodes.a2.output}[]"},
                "input": {"u": "${nodes.m1.output}"},
            },
            "a2": {
                "type": "script",
                "script": "echo",
                "input": {
                    "u": "${nodes.f2.output}",
                    "cross": "${nodes.a1.output}",
                },
            },
            "m2": {"type": "merge", "input": {"u": "${nodes.a2.output}"}},
        }
        message = self._startup_errors(tmp_path, nodes)
        assert "cross-branch" in message

    def test_undeclared_aggregated_output_rejected(self, tmp_path):
        """A parent-side reference to an aggregated output the fan-out never
        declared is rejected, listing the declared aggregated outputs."""
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["a", "b"],
                "outputs": {"results": "${nodes.work.output}[]"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "work": {
                "type": "script",
                "script": "echo",
                "input": {"u": "${nodes.regions.output}", "i": "${item.value}"},
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.work.output}"}},
            "report": {
                "type": "script",
                "script": "echo",
                "input": {
                    "s": "${nodes.sync.output}",
                    "bad": "${nodes.regions.missing}",
                },
            },
        }
        message = self._startup_errors(tmp_path, nodes)
        assert "aggregated outputs" in message
        assert "'results'" in message

    def test_logic_node_inside_fan_out_still_rejected(self, tmp_path):
        """AC-005: `logic` interior nodes remain out of scope; the old v1
        'deferred'/'out of scope' wording for `pipeline`/`agent` is gone."""
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["a", "b"],
                "input": {"u": "${nodes.begin.output}"},
            },
            "work": {
                "type": "agent_router",
                "prompt": "route based on ${item.value}",
                "input": {"u": "${nodes.regions.output}"},
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.work.output}"}},
        }
        message = self._startup_errors(tmp_path, nodes)
        assert "not supported inside a fan-out region" in message
        assert "deferred" not in message
        assert "out of scope" not in message

    def test_watch_node_inside_fan_out_still_rejected(self, tmp_path):
        """AC-005 / AC-007: `watch` interior nodes remain out of scope, same as
        `logic` -- both stay rejected at registration."""
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["a", "b"],
                "input": {"u": "${nodes.begin.output}"},
            },
            "work": {
                "type": "watch",
                "condition": {"type": "git.commit"},
                "input": {"u": "${nodes.regions.output}"},
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.work.output}"}},
        }
        message = self._startup_errors(tmp_path, nodes)
        assert "not supported inside a fan-out region" in message

    # A `start`-interior-node rejection test (the third member of AC-005's
    # 'logic'/'watch'/'start' trio) is not constructible: fan-out region
    # membership (`_compute_fan_out_regions`) is derived purely from DAG
    # reachability, and edges are derived purely from `${nodes.<id>.<key>}`
    # references inside `input_map`/`additional_context`/`prompt`
    # (`_build_adjacency`). A `start` node is structurally barred from
    # declaring `input` at all -- rejected by a dedicated parse-time guard in
    # `_parse_node` ("'start' node must not declare 'input'") that fires
    # before fan-out-membership validation ever runs. With no possible
    # incoming edge, a `start` node can never be reachable from a fan-out
    # node and therefore can never land in `interior_ids` -- so
    # `_validate_fan_out_region_members` can never observe one to reject.
    # `logic`/`watch`/`start` are rejected by the same type-check
    # (`_FAN_OUT_REGION_INTERIOR_TYPES` at engine.py's
    # `_validate_fan_out_region_members`); `test_logic_node_inside_fan_out_still_rejected`
    # and `test_watch_node_inside_fan_out_still_rejected` above exercise that
    # shared check for the two constructible members of the trio.

    def test_pipeline_and_agent_nodes_no_longer_rejected(self, tmp_path):
        """AC-001 / AC-002: `pipeline` and `agent` interior nodes register
        cleanly -- the REQ-PIPELINE-031 v1 exclusions are lifted."""
        h.write_model_mapping(tmp_path)
        _write_sub_pipeline(
            tmp_path,
            "sub-noop",
            {
                "nodes": {
                    "step": {
                        "type": "script",
                        "script": "echo",
                        "input": {"u": "${pipeline.trigger}"},
                    },
                },
                "inputs": {
                    "trigger": {"type": "text", "label": "trigger", "source": "external"},
                },
            },
        )
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["a", "b"],
                "input": {"u": "${nodes.begin.output}"},
            },
            "call": {
                "type": "pipeline",
                "pipeline": "sub-noop",
                "input": {"u": "${nodes.regions.output}"},
                "inputs": {"trigger": "${item.value}"},
            },
            "work": {
                "type": "agent",
                "prompt": "do a thing with ${item.value}",
                "input": {"u": "${nodes.call.output}"},
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.work.output}"}},
        }
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        # Registers with no PipelineStartupError.
        validate_pipeline_startup(tmp_path, pipeline_path)


class TestInteriorPipelineNode:
    """AC-001: a `pipeline` interior node runs once per branch, scoped by
    `${item.*}`, and its collected output aggregates like any other interior
    node's output (AC-004)."""

    def test_runs_once_per_branch_with_item_scoped_input(self, tmp_path):
        h.write_model_mapping(tmp_path)
        _write_sub_pipeline(
            tmp_path,
            "sub-echo",
            {
                "inputs": {
                    "scope": {"type": "text", "label": "scope", "source": "external"},
                },
                "outputs": {
                    "echoed": {"type": "string", "value": "${nodes.step.output}"},
                },
                "nodes": {
                    "step": {
                        "type": "script",
                        "script": "echo",
                        "input": {"u": "${pipeline.scope}"},
                        "outputs": {"output": "stdout"},
                    },
                },
            },
        )
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["alpha", "beta"],
                "outputs": {"results": "${nodes.call.echoed}[]"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "call": {
                "type": "pipeline",
                "pipeline": "sub-echo",
                "input": {"u": "${nodes.regions.output}"},
                # AC-001: the call site's ${item.value} binding must resolve
                # to THIS branch's item and reach the child as ${pipeline.scope}.
                "inputs": {"scope": "${item.value}"},
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.call.output}"}},
        }
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        store = h.make_store(tmp_path)
        h.register(store, "pipe-interior-pipeline")

        def fake_execute(node, *args, **kwargs):
            if node.id == "step":
                # `${pipeline.scope}` is not a bare ${nodes.*} passthrough, so
                # the engine delivers the resolved input_map as JSON.
                scope = json.loads(kwargs.get("upstream_input"))["u"]
                return json.dumps({"output": f"echo:{scope}"}), None
            return "done", None

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr("artalized_pipeline.engine.execute_node", fake_execute)
            run_pipeline(
                "pipe-interior-pipeline",
                pipeline_path,
                tmp_path,
                store,
            )

        results = json.loads(
            store.get_variable("pipe-interior-pipeline", "nodes.regions.output", "results")
        )
        assert results == ["echo:alpha", "echo:beta"]

    def test_pipeline_interior_partial_success_aligns_errors_list(self, tmp_path):
        """AC-004: a failed pipeline-interior branch aligns null/error under
        `policy: partial_success`, matching the script/agent-interior contract.

        The sub-pipeline's own inner node raises for one branch's item; the
        failure propagates out of `_execute_branch_pipeline_node` (it does not
        catch exceptions) up to `_execute_fan_out_region`, which under
        `partial_success` records an error envelope and continues.
        """
        h.write_model_mapping(tmp_path)
        _write_sub_pipeline(
            tmp_path,
            "sub-echo-fail",
            {
                "inputs": {
                    "scope": {"type": "text", "label": "scope", "source": "external"},
                },
                "outputs": {
                    "echoed": {"type": "string", "value": "${nodes.step.output}"},
                },
                "nodes": {
                    "step": {
                        "type": "script",
                        "script": "echo",
                        "input": {"u": "${pipeline.scope}"},
                        "outputs": {"output": "stdout"},
                    },
                },
            },
        )
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["alpha", "beta"],
                "policy": "partial_success",
                "outputs": {"results": "${nodes.call.echoed}[]"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "call": {
                "type": "pipeline",
                "pipeline": "sub-echo-fail",
                "input": {"u": "${nodes.regions.output}"},
                "inputs": {"scope": "${item.value}"},
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.call.output}"}},
        }
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        store = h.make_store(tmp_path)
        h.register(store, "pipe-interior-pipeline-partial")

        def fake_execute(node, *args, **kwargs):
            if node.id == "step":
                scope = json.loads(kwargs.get("upstream_input"))["u"]
                if scope == "beta":
                    raise NodeExecutionError("branch beta failed")
                return json.dumps({"output": f"echo:{scope}"}), None
            return "done", None

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr("artalized_pipeline.engine.execute_node", fake_execute)
            run_pipeline(
                "pipe-interior-pipeline-partial",
                pipeline_path,
                tmp_path,
                store,
            )

        values = json.loads(
            store.get_variable("pipe-interior-pipeline-partial", "nodes.regions.output", "results")
        )
        errors = json.loads(
            store.get_variable(
                "pipe-interior-pipeline-partial",
                "nodes.regions.output",
                "results_errors",
            )
        )
        assert values == ["echo:alpha", None]
        assert len(errors) == len(values)
        assert errors[0] is None
        assert errors[1] is not None


class TestInteriorAgentNode:
    """AC-002 / AC-003 / AC-004: an interior `agent` node runs once per branch
    with its own MCP identity (no write_output key collision), its own
    `node_runs` row (the per-branch discriminator), and its output aggregates
    in branch order like any other interior node's output."""

    _NODES = {
        "begin": {"type": "start", "run_lane": "main"},
        "regions": {
            "type": "fan-out",
            "items": ["alpha", "beta"],
            "outputs": {"results": "${nodes.work.output}[]"},
            "input": {"u": "${nodes.begin.output}"},
        },
        "work": {
            "type": "agent",
            "prompt": "do a thing with ${item.value}",
            "input": {"u": "${nodes.regions.output}", "item": "${item.value}"},
        },
        "sync": {"type": "merge", "input": {"u": "${nodes.work.output}"}},
    }

    def test_two_branch_instances_get_distinct_mcp_identity(self, tmp_path):
        """AC-002: two branch instances of the same interior agent node spawn
        the MCP under distinct ARTALIZED_NODE_ID identities (the engine's
        `mcp_node_id` override), so their write_output calls cannot collide."""
        seen_mcp_node_ids: dict[str, str] = {}

        def fake_execute(node, *args, **kwargs):
            if node.id == "work":
                # `u` is a bare ${nodes.<fan-out>.output} passthrough, which
                # resolves directly to this branch's item value (no JSON
                # wrapping -- that only applies to script).
                item = kwargs["upstream_input"]
                seen_mcp_node_ids[item] = kwargs.get("mcp_node_id")
                return f"out-{item}", None
            return "done", None

        _run(tmp_path, self._NODES, "pipe-agent-identity", fake_execute)

        assert seen_mcp_node_ids["alpha"] == "regions.branches.0.nodes.work"
        assert seen_mcp_node_ids["beta"] == "regions.branches.1.nodes.work"
        assert seen_mcp_node_ids["alpha"] != seen_mcp_node_ids["beta"]

    def test_two_branch_instances_get_distinct_node_run_rows(self, tmp_path):
        """AC-003: each branch instance gets its own `node_runs` row, keyed by
        the branch-qualified storage key -- server/artalized_server/mcp.py's
        `_resolve_node_run_id`'s `(run_id, node_id)` lookup resolves this
        branch's row by construction, never the other branch's."""

        def fake_execute(node, *args, **kwargs):
            if node.id == "work":
                item = kwargs["upstream_input"]
                return f"out-{item}", None
            return "done", None

        _, identity_store, run_id = _run_with_identity(
            tmp_path, self._NODES, "pipe-agent-noderun", fake_execute
        )

        node_runs = identity_store.list_node_runs(run_id)
        work_runs = {
            row["node_id"]: row["id"] for row in node_runs if row["node_id"].endswith(".nodes.work")
        }
        assert set(work_runs) == {
            "regions.branches.0.nodes.work",
            "regions.branches.1.nodes.work",
        }
        # Distinct node_runs.id per branch -- never a shared/most-recent row.
        assert len(set(work_runs.values())) == 2
        for row in node_runs:
            if row["node_id"] in work_runs:
                assert row["status"] == "completed"

    def test_agent_interior_output_aggregates_in_branch_order(self, tmp_path):
        """AC-004: per-branch agent output collects into the fan-out's
        `outputs:` aggregation block, preserving branch order."""

        def fake_execute(node, *args, **kwargs):
            if node.id == "work":
                item = kwargs["upstream_input"]
                return f"reviewed:{item}", None
            return "done", None

        store = _run(tmp_path, self._NODES, "pipe-agent-agg", fake_execute)

        results = json.loads(
            store.get_variable("pipe-agent-agg", "nodes.regions.output", "results")
        )
        assert results == ["reviewed:alpha", "reviewed:beta"]

    def test_agent_interior_partial_success_aligns_errors_list(self, tmp_path):
        """AC-004: a failed agent branch aligns null/error under
        `policy: partial_success`, matching the script-interior contract."""
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["alpha", "beta"],
                "policy": "partial_success",
                "outputs": {"results": "${nodes.work.output}[]"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "work": {
                "type": "agent",
                "prompt": "do a thing with ${item.value}",
                "input": {"u": "${nodes.regions.output}", "item": "${item.value}"},
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.work.output}"}},
        }

        def fake_execute(node, *args, **kwargs):
            if node.id == "work":
                item = kwargs["upstream_input"]
                if item == "beta":
                    raise NodeExecutionError("branch beta failed")
                return f"reviewed:{item}", None
            return "done", None

        store = _run(tmp_path, nodes, "pipe-agent-partial", fake_execute)

        values = json.loads(
            store.get_variable("pipe-agent-partial", "nodes.regions.output", "results")
        )
        errors = json.loads(
            store.get_variable("pipe-agent-partial", "nodes.regions.output", "results_errors")
        )
        assert values == ["reviewed:alpha", None]
        assert errors[0] is None
        assert errors[1] is not None


class TestADynamicFanOutsItemsSourceIsTheChainEdge:
    """A dynamic fan-out's `input:` map can carry more than one node reference:
    one names the collection to iterate, the rest exist purely to order the
    region after nodes its branches read from (REQ-EXTENSION-001 arch-002).

    `_dynamic_items_source` is what keeps those two roles apart. It is asserted
    directly here because the behaviour is otherwise only observable through a
    pipeline run, where the pre-fix code -- `next(iter(<a set>))` -- picked
    correctly often enough to pass depending on `PYTHONHASHSEED`, so a
    regression would go green on a good fraction of runs (bug-006). As a pure
    function of the node it needs no harness and no run, and its result cannot
    vary with hash seed.
    """

    @staticmethod
    def _fan_out(input_map: dict[str, str]) -> PipelineNode:
        return PipelineNode(
            id="regions",
            type=NodeType.FAN_OUT,
            input_map=input_map,
            fan_out_config=FanOutConfig(dynamic=True),
        )

    def test_the_upstream_output_reference_wins_over_every_other_reference(self) -> None:
        node = self._fan_out(
            {
                "upstream_output": "${nodes.producer.active_scopes}",
                "tag": "${nodes.later.TAG}",
                "review_range": "${nodes.later.REVIEW_RANGE}",
            }
        )
        assert _dynamic_items_source(node) == ("producer", "active_scopes")

    def test_the_pick_does_not_depend_on_the_declaration_order_of_the_other_references(
        self,
    ) -> None:
        """The ordering edges are threaded by a dict update, so their position
        in the map is incidental -- it must not decide what is iterated."""
        node = self._fan_out(
            {
                "tag": "${nodes.later.TAG}",
                "upstream_output": "${nodes.producer.active_scopes}",
                "review_range": "${nodes.later.REVIEW_RANGE}",
            }
        )
        assert _dynamic_items_source(node) == ("producer", "active_scopes")

    def test_a_launch_input_upstream_output_falls_back_to_the_sole_node_reference(self) -> None:
        """`upstream_output` naming a pipeline input carries no node reference,
        so the one node reference present is the source -- the documented
        fallback, unchanged from before the fix."""
        node = self._fan_out(
            {"upstream_output": "${pipeline.identifiers}", "seed": "${nodes.producer.SEED}"}
        )
        assert _dynamic_items_source(node) == ("producer", "SEED")

    def test_a_map_with_no_node_reference_at_all_resolves_to_nothing(self) -> None:
        node = self._fan_out({"upstream_output": "${pipeline.identifiers}"})
        assert _dynamic_items_source(node) is None

    def test_a_single_reference_map_is_unchanged_by_the_preference(self) -> None:
        """The shape every other shipped fan-out has: one reference, on
        `upstream_output`. The preference must be a no-op for it."""
        node = self._fan_out({"upstream_output": "${nodes.producer.IDENTIFIERS}"})
        assert _dynamic_items_source(node) == ("producer", "IDENTIFIERS")


class TestSplitDynamicItems:
    """The split a dynamic fan-out applies to its source value: one branch per
    element of a JSON list, else one per non-empty line."""

    def test_a_json_list_fans_out_over_exactly_its_elements(self) -> None:
        assert _split_dynamic_items('["design", "tests", "regression"]') == [
            "design",
            "tests",
            "regression",
        ]

    def test_non_string_list_elements_are_passed_as_json(self) -> None:
        assert _split_dynamic_items('[{"id": 1}, 2]') == ['{"id": 1}', "2"]

    def test_plain_text_keeps_one_item_per_non_empty_line(self) -> None:
        assert _split_dynamic_items("alpha\n\n  beta \n") == ["alpha", "beta"]

    def test_a_json_scalar_is_treated_as_text(self) -> None:
        assert _split_dynamic_items('"just one"') == ['"just one"']


class TestADynamicFanOutReadsTheNamedOutputKey:
    """Regression: `${nodes.<id>.<key>}` as the items source used to read the
    producer's prose `output` and split it on newlines, dropping `<key>`, so the
    branch count tracked how the model happened to format its reply."""

    def test_the_named_key_is_read_instead_of_the_prose_output(self, tmp_path) -> None:
        state = SQLiteStateStore(tmp_path / "state.db")
        state.record_node_start("pipe", "producer", run_id="run-1")
        state.record_node_complete(
            "pipe",
            "producer",
            "Both outputs written.\n- active_scopes: [...]\n- BASELINE_SHA: ''",
            run_id="run-1",
        )
        state.set_variable(
            "run-1", "nodes.producer.output", "active_scopes", '["design", "tests"]', "list"
        )
        producer = PipelineNode(id="producer", type=NodeType.AGENT)
        fan_out = PipelineNode(
            id="regions",
            type=NodeType.FAN_OUT,
            input_map={"upstream_output": "${nodes.producer.active_scopes}"},
            fan_out_config=FanOutConfig(dynamic=True),
        )
        items = _resolve_dynamic_items(
            fan_out,
            "pipe",
            state,
            EngineConfig(),
            {"producer": producer, "regions": fan_out},
            "run-1",
        )
        assert items == ["design", "tests"]


class TestAnEmptyDynamicFanOutRunsZeroBranches:
    """REQ-PIPELINE-126 AC-001: an empty items list is zero branches; the merge
    and everything downstream of it still run, and nothing raises."""

    @staticmethod
    def _nodes() -> dict:
        return {
            "producer": {"type": "script", "script": "echo placeholder"},
            "regions": {
                "type": "fan-out",
                "dynamic": True,
                "outputs": {"results": "${nodes.work.result}[]"},
                "input": {"upstream_output": "${nodes.producer.output}"},
            },
            "work": {
                "type": "script",
                "script": "echo",
                "outputs": {"result": {"type": "string"}},
                "input": {"src": "${nodes.regions.output}", "item": "${item.value}"},
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.work.result}"}},
            "after": {
                "type": "script",
                "script": "echo after",
                "input": {"u": "${nodes.sync.output}"},
            },
        }

    @pytest.mark.parametrize("producer_output", ["", "  \n\n", "[]"])
    def test_downstream_of_the_merge_runs_with_no_branch(self, tmp_path, producer_output) -> None:
        executed: list[str] = []

        def fake_execute(node, *args, **kwargs):
            executed.append(node.id)
            return producer_output if node.id == "producer" else "ok", None

        store = _run(tmp_path, self._nodes(), "pipe-empty-fan", fake_execute)

        assert "work" not in executed
        assert "after" in executed
        assert store.get_pipeline("pipe-empty-fan")["status"] != "failed"
        assert store.get_instance_rows("pipe-empty-fan", "regions") == []
        assert store.get_instance_rows("pipe-empty-fan", "work") == []

    def test_the_aggregated_output_of_an_empty_fan_out_is_an_empty_list(self, tmp_path) -> None:
        def fake_execute(node, *args, **kwargs):
            return ("" if node.id == "producer" else "ok"), None

        store = _run(tmp_path, self._nodes(), "pipe-empty-agg", fake_execute)

        raw = store.get_variable("pipe-empty-agg", "nodes.regions.output", "results")
        assert raw is not None
        assert json.loads(raw) == []


class TestEveryInteriorExecutionLeavesANodeRunRecord:
    """REQ-BUG-021 AC-001 / AC-003: every execution of a node inside a fan-out
    branch -- agent, script, pipeline call and edge-condition-skipped -- records
    its own `node_runs` row carrying the branch's item key, and the usage
    ledger attributes each model call to that row."""

    _TOKENS_BY_ITEM = {"a": 11, "b": 22, "c": 33}

    _NODES = {
        "begin": {"type": "start", "run_lane": "main"},
        "regions": {
            "type": "fan-out",
            "items": ["a", "b", "c"],
            "input": {"u": "${nodes.begin.output}"},
        },
        "write": {
            "type": "agent",
            "prompt": "write ${item.value}",
            "input": {"item": "${nodes.regions.output}"},
        },
        "check": {
            "type": "script",
            "script": "echo check",
            "input": {"item": "${nodes.regions.output}"},
            "outputs": {"value": {"type": "number"}},
        },
        "rewrite": {
            "type": "agent",
            "prompt": "rewrite",
            "input": {
                "from_check": {
                    "from": "${nodes.check.value}",
                    "when": "nodes.check.value > 0",
                }
            },
        },
    }

    def _fake_execute(self, identity_store, run_id_holder):
        def fake_execute(node, *args, **kwargs):
            if node.id == "check":
                return json.dumps({"value": 1 if kwargs["upstream_input"] == "b" else 0}), None
            if node.id in ("write", "rewrite"):
                item = kwargs["upstream_input"] if node.id == "write" else "b"
                identity_store.append_invocation_usage(
                    run_id=run_id_holder["run_id"],
                    node_run_id=kwargs["node_run_id"],
                    node_id=node.id,
                    invocation_kind="agent_node",
                    outcome_status="completed",
                    usage_reported=True,
                    usage_input_tokens=self._TOKENS_BY_ITEM[item],
                    usage_output_tokens=1,
                    served_model="claude-sonnet-5-5",
                )
                return f"{node.id}-{item}", None
            return "done", None

        return fake_execute

    def _run(self, tmp_path, pipeline_id):
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(self._NODES))
        store = h.make_store(tmp_path)
        h.register(store, pipeline_id)
        identity_store = h.make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch(pipeline_id, "main")
        run = identity_store.create_run(
            pipeline_id=pipeline_id,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(
                "artalized_pipeline.engine.execute_node",
                self._fake_execute(identity_store, {"run_id": run["id"]}),
            )
            run_pipeline(
                pipeline_id,
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )
        return identity_store, run["id"]

    def test_each_interior_node_has_one_row_per_item_with_its_item_key(self, tmp_path):
        identity_store, run_id = self._run(tmp_path, "pipe-interior-rows")

        rows = [
            row
            for row in identity_store.list_node_runs(run_id)
            if row["short_id"] in ("write", "check", "rewrite")
        ]
        keys = sorted((row["short_id"], row["item_key"]) for row in rows)
        assert keys == [
            (node, f"regions/{index}")
            for node in ("check", "rewrite", "write")
            for index in range(3)
        ]
        for row in rows:
            assert row["start_timestamp"] and row["end_timestamp"]

    def test_status_is_completed_or_skipped_per_item(self, tmp_path):
        identity_store, run_id = self._run(tmp_path, "pipe-interior-status")

        status_by_node_and_item = {
            (row["short_id"], row["item_key"]): row["status"]
            for row in identity_store.list_node_runs(run_id)
            if row["short_id"] in ("write", "check", "rewrite")
        }
        for item_key in ("regions/0", "regions/1", "regions/2"):
            assert status_by_node_and_item[("write", item_key)] == "completed"
            assert status_by_node_and_item[("check", item_key)] == "completed"
        assert status_by_node_and_item[("rewrite", "regions/0")] == "skipped"
        assert status_by_node_and_item[("rewrite", "regions/1")] == "completed"
        assert status_by_node_and_item[("rewrite", "regions/2")] == "skipped"

    def test_the_interior_agent_keeps_exactly_one_row_per_item(self, tmp_path):
        identity_store, run_id = self._run(tmp_path, "pipe-interior-one-agent-row")

        write_rows = [
            row for row in identity_store.list_node_runs(run_id) if row["short_id"] == "write"
        ]
        assert len(write_rows) == 3
        assert {row["node_id"] for row in write_rows} == {
            f"regions.branches.{index}.nodes.write" for index in range(3)
        }

    def test_top_level_nodes_carry_no_item_key(self, tmp_path):
        identity_store, run_id = self._run(tmp_path, "pipe-interior-top-level")

        begin = [row for row in identity_store.list_node_runs(run_id) if row["node_id"] == "begin"]
        assert [row["item_key"] for row in begin] == [None]

    def test_usage_is_attributed_to_the_item_that_made_the_call(self, tmp_path):
        """AC-003: per-item usage totals match the tokens each item's calls reported."""
        identity_store, run_id = self._run(tmp_path, "pipe-interior-usage")

        item_key_by_node_run = {
            row["id"]: row["item_key"] for row in identity_store.list_node_runs(run_id)
        }
        tokens_by_item: dict[str, int] = {}
        for usage_row in identity_store.list_invocation_usage(run_id):
            item_key = item_key_by_node_run[usage_row["node_run_id"]]
            tokens_by_item[item_key] = (
                tokens_by_item.get(item_key, 0) + usage_row["usage_input_tokens"]
            )
        # item "b" ran both `write` and `rewrite`, so it reports two calls.
        assert tokens_by_item == {
            "regions/0": 11,
            "regions/1": 22 + 22,
            "regions/2": 33,
        }

    def test_an_interior_pipeline_call_records_a_row_per_item(self, tmp_path):
        h.write_model_mapping(tmp_path)
        _write_sub_pipeline(
            tmp_path,
            "sub-record",
            {
                "inputs": {"scope": {"type": "text", "label": "scope", "source": "external"}},
                "outputs": {"echoed": {"type": "string", "value": "${nodes.step.output}"}},
                "nodes": {
                    "step": {
                        "type": "script",
                        "script": "echo",
                        "input": {"u": "${pipeline.scope}"},
                        "outputs": {"output": "stdout"},
                    },
                },
            },
        )
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["alpha", "beta"],
                "input": {"u": "${nodes.begin.output}"},
            },
            "call": {
                "type": "pipeline",
                "pipeline": "sub-record",
                "input": {"u": "${nodes.regions.output}"},
                "inputs": {"scope": "${item.value}"},
            },
        }

        def fake_execute(node, *args, **kwargs):
            if node.id == "step":
                scope = json.loads(kwargs.get("upstream_input"))["u"]
                return json.dumps({"output": f"echo:{scope}"}), None
            return "done", None

        _, identity_store, run_id = _run_with_identity(
            tmp_path, nodes, "pipe-interior-call-rows", fake_execute
        )

        call_rows = [
            row for row in identity_store.list_node_runs(run_id) if row["short_id"] == "call"
        ]
        assert sorted((row["item_key"], row["status"]) for row in call_rows) == [
            ("regions/0", "completed"),
            ("regions/1", "completed"),
        ]

    def test_a_failed_interior_script_records_a_failed_row_with_its_item_key(self, tmp_path):
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["a", "b"],
                "policy": "partial_success",
                "input": {"u": "${nodes.begin.output}"},
            },
            "check": {
                "type": "script",
                "script": "echo check",
                "input": {"item": "${nodes.regions.output}"},
            },
        }

        def fake_execute(node, *args, **kwargs):
            if node.id == "check" and kwargs["upstream_input"] == "b":
                raise NodeExecutionError("check failed for b")
            return "ok", None

        _, identity_store, run_id = _run_with_identity(
            tmp_path, nodes, "pipe-interior-failed-row", fake_execute
        )

        status_by_item = {
            row["item_key"]: row["status"]
            for row in identity_store.list_node_runs(run_id)
            if row["short_id"] == "check"
        }
        assert status_by_item == {"regions/0": "completed", "regions/1": "failed"}


class TestACalledPipelinesNodesNameTheBranchTheyRanIn:
    """A node of a pipeline called from inside a fan-out branch carries that branch's item key.

    Without it the run monitor showed two executor runs of the acme implement
    pipeline as the same `execute_task #1`, one per task group, with nothing telling
    the branches apart.
    """

    def test_each_callee_node_run_carries_the_callers_branch_key(self, tmp_path):
        h.write_model_mapping(tmp_path)
        _write_sub_pipeline(
            tmp_path,
            "sub-echo-keyed",
            {
                "inputs": {
                    "scope": {"type": "text", "label": "scope", "source": "external"},
                },
                "outputs": {
                    "echoed": {"type": "string", "value": "${nodes.step.output}"},
                },
                "nodes": {
                    "step": {
                        "type": "script",
                        "script": "echo",
                        "input": {"u": "${pipeline.scope}"},
                        "outputs": {"output": "stdout"},
                    },
                },
            },
        )
        nodes = {
            "begin": {"type": "start", "run_lane": "main"},
            "regions": {
                "type": "fan-out",
                "items": ["alpha", "beta"],
                "outputs": {"results": "${nodes.call.echoed}[]"},
                "input": {"u": "${nodes.begin.output}"},
            },
            "call": {
                "type": "pipeline",
                "pipeline": "sub-echo-keyed",
                "input": {"u": "${nodes.regions.output}"},
                "inputs": {"scope": "${item.value}"},
            },
            "sync": {"type": "merge", "input": {"u": "${nodes.call.output}"}},
        }
        pipeline_id = "pipe-interior-pipeline-keys"
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        store = h.make_store(tmp_path)
        h.register(store, pipeline_id)
        identity_store = h.make_identity_store(tmp_path)
        branch = identity_store.get_or_create_branch(pipeline_id, "main")
        run = identity_store.create_run(
            pipeline_id=pipeline_id,
            branch_id=branch["id"],
            trigger_source="api",
            dag_snapshot_id="snap-test",
        )
        identity_store.transition_run(run["id"], RunStatus.RUNNING)

        def fake_execute(node, *args, **kwargs):
            if node.id == "step":
                scope = json.loads(kwargs.get("upstream_input"))["u"]
                return json.dumps({"output": f"echo:{scope}"}), None
            return "done", None

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr("artalized_pipeline.engine.execute_node", fake_execute)
            run_pipeline(
                pipeline_id,
                pipeline_path,
                tmp_path,
                store,
                run_id=run["id"],
                identity_store=identity_store,
            )

        keys = sorted(
            (row["short_id"] or row["node_id"], row["item_key"])
            for row in identity_store.list_node_runs(run["id"])
            if (row["short_id"] or row["node_id"]) in ("call", "step")
        )
        assert keys == [
            ("call", "regions/0"),
            ("call", "regions/1"),
            ("step", "regions/0"),
            ("step", "regions/1"),
        ]
