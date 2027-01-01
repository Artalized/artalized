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

"""Tests for the ``when_false: prune | continue`` sibling field (REQ-PIPELINE-086).

Covers: a ``continue``-skipped node's consumers running with type-appropriate
empty inputs; a node omitting ``when_false`` keeping today's prune behaviour;
and the two startup refusals (bad enum value, and ``when_false`` without a
``when`` gate).
"""

import json
from pathlib import Path
from unittest.mock import patch

import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.identity import NodeRunStatus, RunStatus


def _write_config(workspace: Path, data: dict) -> None:
    artalized_dir = workspace / ".artalized"
    artalized_dir.mkdir(parents=True, exist_ok=True)
    (artalized_dir / "config.json").write_text(json.dumps(data))


def _run_capturing_result(tmp_path: Path, pipeline_id: str, nodes: dict, config: dict):
    """Run a script-only pipeline, returning (node_runs_by_id, run row).

    Like ``_run_capturing_inputs`` but surfaces the persisted run row (with
    its resolved ``result``) instead of resolved inputs, so a test can assert
    on which node(s) the sink/run-result fallback picked.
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
        return f'{{"output": "{node.id}-output"}}', None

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
    return by_id, identity_store.get_run(run["id"])


def _run_capturing_inputs(tmp_path: Path, pipeline_id: str, nodes: dict, config: dict):
    """Run a script-only pipeline, returning (node_runs_by_id, resolved_inputs_by_id).

    Mirrors ``test_when.py``'s ``_run`` helper but also captures each executed
    node's ``resolved_inputs`` kwarg so a consumer's empty-per-type input can
    be asserted directly.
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

    resolved_inputs_by_id: dict[str, dict] = {}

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
        resolved_inputs_by_id[node.id] = kwargs.get("resolved_inputs") or {}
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
    return by_id, resolved_inputs_by_id


# ---------------------------------------------------------------------------
# Startup validation (AC-002)
# ---------------------------------------------------------------------------


def test_when_false_rejects_unknown_value(tmp_path: Path) -> None:
    h.write_model_mapping(tmp_path)
    _write_config(tmp_path, {"enabled": False})
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "gated": {
                    "type": "script",
                    "script": "echo gated",
                    "when": "config.enabled == true",
                    "when_false": "bogus",
                },
            },
            id="pipe-when-false-bad-value",
        ),
    )
    with pytest.raises(PipelineStartupError, match="'when_false' must be 'prune' or 'continue'"):
        validate_pipeline_startup(tmp_path, pipeline_path)


def test_when_false_rejects_missing_when(tmp_path: Path) -> None:
    h.write_model_mapping(tmp_path)
    _write_config(tmp_path, {})
    pipeline_path = h.write_pipeline(
        tmp_path,
        h.minimal_pipeline(
            {
                "ungated": {
                    "type": "script",
                    "script": "echo ungated",
                    "when_false": "continue",
                },
            },
            id="pipe-when-false-no-when",
        ),
    )
    with pytest.raises(PipelineStartupError, match="'when_false' requires a 'when' gate"):
        validate_pipeline_startup(tmp_path, pipeline_path)


# ---------------------------------------------------------------------------
# Runtime continue behaviour (AC-001)
# ---------------------------------------------------------------------------


def test_continue_skip_lets_consumer_run_with_empty_string_input(tmp_path: Path) -> None:
    by_id, resolved_inputs = _run_capturing_inputs(
        tmp_path,
        "pipe-when-false-continue-string",
        {
            "a": {"type": "script", "script": "echo a", "outputs": {"output": {"type": "string"}}},
            "gated": {
                "type": "script",
                "script": "echo gated",
                "outputs": {"output": {"type": "string"}},
                "when": "config.enabled == true",
                "when_false": "continue",
                "input": {"x": "${nodes.a.output}"},
            },
            "downstream": {
                "type": "script",
                "script": "echo downstream",
                "input": {"x": "${nodes.gated.output}"},
            },
        },
        config={"enabled": False},
    )
    assert by_id["gated"]["status"] == NodeRunStatus.SKIPPED.value
    # Unlike a pruned gate, the consumer runs (not skipped) and gets called.
    assert by_id["downstream"]["status"] == NodeRunStatus.COMPLETED.value
    assert resolved_inputs["downstream"]["x"] == ""


def test_continue_skip_resolves_list_and_object_outputs_empty(tmp_path: Path) -> None:
    by_id, resolved_inputs = _run_capturing_inputs(
        tmp_path,
        "pipe-when-false-continue-typed",
        {
            "gated": {
                "type": "script",
                "script": "echo gated",
                "outputs": {
                    "items": {"type": "list"},
                    "payload": {"type": "object"},
                },
                "when": "config.enabled == true",
                "when_false": "continue",
            },
            "downstream": {
                "type": "script",
                "script": "echo downstream",
                "input": {
                    "items": "${nodes.gated.items}",
                    "payload": "${nodes.gated.payload}",
                },
            },
        },
        config={"enabled": False},
    )
    assert by_id["gated"]["status"] == NodeRunStatus.SKIPPED.value
    assert by_id["downstream"]["status"] == NodeRunStatus.COMPLETED.value
    assert json.loads(resolved_inputs["downstream"]["items"]) == []
    assert json.loads(resolved_inputs["downstream"]["payload"]) == {}


def test_absent_when_false_still_prunes_legacy_behaviour(tmp_path: Path) -> None:
    """A node with no ``when_false`` keeps today's skip-and-prune behaviour."""
    by_id, _ = _run_capturing_inputs(
        tmp_path,
        "pipe-when-false-absent-prunes",
        {
            "gated": {
                "type": "script",
                "script": "echo gated",
                "outputs": {"output": {"type": "string"}},
                "when": "config.enabled == true",
                "input": {},
            },
            "downstream": {
                "type": "script",
                "script": "echo downstream",
                "input": {"x": "${nodes.gated.output}"},
            },
        },
        config={"enabled": False},
    )
    assert by_id["gated"]["status"] == NodeRunStatus.SKIPPED.value
    assert by_id["downstream"]["status"] == NodeRunStatus.SKIPPED.value


def test_producer_with_only_continue_consumer_is_not_a_spurious_sink(
    tmp_path: Path,
) -> None:
    """DEV-004: a producer whose only consumer is `when_false: continue`
    must not be wrongly reported as an extra sink/run-result terminal.

    `producer` feeds solely `gated` (`when_false: continue`, gated off).
    The edge `producer -> gated` IS traversed -- `gated` always completes,
    just with an empty output -- so `producer` is not a sink and must not
    contribute to the run-result fallback. `gated` itself has no consumers
    and legitimately is the sink, but its output is empty so it contributes
    nothing to the resolved result either. The run result must therefore be
    `None`, not `producer`'s output.
    """
    by_id, run = _run_capturing_result(
        tmp_path,
        "pipe-when-false-continue-only-consumer",
        {
            "producer": {
                "type": "script",
                "script": "echo producer",
                "outputs": {"output": {"type": "string"}},
            },
            "gated": {
                "type": "script",
                "script": "echo gated",
                "outputs": {"output": {"type": "string"}},
                "when": "config.enabled == true",
                "when_false": "continue",
                "input": {"x": "${nodes.producer.output}"},
            },
        },
        config={"enabled": False},
    )
    assert by_id["producer"]["status"] == NodeRunStatus.COMPLETED.value
    assert by_id["gated"]["status"] == NodeRunStatus.SKIPPED.value
    assert run is not None
    assert run["result"] is None
