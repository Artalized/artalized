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

"""A script node routes on its exit code and returns typed outputs (REQ-PIPELINE-126 AC-002).

The REQ-PIPELINE-020 ``mode: return_code`` routing block and the REQ-PIPELINE-034
typed output schema share one ``outputs:`` mapping: ``mode``/``map``/``default``
are the routing block, every other key is a typed output of the same node.
"""

import json

import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    load_pipeline_config,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.runner import NodeExecutionError


def _routing_script(exit_code: int, payload: dict | None = None) -> str:
    """A script that writes ``payload`` as its typed outputs and exits ``exit_code``."""
    lines = []
    if payload is not None:
        lines.append(f"printf '%s' '{json.dumps(payload)}' > \"$ARTALIZED_OUTPUT_FILE\"")
    lines.append(f"exit {exit_code}")
    return "\n".join(lines)


def _nodes(script: str, *, default: str | None = "other", typed: dict | None = None) -> dict:
    outputs: dict = {"mode": "return_code", "map": {"0": "ok", "3": "needs_work"}}
    if default is not None:
        outputs["default"] = default
    outputs.update(
        typed
        if typed is not None
        else {
            "count": {"type": "number"},
            "label": {"type": "string"},
            "flags": {"type": "list"},
            "detail": {"type": "object"},
            "done": {"type": "boolean"},
        }
    )

    def consumer(channel: str) -> dict:
        return {
            "type": "script",
            "script": 'echo "$ARTALIZED_INPUT_count|$ARTALIZED_INPUT_label"',
            "input": {
                "route": f"${{nodes.check.{channel}}}",
                "count": "${nodes.check.count}",
                "label": "${nodes.check.label}",
            },
            "outputs": {"seen": "stdout"},
        }

    nodes: dict = {
        "check": {"type": "script", "script": script, "outputs": outputs},
        "on_ok": consumer("ok"),
        "on_needs_work": consumer("needs_work"),
    }
    if default is not None:
        nodes["on_other"] = consumer(default)
    return nodes


def _run(tmp_path, nodes: dict, pipeline_id: str):
    h.write_model_mapping(tmp_path)
    pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
    store = h.make_store(tmp_path)
    h.register(store, pipeline_id)
    run_pipeline(pipeline_id, pipeline_path, tmp_path, store)
    return store


_PAYLOAD = {
    "count": 7,
    "label": "alpha",
    "flags": ["a", "b"],
    "detail": {"k": 1},
    "done": True,
}


class TestTheTwoShapesShareOneOutputsBlock:
    def test_the_routing_block_and_the_typed_schema_both_parse(self, tmp_path) -> None:
        pipeline_path = h.write_pipeline(
            tmp_path, h.minimal_pipeline(_nodes(_routing_script(0, _PAYLOAD)))
        )
        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)
        node = next(n for n in config.nodes if n.id == "check")
        assert node.outputs_config is not None
        assert node.outputs_config.mode == "return_code"
        assert node.outputs_config.map == {"0": "ok", "3": "needs_work"}
        assert set(node.output_schema) == {"count", "label", "flags", "detail", "done"}

    def test_a_consumer_reading_only_typed_values_is_refused(self, tmp_path) -> None:
        nodes = _nodes(_routing_script(0, _PAYLOAD))
        nodes["on_ok"]["input"] = {"count": "${nodes.check.count}"}
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        with pytest.raises(PipelineStartupError, match="would never run"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_a_reference_to_an_undeclared_key_is_still_refused(self, tmp_path) -> None:
        nodes = _nodes(_routing_script(0, _PAYLOAD))
        nodes["on_ok"]["input"]["missing"] = "${nodes.check.nope}"
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(tmp_path, h.minimal_pipeline(nodes))
        with pytest.raises(PipelineStartupError, match="nope"):
            validate_pipeline_startup(tmp_path, pipeline_path)


class TestEachDeclaredCodeRoutesAndReturnsTypedValues:
    @pytest.mark.parametrize(
        ("exit_code", "ran", "skipped"),
        [
            (0, "on_ok", ("on_needs_work", "on_other")),
            (3, "on_needs_work", ("on_ok", "on_other")),
            (9, "on_other", ("on_ok", "on_needs_work")),
        ],
    )
    def test_the_matched_code_selects_the_edge_and_downstream_reads_the_typed_value(
        self, tmp_path, exit_code, ran, skipped
    ) -> None:
        store = _run(
            tmp_path, _nodes(_routing_script(exit_code, _PAYLOAD)), f"pipe-route-{exit_code}"
        )

        pipeline_id = f"pipe-route-{exit_code}"
        assert [r["status"] for r in store.get_instance_rows(pipeline_id, ran)] == ["complete"]
        for name in skipped:
            assert not any(
                r["status"] == "complete" for r in store.get_instance_rows(pipeline_id, name)
            )
        output = store.get_node_output(pipeline_id, ran)
        assert output is not None
        assert "7|alpha" in output

    def test_each_declared_type_is_stored_as_its_native_value(self, tmp_path) -> None:
        store = _run(tmp_path, _nodes(_routing_script(3, _PAYLOAD)), "pipe-route-types")

        def stored(key: str) -> object:
            raw = store.get_variable("pipe-route-types", "nodes.check.output", key)
            kind = store.get_variable_type("pipe-route-types", "nodes.check.output", key)
            assert raw is not None
            return raw if kind == "string" else json.loads(raw)

        assert stored("count") == 7
        assert stored("label") == "alpha"
        assert stored("flags") == ["a", "b"]
        assert stored("detail") == {"k": 1}
        assert stored("done") is True


class TestUndeclaredCodesAndInvalidTypedValues:
    def test_an_undeclared_code_with_no_default_fails_the_node(self, tmp_path) -> None:
        with pytest.raises(NodeExecutionError, match="did not match any map entry"):
            _run(
                tmp_path,
                _nodes(_routing_script(9, _PAYLOAD), default=None),
                "pipe-route-undeclared",
            )

    def test_a_typed_value_of_the_wrong_type_fails_the_node(self, tmp_path) -> None:
        bad = {**_PAYLOAD, "count": "not-a-number"}
        with pytest.raises(Exception, match="count"):
            _run(tmp_path, _nodes(_routing_script(0, bad)), "pipe-route-badtype")

    def test_a_missing_required_typed_value_fails_the_node(self, tmp_path) -> None:
        with pytest.raises(Exception, match="count"):
            _run(tmp_path, _nodes(_routing_script(0, None)), "pipe-route-missing")
