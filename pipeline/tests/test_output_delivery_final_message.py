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

"""REQ-PIPELINE-116: an agent node can return its declared outputs in its final message.

Covers the extraction helper, the per-node ``output_delivery`` field (parse and
startup validation), validation parity with ``write_output``, the brief a
final-message node is given, and the stub/scripted dispatch paths.
"""

import json
from pathlib import Path
from unittest.mock import patch

import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    _output_retry_error_context,
    load_pipeline_config,
    run_pipeline,
    validate_pipeline_startup,
)
from artalized_pipeline.models import NodeType, OutputDelivery, PipelineNode
from artalized_pipeline.output_schema import (
    OUTPUT_VALIDATION_FAILED,
    OutputField,
    OutputValidationError,
    extract_final_message_outputs,
    render_final_message_block,
)
from artalized_pipeline.runner import (
    _build_io_manifest,
    _certainly_needed_output_keys,
    _scripted_final_message,
)
from artalized_pipeline.state import SQLiteStateStore

_CONTRACT = {
    "name": "summary",
    "input": "text",
    "output": {
        "summary": {"type": "string"},
        "keywords": {"type": "list", "items": {"type": "string"}},
        "score": {"type": "number", "required": False},
        "decision": {"type": "enum", "values": ["approve", "reject"], "required": False},
    },
}


def _block(payload: object) -> str:
    return "```json\n" + json.dumps(payload) + "\n```"


class TestExtractFinalMessageOutputs:
    """AC-001: the last fenced json block of the final message is the payload."""

    def test_takes_the_block_after_leading_reasoning(self) -> None:
        message = "I read the input.\n\n" + _block({"summary": "s", "keywords": ["a"]})
        assert extract_final_message_outputs(message, "n") == {"summary": "s", "keywords": ["a"]}

    def test_takes_the_last_block_when_several_are_present(self) -> None:
        message = _block({"summary": "draft"}) + "\nOn reflection:\n" + _block({"summary": "final"})
        assert extract_final_message_outputs(message, "n") == {"summary": "final"}

    def test_a_value_containing_backticks_does_not_end_the_block(self) -> None:
        payload = {"summary": "use ```code``` here"}
        assert extract_final_message_outputs(_block(payload), "n") == payload

    def test_explicit_null_is_dropped_like_write_output(self) -> None:
        message = _block({"summary": "s", "score": None})
        assert extract_final_message_outputs(message, "n") == {"summary": "s"}

    @pytest.mark.parametrize(
        "message", ["", None, "no block here", "```\n{}\n```", "```python\n{}\n```"]
    )
    def test_no_json_block_is_a_named_payload_error(self, message: str | None) -> None:
        with pytest.raises(OutputValidationError) as exc:
            extract_final_message_outputs(message, "n")
        assert exc.value.code == OUTPUT_VALIDATION_FAILED
        assert exc.value.key == "<payload>"
        assert exc.value.node_id == "n"

    @pytest.mark.parametrize("body", ["{not json", "[1, 2]", '"text"', "7"])
    def test_unparseable_or_non_object_block_is_a_payload_error(self, body: str) -> None:
        with pytest.raises(OutputValidationError) as exc:
            extract_final_message_outputs(f"```json\n{body}\n```", "n")
        assert exc.value.key == "<payload>"
        assert exc.value.expected_type == "object"

    def test_render_round_trips_through_extract(self) -> None:
        payload = {"summary": "s", "keywords": ["a", "b"], "score": 3}
        assert extract_final_message_outputs(render_final_message_block(payload), "n") == payload


class TestOutputDeliveryParsing:
    """AC-003: the mode is opt-in per node and misuse fails at startup."""

    def _config(self, tmp_path: Path, nodes: dict):
        h.write_contract(tmp_path, "my-agent")
        return load_pipeline_config(
            h.write_yaml(tmp_path, h.minimal_pipeline(nodes)), workspace_root=tmp_path
        )

    def test_final_message_on_an_agent_node(self, tmp_path: Path) -> None:
        config = self._config(
            tmp_path,
            {
                "ask": {
                    "type": "agent",
                    "prompt": "go",
                    "outputs": {"answer": {"type": "string"}},
                    "output_delivery": "final_message",
                }
            },
        )
        node = next(n for n in config.nodes if n.id == "ask")
        assert node.output_delivery is OutputDelivery.FINAL_MESSAGE

    def test_defaults_to_write_output(self, tmp_path: Path) -> None:
        config = self._config(tmp_path, {"ask": {"type": "agent", "contract": "my-agent"}})
        node = next(n for n in config.nodes if n.id == "ask")
        assert node.output_delivery is OutputDelivery.WRITE_OUTPUT

    @pytest.mark.parametrize(
        "node",
        [
            {"type": "script", "script": "echo hi", "output_delivery": "final_message"},
            {"type": "agent", "contract": "my-agent", "output_delivery": "stdout"},
            {"type": "agent", "contract": "my-agent", "output_delivery": True},
            {"type": "agent", "contract": "my-agent", "output_delivery": None},
        ],
    )
    def test_misuse_is_rejected(self, tmp_path: Path, node: dict) -> None:
        h.write_contract(tmp_path, "my-agent")
        path = h.write_yaml(tmp_path, h.minimal_pipeline({"ask": node}))
        with pytest.raises(PipelineStartupError):
            load_pipeline_config(path, workspace_root=tmp_path)

    def test_final_message_without_declared_outputs_is_refused_at_startup(
        self, tmp_path: Path
    ) -> None:
        path = h.write_yaml(
            tmp_path,
            h.minimal_pipeline(
                {"ask": {"type": "agent", "prompt": "go", "output_delivery": "final_message"}}
            ),
        )
        h.write_default_binding(tmp_path, {})
        with pytest.raises(PipelineStartupError, match="requires the node to declare output keys"):
            validate_pipeline_startup(tmp_path, path)

    def test_both_modes_validate_on_one_pipeline(self, tmp_path: Path) -> None:
        outputs = {"answer": {"type": "string"}}
        h.write_default_binding(tmp_path, {})
        path = h.write_yaml(
            tmp_path,
            h.minimal_pipeline(
                {
                    "viamsg": {
                        "type": "agent",
                        "prompt": "go",
                        "outputs": outputs,
                        "output_delivery": "final_message",
                    },
                    "viatool": {"type": "agent", "prompt": "go", "outputs": outputs},
                }
            ),
        )
        config = validate_pipeline_startup(tmp_path, path)
        deliveries = {node.id: node.output_delivery for node in config.nodes}
        assert deliveries == {
            "viamsg": OutputDelivery.FINAL_MESSAGE,
            "viatool": OutputDelivery.WRITE_OUTPUT,
        }


class _FinalMessageRun:
    """A two-agent pipeline (one node per delivery mode) run with a patched executor."""

    def __init__(self, tmp_path: Path) -> None:
        self.tmp_path = tmp_path
        contracts_dir = tmp_path / ".artalized" / "contracts"
        contracts_dir.mkdir(parents=True, exist_ok=True)
        (contracts_dir / "summary.json").write_text(json.dumps(_CONTRACT))
        (tmp_path / ".artalized" / "nodes" / "summary").mkdir(parents=True, exist_ok=True)
        h.write_default_binding(tmp_path, {"summary": "summary"})
        self.pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "final_node": {
                        "type": "agent",
                        "contract": "summary",
                        "output_delivery": "final_message",
                        "retry_budget": 1,
                        "input": {"text": "seed"},
                    },
                }
            ),
        )
        self.store = SQLiteStateStore(tmp_path / "state.db")
        h.register(self.store, "pipe-final")
        self.prompts: list[str | None] = []

    def run(self, replies: list[str], write_rows: dict | None = None) -> None:
        """Run the pipeline, answering each executor call with the next entry of ``replies``."""
        pending = list(replies)

        def fake_execute(node, config, workspace_root, model_mapping, pipeline_id, *a, **kwargs):
            self.prompts.append(node.additional_context)
            run_id = kwargs.get("run_id") or pipeline_id
            for key, value in (write_rows or {}).items():
                self.store.set_variable(run_id, f"nodes.{node.id}.output", key, value, "string")
            return pending.pop(0), None

        with patch("artalized_pipeline.engine.execute_node", side_effect=fake_execute):
            run_pipeline("pipe-final", self.pipeline_path, self.tmp_path, self.store)

    def stored(self, key: str) -> str | None:
        return self.store.get_variable("pipe-final", "nodes.final_node.output", key)


class TestFinalMessageValidationParity:
    """AC-001: validated exactly as write_output validates, with the same retry budget."""

    def test_conforming_block_is_stored_under_the_node_scope(self, tmp_path: Path) -> None:
        run = _FinalMessageRun(tmp_path)
        run.run(["Done.\n" + _block({"summary": "s", "keywords": ["a", "b"], "score": 2})])
        assert run.stored("summary") == "s"
        assert run.stored("keywords") == json.dumps(["a", "b"])
        assert (
            run.store.get_variable_type("pipe-final", "nodes.final_node.output", "keywords")
            == "list"
        )
        assert run.stored("score") == json.dumps(2)

    def test_json_string_values_are_coerced(self, tmp_path: Path) -> None:
        run = _FinalMessageRun(tmp_path)
        run.run([_block({"summary": "s", "keywords": json.dumps(["a"]), "score": "4"})])
        assert run.stored("keywords") == json.dumps(["a"])
        assert run.stored("score") == json.dumps(4)

    @pytest.mark.parametrize(
        "payload,key,expected_type",
        [
            ({"keywords": ["a"]}, "summary", "string"),
            ({"summary": "s"}, "keywords", "list"),
            ({"summary": "s", "keywords": "not a list"}, "keywords", "list"),
            ({"summary": "s", "keywords": [1]}, "keywords", "list item 0 (string)"),
            ({"summary": "s", "keywords": ["a"], "decision": "maybe"}, "decision", None),
            ({"summary": "s", "keywords": ["a"], "extra": 1}, "extra", "<undeclared>"),
            ({"summary": None, "keywords": ["a"]}, "summary", "string"),
        ],
    )
    def test_invalid_payloads_fail_the_node_after_the_retry_budget(
        self, tmp_path: Path, payload: dict, key: str, expected_type: str | None
    ) -> None:
        run = _FinalMessageRun(tmp_path)
        with pytest.raises(OutputValidationError) as exc:
            run.run([_block(payload), _block(payload)])
        assert exc.value.code == OUTPUT_VALIDATION_FAILED
        assert exc.value.key == key
        if expected_type is not None:
            assert exc.value.expected_type == expected_type
        assert len(run.prompts) == 2

    @pytest.mark.parametrize("final_message", ["no structured block", "```json\n{oops\n```"])
    def test_missing_or_unparseable_block_fails_with_a_named_error(
        self, tmp_path: Path, final_message: str
    ) -> None:
        run = _FinalMessageRun(tmp_path)
        with pytest.raises(OutputValidationError) as exc:
            run.run([final_message, final_message])
        assert exc.value.key == "<payload>"
        assert exc.value.node_id == "final_node"

    def test_retry_reprompts_for_a_complete_block_and_then_succeeds(self, tmp_path: Path) -> None:
        run = _FinalMessageRun(tmp_path)
        run.run(["forgot the block", _block({"summary": "s", "keywords": ["a"]})])
        assert len(run.prompts) == 2
        assert run.prompts[0] is None
        assert "```json block holding every declared output key" in (run.prompts[1] or "")
        assert "write_output" not in (run.prompts[1] or "")
        assert run.stored("summary") == "s"

    def test_write_output_rows_are_not_merged_into_the_outputs(self, tmp_path: Path) -> None:
        run = _FinalMessageRun(tmp_path)
        # A stray write_output row for an undeclared key would fail an
        # undeclared-key check if it were merged; a row for a declared key must
        # not override the final message's value.
        run.run(
            [_block({"summary": "from the message", "keywords": ["a"]})],
            write_rows={"summary": "from write_output", "stray": "x"},
        )
        assert run.stored("summary") == "from the message"


class TestRetryReprompt:
    def _error(self) -> OutputValidationError:
        return OutputValidationError("n", "summary", "string", None, "missing")

    def test_write_output_node_is_told_to_rewrite_only_the_offending_key(self) -> None:
        node = PipelineNode(id="n", type=NodeType.AGENT, prompt="p")
        text = _output_retry_error_context(node, self._error())
        assert "call write_output again" in text
        assert "do not need to be resent" in text

    def test_final_message_node_is_told_to_resend_every_key(self) -> None:
        node = PipelineNode(
            id="n", type=NodeType.AGENT, prompt="p", output_delivery=OutputDelivery.FINAL_MESSAGE
        )
        text = _output_retry_error_context(node, self._error())
        assert "write_output" not in text
        assert "resend all of them" in text


class TestFinalMessageBrief:
    """AC-002: briefed to end with the block, and given no write_output directive."""

    _SCHEMA = {
        "summary": OutputField(type="string"),
        "keywords": OutputField(type="list", required=False),
    }

    def _node(self, delivery: OutputDelivery) -> PipelineNode:
        return PipelineNode(
            id="n",
            type=NodeType.AGENT,
            prompt="p",
            output_schema=dict(self._SCHEMA),
            output_delivery=delivery,
        )

    def test_final_message_manifest_names_the_block_and_omits_the_write_output_directive(
        self, tmp_path: Path
    ) -> None:
        manifest = _build_io_manifest(self._node(OutputDelivery.FINAL_MESSAGE), tmp_path)
        assert manifest is not None
        assert "```json block" in manifest
        assert "Do not call `write_output`" in manifest
        assert "ONE `write_output` call" not in manifest
        assert "Call `write_output` for each required key" not in manifest
        assert "- `summary` (required, string)" in manifest
        assert "- `keywords` (optional, list)" in manifest

    def test_write_output_manifest_is_unchanged(self, tmp_path: Path) -> None:
        manifest = _build_io_manifest(self._node(OutputDelivery.WRITE_OUTPUT), tmp_path)
        assert manifest is not None
        assert "write_output" in manifest
        assert "```json" not in manifest

    def test_final_message_node_gets_no_up_front_write_output_advertisement(
        self, tmp_path: Path
    ) -> None:
        assert (
            _certainly_needed_output_keys(self._node(OutputDelivery.FINAL_MESSAGE), tmp_path) == ()
        )
        assert _certainly_needed_output_keys(self._node(OutputDelivery.WRITE_OUTPUT), tmp_path) == (
            "summary",
            "keywords",
        )


class TestScriptedFinalMessage:
    def test_json_object_fixture_becomes_the_structured_block(self) -> None:
        wrapped = _scripted_final_message(json.dumps({"summary": "s"}))
        assert extract_final_message_outputs(wrapped, "n") == {"summary": "s"}

    @pytest.mark.parametrize("text", ["free text", "[1, 2]"])
    def test_other_fixtures_pass_through_untouched(self, text: str) -> None:
        assert _scripted_final_message(text) == text
