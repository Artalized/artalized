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

"""Script-node invocation channels and optional CLI args template (REQ-PIPELINE-034).

Covers the AC-009 engine/runner unit-test matrix: the env-var and input-file
channels are always populated; `invoke.args` renders `{name}` and `{name[*]}`;
the output-file payload is parsed and validated; `outputs.<name>: "stdout"` is
parsed from stdout; the REQ-PIPELINE-020 `mode: stdout` conflict is rejected at
registration; and an oversize resolved input is left out of the environment (REQ-BUG-032).
"""

import json

import pytest

import tests._helpers as h
from artalized_pipeline.engine import (
    PipelineStartupError,
    load_pipeline_config,
    validate_pipeline_startup,
)
from artalized_pipeline.models import InvokeConfig, NodeType, PipelineNode
from artalized_pipeline.output_schema import OutputField
from artalized_pipeline.runner import (
    _ENV_VAR_MAX_BYTES,
    NodeExecutionError,
    _build_input_channel_env,
    execute_script_node,
    render_invoke_args,
)

# ---------------------------------------------------------------------------
# AC-001: env-var and input-file channels always populated
# ---------------------------------------------------------------------------


class TestInvocationChannelsAlwaysPopulated:
    def test_env_var_channel_populated(self, tmp_path):
        """One ARTALIZED_INPUT_<name> env var per resolved input scalar."""
        node = PipelineNode(
            id="worker",
            type=NodeType.SCRIPT,
            script='echo "src=$ARTALIZED_INPUT_src mode=$ARTALIZED_INPUT_mode"',
        )
        output = execute_script_node(
            node, tmp_path, resolved_inputs={"src": "feature-x", "mode": "fast"}
        )
        assert "src=feature-x" in output
        assert "mode=fast" in output

    def test_input_file_channel_populated(self, tmp_path):
        """$ARTALIZED_INPUT_FILE carries the full resolved input map as JSON."""
        node = PipelineNode(
            id="worker",
            type=NodeType.SCRIPT,
            script='cat "$ARTALIZED_INPUT_FILE"',
        )
        output = execute_script_node(node, tmp_path, resolved_inputs={"a": "1", "b": "two"})
        assert json.loads(output) == {"a": "1", "b": "two"}

    def test_input_file_written_even_with_no_resolved_inputs(self, tmp_path):
        """A node with no `input:` block still gets an (empty) input file."""
        node = PipelineNode(id="worker", type=NodeType.SCRIPT, script='cat "$ARTALIZED_INPUT_FILE"')
        output = execute_script_node(node, tmp_path, resolved_inputs=None)
        assert json.loads(output) == {}

    def test_output_file_path_always_available(self, tmp_path):
        """$ARTALIZED_OUTPUT_FILE names a real, writable, initially-empty file."""
        node = PipelineNode(
            id="worker",
            type=NodeType.SCRIPT,
            script='test -f "$ARTALIZED_OUTPUT_FILE" && echo present || echo missing',
        )
        output = execute_script_node(node, tmp_path)
        assert "present" in output

    def test_output_file_cleaned_up_after_execution(self, tmp_path):
        """The temp output file does not leak past the node's execution."""
        node = PipelineNode(
            id="worker", type=NodeType.SCRIPT, script='echo "$ARTALIZED_OUTPUT_FILE"'
        )
        output_file_path = execute_script_node(node, tmp_path).strip()
        from pathlib import Path

        assert not Path(output_file_path).exists()


# ---------------------------------------------------------------------------
# AC-002 / AC-003: invoke.args template rendering
# ---------------------------------------------------------------------------


class TestRenderInvokeArgs:
    def test_scalar_interpolation(self):
        rendered = render_invoke_args(["--name", "{name}"], {"name": "Ada"}, "node-1")
        assert rendered == ["--name", "Ada"]

    def test_substring_scalar_interpolation(self):
        rendered = render_invoke_args(["--branch={name}"], {"name": "feature-x"}, "node-1")
        assert rendered == ["--branch=feature-x"]

    def test_list_expansion_repeats_preceding_flag(self):
        rendered = render_invoke_args(
            ["--file", "{files[*]}"],
            {"files": json.dumps(["a.txt", "b.txt", "c.txt"])},
            "node-1",
        )
        assert rendered == ["--file", "a.txt", "--file", "b.txt", "--file", "c.txt"]

    def test_list_expansion_without_preceding_flag(self):
        rendered = render_invoke_args(["{files[*]}"], {"files": json.dumps(["a", "b"])}, "node-1")
        assert rendered == ["a", "b"]

    def test_literal_and_templated_args_mixed(self):
        rendered = render_invoke_args(["--verbose", "--name", "{name}"], {"name": "Ada"}, "node-1")
        assert rendered == ["--verbose", "--name", "Ada"]

    def test_missing_scalar_input_raises(self):
        with pytest.raises(NodeExecutionError, match="name"):
            render_invoke_args(["--name", "{name}"], {}, "node-1")

    def test_list_placeholder_on_non_list_value_raises(self):
        with pytest.raises(NodeExecutionError, match="files"):
            render_invoke_args(["{files[*]}"], {"files": "not-a-list"}, "node-1")

    def test_invoke_args_rendered_into_real_invocation_file_reference(self, tmp_path):
        """End-to-end: invoke.args reaches a file-referenced script's argv --
        the primary use case (AC-002's "wrapping existing command-line tools")."""
        tool = tmp_path / "tool.py"
        tool.write_text("#!/usr/bin/env python3\nimport sys\nprint(' '.join(sys.argv[1:]))\n")
        tool.chmod(0o755)
        node = PipelineNode(
            id="worker",
            type=NodeType.SCRIPT,
            script="tool.py",
            invoke_config=InvokeConfig(args=["--name", "{name}", "--tag", "{tags[*]}"]),
        )
        output = execute_script_node(
            node,
            tmp_path,
            resolved_inputs={"name": "Ada", "tags": json.dumps(["x", "y"])},
        )
        assert "--name Ada --tag x --tag y" in output

    def test_invoke_args_rendered_into_inline_body_via_positional_params(self, tmp_path):
        """An inline body opts in to invoke.args by reading "$@" explicitly."""
        node = PipelineNode(
            id="worker",
            type=NodeType.SCRIPT,
            script='python3 -c "import sys; print(\' \'.join(sys.argv[1:]))" "$@"',
            invoke_config=InvokeConfig(args=["--name", "{name}", "--tag", "{tags[*]}"]),
        )
        output = execute_script_node(
            node,
            tmp_path,
            resolved_inputs={"name": "Ada", "tags": json.dumps(["x", "y"])},
        )
        assert "--name Ada --tag x --tag y" in output


# ---------------------------------------------------------------------------
# AC-004 / AC-005: output-file capture, validation, and the "stdout" shorthand
# ---------------------------------------------------------------------------


class TestOutputFileCaptureAndValidation:
    def test_output_file_parsed_and_validated(self, tmp_path):
        node = PipelineNode(
            id="worker",
            type=NodeType.SCRIPT,
            script='printf \'{"summary": "ok", "score": 3}\' > "$ARTALIZED_OUTPUT_FILE"',
            output_schema={
                "summary": _field("string"),
                "score": _field("number"),
            },
        )
        output = execute_script_node(node, tmp_path)
        assert json.loads(output) == {"summary": "ok", "score": 3}

    def test_missing_required_output_after_exit_zero_is_captured_as_empty(self, tmp_path):
        """Exit 0 with nothing written to the output file: the engine's own
        `_parse_captured_outputs`/`validate_outputs` surfaces the "required
        output missing" failure from this empty text (AC-004)."""
        node = PipelineNode(
            id="worker",
            type=NodeType.SCRIPT,
            script="true",
            output_schema={"summary": _field("string")},
        )
        output = execute_script_node(node, tmp_path)
        assert output.strip() == ""

    def test_stdout_shorthand_captures_last_nonempty_line(self, tmp_path):
        node = PipelineNode(
            id="worker",
            type=NodeType.SCRIPT,
            script='echo "diagnostic line"; echo "final-value"',
            stdout_output_keys=frozenset({"result"}),
        )
        output = execute_script_node(node, tmp_path)
        assert json.loads(output) == {"result": "final-value"}

    def test_stdout_shorthand_does_not_require_output_file(self, tmp_path):
        """A node using only the "stdout" shorthand never needs $ARTALIZED_OUTPUT_FILE."""
        node = PipelineNode(
            id="worker",
            type=NodeType.SCRIPT,
            script="echo captured-value",
            stdout_output_keys=frozenset({"value"}),
        )
        output = execute_script_node(node, tmp_path)
        assert json.loads(output) == {"value": "captured-value"}

    def test_stdout_shorthand_merges_with_output_file_keys(self, tmp_path):
        """A node may mix the output-file channel and the stdout shorthand."""
        node = PipelineNode(
            id="worker",
            type=NodeType.SCRIPT,
            script=(
                'printf \'{"detail": "from-file"}\' > "$ARTALIZED_OUTPUT_FILE"; echo "from-stdout"'
            ),
            output_schema={"detail": _field("string")},
            stdout_output_keys=frozenset({"summary"}),
        )
        output = execute_script_node(node, tmp_path)
        assert json.loads(output) == {"detail": "from-file", "summary": "from-stdout"}


# ---------------------------------------------------------------------------
# AC-005 parsing + AC-006/AC-006a: registration-time parsing and conflicts
# ---------------------------------------------------------------------------


class TestOutputsParsingAndConflicts:
    def test_stdout_shorthand_parses_into_stdout_output_keys(self, tmp_path):
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {"worker": {"type": "script", "script": "echo hi", "outputs": {"value": "stdout"}}}
            ),
        )
        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)
        node = next(n for n in config.nodes if n.id == "worker")
        assert node.stdout_output_keys == frozenset({"value"})
        # The shorthand also registers as a required "string" schema entry
        # for validation purposes (AC-005).
        assert set(node.output_schema) == {"value"}
        assert node.output_schema["value"].type == "string"
        assert node.output_schema["value"].required is True

    def test_mode_stdout_and_per_key_stdout_shorthand_conflict_rejected(self, tmp_path):
        """AC-006/AC-006a: 020's routing 'mode: stdout' and 034's per-key
        "stdout" shorthand cannot share the same node's single stdout line."""
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "worker": {
                        "type": "script",
                        "script": "echo hi",
                        "outputs": {
                            "mode": "stdout",
                            "map": {"ok": "proceed"},
                            "captured": "stdout",
                        },
                    }
                }
            ),
        )
        with pytest.raises((ValueError, PipelineStartupError)) as exc:
            load_pipeline_config(pipeline_path, workspace_root=tmp_path)
        message = str(exc.value)
        assert "stdout" in message
        assert "worker" in message

    def test_mode_return_code_with_per_key_stdout_shorthand_is_not_a_conflict(self, tmp_path):
        """The conflict is scoped to 'mode: stdout' specifically -- a
        return_code-routed node declaring an unrelated extra key is not
        rejected by the AC-006 conflict check (structural key validation is a
        separate, pre-existing concern)."""
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "worker": {
                        "type": "script",
                        "script": "echo hi",
                        "outputs": {
                            "mode": "return_code",
                            "map": {"0": "success", "1": "failure"},
                        },
                    }
                }
            ),
        )
        config = load_pipeline_config(pipeline_path, workspace_root=tmp_path)
        node = next(n for n in config.nodes if n.id == "worker")
        assert node.outputs_config is not None
        assert node.outputs_config.mode == "return_code"


# ---------------------------------------------------------------------------
# REQ-BUG-032 (supersedes REQ-PIPELINE-034 AC-007): an input above the
# per-variable ceiling is left out of the environment, never refused
# ---------------------------------------------------------------------------


_OVERSIZE_BYTES = 32 * 1024


class TestOversizeInputLeftOutOfTheEnvironment:
    def test_oversize_input_reaches_the_script_whole_through_the_input_file(self, tmp_path):
        node = PipelineNode(
            id="worker",
            type=NodeType.SCRIPT,
            script='cat "$ARTALIZED_INPUT_FILE"',
        )
        value = "abc" * (_OVERSIZE_BYTES // 3)
        output = execute_script_node(node, tmp_path, resolved_inputs={"payload": value})
        assert json.loads(output) == {"payload": value}

    def test_oversize_input_reaches_the_script_whole_through_stdin(self, tmp_path):
        node = PipelineNode(id="worker", type=NodeType.SCRIPT, script="cat")
        value = "abc" * (_OVERSIZE_BYTES // 3)
        inputs = {"payload": value}
        output = execute_script_node(
            node, tmp_path, upstream_input=json.dumps(inputs), resolved_inputs=inputs
        )
        assert json.loads(output) == inputs

    def test_oversize_input_sets_no_variable_and_is_named_as_omitted(self, tmp_path):
        node = PipelineNode(
            id="worker",
            type=NodeType.SCRIPT,
            script=(
                'echo "set=${ARTALIZED_INPUT_payload+yes}"; '
                'echo "small=$ARTALIZED_INPUT_small"; '
                'echo "omitted=$ARTALIZED_INPUT_OMITTED"'
            ),
        )
        resolved = {"payload": "x" * _OVERSIZE_BYTES, "small": "ok"}
        output = execute_script_node(node, tmp_path, resolved_inputs=resolved)
        assert "set=\n" in output
        assert "small=ok" in output
        assert "omitted=payload\n" in output

    def test_omitted_inputs_are_listed_comma_separated(self, tmp_path):
        node = PipelineNode(
            id="worker", type=NodeType.SCRIPT, script='echo "omitted=$ARTALIZED_INPUT_OMITTED"'
        )
        resolved = {"first": "x" * _OVERSIZE_BYTES, "mid": "ok", "last": "y" * _OVERSIZE_BYTES}
        output = execute_script_node(node, tmp_path, resolved_inputs=resolved)
        assert "omitted=first,last\n" in output

    def test_omitted_variable_is_unset_when_nothing_was_left_out(self, tmp_path):
        node = PipelineNode(
            id="worker",
            type=NodeType.SCRIPT,
            script='echo "omitted=${ARTALIZED_INPUT_OMITTED-unset}"',
        )
        output = execute_script_node(node, tmp_path, resolved_inputs={"small": "ok"})
        assert "omitted=unset" in output

    def test_input_at_the_size_ceiling_keeps_its_variable(self, tmp_path):
        node = PipelineNode(
            id="worker",
            type=NodeType.SCRIPT,
            script=(
                'echo -n "$ARTALIZED_INPUT_payload" | wc -c; '
                'echo "omitted=${ARTALIZED_INPUT_OMITTED-unset}"'
            ),
        )
        value = "x" * _ENV_VAR_MAX_BYTES
        output = execute_script_node(node, tmp_path, resolved_inputs={"payload": value})
        assert str(_ENV_VAR_MAX_BYTES) in output
        assert "omitted=unset" in output

    def test_the_ceiling_counts_utf8_bytes_not_characters(self, tmp_path):
        node = PipelineNode(
            id="worker", type=NodeType.SCRIPT, script='echo "omitted=$ARTALIZED_INPUT_OMITTED"'
        )
        value = "\u00e9" * (_ENV_VAR_MAX_BYTES // 2 + 1)
        assert len(value) <= _ENV_VAR_MAX_BYTES < len(value.encode("utf-8"))
        output = execute_script_node(node, tmp_path, resolved_inputs={"payload": value})
        assert "omitted=payload\n" in output

    def test_a_script_shaped_like_the_generated_wrapper_receives_a_22_kib_value(self, tmp_path):
        """Inputs decoded from the stdin JSON object, a JSON value written to a temp file for a CLI."""
        node = PipelineNode(
            id="record_plan",
            type=NodeType.SCRIPT,
            command=(
                'tasks_file="$(mktemp)"; printf \'%s\' "$TASKS" > "$tasks_file"; '
                'wc -c < "$tasks_file"; rm -f "$tasks_file"'
            ),
        )
        value = json.dumps([{"title": "t" * 1000} for _ in range(22)])
        assert len(value.encode("utf-8")) > 22 * 1000
        inputs = {"tasks": value}
        output = execute_script_node(
            node, tmp_path, upstream_input=json.dumps(inputs), resolved_inputs=inputs
        )
        assert output.strip() == str(len(value.encode("utf-8")))

    def test_an_input_named_omitted_never_shadows_the_omission_list(self, tmp_path):
        """The engine owns ARTALIZED_INPUT_OMITTED: an input named OMITTED reaches the script
        through the input file only, and is itself listed as omitted."""
        node = PipelineNode(
            id="worker",
            type=NodeType.SCRIPT,
            script='echo "omitted=$ARTALIZED_INPUT_OMITTED"; cat "$ARTALIZED_INPUT_FILE"',
        )
        resolved = {"OMITTED": "real value", "payload": "x" * _OVERSIZE_BYTES}
        output = execute_script_node(node, tmp_path, resolved_inputs=resolved)
        assert "omitted=OMITTED,payload\n" in output
        assert json.loads(output.split("\n", 1)[1]) == resolved

    def test_an_input_named_omitted_alone_is_listed_not_set(self):
        env = _build_input_channel_env({"OMITTED": "real value", "small": "ok"})
        assert env == {"ARTALIZED_INPUT_small": "ok", "ARTALIZED_INPUT_OMITTED": "OMITTED"}

    def test_the_builder_never_raises_on_input_size(self):
        env = _build_input_channel_env({"payload": "x" * (_ENV_VAR_MAX_BYTES * 100)})
        assert env == {"ARTALIZED_INPUT_OMITTED": "payload"}


# ---------------------------------------------------------------------------
# AC-010: implicit `output` channel removed for script
# ---------------------------------------------------------------------------


class TestImplicitOutputChannelRemoved:
    def test_reference_to_undeclared_output_rejected_at_registration(self, tmp_path):
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "a": {"type": "script", "script": "echo a"},
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "input": {"x": "${nodes.a.output}"},
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match="AC-010"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_declared_output_named_output_is_addressable(self, tmp_path):
        """A node MAY declare "output" as an explicit typed key -- AC-010 only
        removes the IMPLICIT fallback, not the name itself."""
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "a": {
                        "type": "script",
                        "script": "echo a",
                        "outputs": {"output": "stdout"},
                    },
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "input": {"x": "${nodes.a.output}"},
                    },
                }
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        assert len(config.nodes) == 2

    def test_declared_schema_does_not_additionally_expose_output(self, tmp_path):
        """A node with a declared schema exposes ONLY its declared keys --
        'output' is not additionally valid alongside them."""
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "a": {
                        "type": "script",
                        "script": "echo a",
                        "outputs": {"value": "stdout"},
                    },
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "input": {"x": "${nodes.a.output}"},
                    },
                }
            ),
        )
        with pytest.raises(PipelineStartupError, match="AC-010"):
            validate_pipeline_startup(tmp_path, pipeline_path)

    def test_inline_prompt_agent_implicit_output_unaffected(self, tmp_path):
        """AC-010 is scoped to script; an inline-prompt
        agent node with no declared outputs keeps the implicit 'output'
        channel (REQ-PIPELINE-036)."""
        h.write_model_mapping(tmp_path)
        pipeline_path = h.write_pipeline(
            tmp_path,
            h.minimal_pipeline(
                {
                    "a": {"type": "agent", "prompt": "Summarise the input."},
                    "b": {
                        "type": "script",
                        "script": "echo b",
                        "input": {"x": "${nodes.a.output}"},
                    },
                }
            ),
        )
        config = validate_pipeline_startup(tmp_path, pipeline_path)
        assert len(config.nodes) == 2


def _field(type_name: str, required: bool = True) -> OutputField:
    return OutputField(type=type_name, required=required)
