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

"""Covers task-03 (REQ-EXTENSION-027 AC-003): a ``script`` node that names a
``command:`` directly instead of a generated shim. Two layers of coverage:

* ``TestBuildCommandNodeScript`` runs the generated wrapper body through a
  real ``/bin/sh`` (no sandbox, no mocking) to prove the input-decode /
  output-parsing contract byte-for-byte, mirroring what the deleted
  generated shims did.
* ``TestExecuteScriptNodeCommand`` drives ``execute_script_node`` itself
  (mocking ``spawn_extension`` the same way the rest of this suite does) to
  prove the engine actually wraps ``node.command`` this way at dispatch.
"""

import json
import subprocess
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from artalized_pipeline import command_node_shim
from artalized_pipeline.models import NodeType, PipelineNode
from artalized_pipeline.runner import _build_command_node_script, execute_script_node


def _run_sh(script: str, stdin_text: str = "") -> subprocess.CompletedProcess:
    # The engine dispatches every script node's body through `/bin/sh -c`
    # (`_stream_script`), so this helper matches that exactly rather than
    # bash -- proving the wrapper stays POSIX-`sh`-portable.
    return subprocess.run(
        ["/bin/sh", "-c", script],
        input=stdin_text,
        capture_output=True,
        text=True,
    )


class TestBuildCommandNodeScript:
    def test_command_with_declared_outputs_emits_json(self):
        # Declared output keys the command's `NAME=VALUE` lines are matched
        # against are the exact (lowercase) declared names -- only the
        # *input* decode side upper-cases (see `merge_pr.sh`/`detect_pr.sh`,
        # the two shims this wrapper's shape was mirrored from).
        script = _build_command_node_script(
            'printf \'foo=%s\\nbar=%s\\n\' "$X" "$Y"', ("foo", "bar")
        )
        result = _run_sh(script, stdin_text='{"x": "hello", "y": "world"}')
        assert result.returncode == 0
        assert result.stdout.strip() == '{"foo": "hello", "bar": "world"}'

    def test_declared_outputs_land_in_the_output_file_when_the_engine_provides_one(
        self, tmp_path: Path
    ):
        # REQ-PIPELINE-034 AC-004: under the engine every script node has an
        # ``$ARTALIZED_OUTPUT_FILE``, and that file -- not stdout -- is the
        # typed-output channel the engine reads. Stdout stays clean so the
        # ``outputs.<name>: "stdout"`` shorthand and streaming keep working.
        output_file = tmp_path / "out.json"
        script = _build_command_node_script("printf 'foo=%s\n' hello", ("foo",))
        result = subprocess.run(
            ["/bin/sh", "-c", script],
            input="{}",
            capture_output=True,
            text=True,
            env={"PATH": "/usr/bin:/bin", "ARTALIZED_OUTPUT_FILE": str(output_file)},
        )
        assert result.returncode == 0, result.stderr
        assert result.stdout == ""
        assert json.loads(output_file.read_text()) == {"foo": "hello"}

    @pytest.mark.parametrize(
        ("printed", "expected"),
        [("", {"entry": "from the file"}), ("echo entry=printed", {"entry": "printed"})],
    )
    def test_json_the_command_wrote_itself_is_kept(
        self, tmp_path: Path, printed: str, expected: dict
    ) -> None:
        output_file = tmp_path / "output.json"
        command = f"""printf '{{"entry": "from the file"}}' > "$ARTALIZED_OUTPUT_FILE"; {printed}"""
        script = _build_command_node_script(command, ("entry",))

        subprocess.run(
            ["/bin/sh", "-c", script],
            check=True,
            capture_output=True,
            env={"PATH": "/usr/bin:/bin", "ARTALIZED_OUTPUT_FILE": str(output_file)},
        )

        assert json.loads(output_file.read_text(encoding="utf-8")) == expected

    def test_a_stdout_shorthand_only_node_passes_stdout_through(self):
        # The shorthand's value *is* the command's last stdout line, so the
        # body neither parses nor redirects it -- unlike a node with no
        # outputs at all, whose stdout goes to stderr.
        script = _build_command_node_script("echo hello", (), passthrough_stdout=True)
        result = _run_sh(script, "{}")
        assert result.returncode == 0
        assert result.stdout.strip() == "hello"
        assert script.rstrip().endswith("echo hello")

    def test_command_with_no_outputs_sends_output_to_stderr(self):
        script = _build_command_node_script("echo plain output", ())
        result = _run_sh(script)
        assert result.returncode == 0
        assert result.stdout == ""
        assert "plain output" in result.stderr

    def test_missing_declared_output_key_stays_absent(self):
        # The command only ever emits FOO; BAR is declared but never
        # produced, so it must stay absent from the JSON rather than being
        # defaulted to "" -- that is what lets `required:` still fail on it.
        script = _build_command_node_script("printf 'foo=%s\\n' \"$X\"", ("foo", "bar"))
        result = _run_sh(script, stdin_text='{"x": "hello"}')
        assert result.returncode == 0
        assert result.stdout.strip() == '{"foo": "hello"}'

    def test_shell_quoted_value_round_trips(self):
        script = _build_command_node_script(
            "python3 -c \"import shlex; print('foo=' + shlex.quote('has space'))\"",
            ("foo",),
        )
        result = _run_sh(script)
        assert result.returncode == 0
        assert result.stdout.strip() == '{"foo": "has space"}'

    def test_nonzero_exit_surfaces_stdout_and_stderr(self):
        script = _build_command_node_script(
            "echo partial-out; echo partial-err >&2; exit 1", ("foo",)
        )
        result = _run_sh(script)
        assert result.returncode == 1
        assert "partial-out" in result.stderr
        assert "partial-err" in result.stderr
        # stdout must stay clean even on failure, so the engine's error
        # message (built from stdout+stderr) is the only place this reaches.
        assert result.stdout == ""

    def test_absent_key_is_absent_not_empty_when_no_input_provided(self):
        script = _build_command_node_script("printf 'foo=%s\\n' \"${X:-}\"", ("foo",))
        result = _run_sh(script, stdin_text="")
        assert result.returncode == 0
        # FOO is emitted with an empty value here (produced-but-empty), which
        # is distinct from never being emitted at all -- both states must be
        # representable, and this covers "produced and empty".
        assert result.stdout.strip() == '{"foo": ""}'


class TestExecuteScriptNodeCommand:
    def test_startup_refuses_both_script_and_command(self):
        from artalized_pipeline.engine import _validate_node_type_fields

        node = PipelineNode(id="n", type=NodeType.SCRIPT, script="echo hi", command="echo hi")
        errors: list[str] = []
        _validate_node_type_fields(node, errors)
        assert any("exactly one" in e for e in errors)

    def test_startup_refuses_neither_script_nor_command(self):
        from artalized_pipeline.engine import _validate_node_type_fields

        node = PipelineNode(id="n", type=NodeType.SCRIPT)
        errors: list[str] = []
        _validate_node_type_fields(node, errors)
        assert any("requires" in e for e in errors)

    def test_command_node_wraps_command_before_dispatch(self, tmp_path: Path):
        node = PipelineNode(id="build", type=NodeType.SCRIPT, command="echo hi")

        async def fake_proc(*args, **kwargs):
            from tests.test_runner import _mock_async_proc

            return _mock_async_proc(stdout_lines=["{}\n"])

        with patch(
            "artalized_pipeline.runner.spawn_extension",
            new_callable=AsyncMock,
            side_effect=fake_proc,
        ) as mock_exec:
            execute_script_node(node, tmp_path)

        argv = mock_exec.call_args[0][0]
        assert argv[:2] == ["/bin/sh", "-c"]
        dispatched_script = argv[2]
        assert "eval \"$(python3 -c '" in dispatched_script
        assert dispatched_script.rstrip().endswith("echo hi >&2")

    def test_plain_script_node_dispatch_unchanged(self, tmp_path: Path):
        # A `script:` node (no `command:`) must dispatch byte-for-byte what
        # it always has -- no input-decode wrapper added around it.
        node = PipelineNode(id="build", type=NodeType.SCRIPT, script="echo hi")

        async def fake_proc(*args, **kwargs):
            from tests.test_runner import _mock_async_proc

            return _mock_async_proc(stdout_lines=["hi\n"])

        with patch(
            "artalized_pipeline.runner.spawn_extension",
            new_callable=AsyncMock,
            side_effect=fake_proc,
        ) as mock_exec:
            execute_script_node(node, tmp_path)

        argv = mock_exec.call_args[0][0]
        assert argv == ["/bin/sh", "-c", "echo hi"]

    def test_capabilities_still_enforced_for_command_node(self, tmp_path: Path):
        from artalized_pipeline.node_capabilities import NodeCapabilities

        node = PipelineNode(
            id="build",
            type=NodeType.SCRIPT,
            command="curl https://example.com",
            capabilities=NodeCapabilities(network=True),
        )

        async def fake_proc(*args, **kwargs):
            from tests.test_runner import _mock_async_proc

            return _mock_async_proc(stdout_lines=["ok\n"])

        with patch(
            "artalized_pipeline.runner.spawn_extension",
            new_callable=AsyncMock,
            side_effect=fake_proc,
        ):
            with (
                patch("artalized_pipeline.runner.convey") as mock_convey,
                patch("artalized_pipeline.runner.load_capability_policy"),
            ):
                from artalized_pipeline.node_capabilities import ConveyedCapabilities

                mock_convey.return_value = ConveyedCapabilities(
                    network=True, credentials={}, executables={}, withheld=()
                )
                execute_script_node(node, tmp_path)

            # The capability declaration was consulted (convey called with
            # this node's declared capabilities) exactly as it is for a
            # plain `script:` node -- the command path does not bypass it.
            mock_convey.assert_called_once()
            assert mock_convey.call_args[0][0] is node.capabilities


class TestCommandShimHardening:
    """The three defects the shared shim (`command_node_shim`) was extracted to fix.

    Each ran through a real ``/bin/sh``, the same way
    ``TestBuildCommandNodeScript`` does, because the shim is shell plus
    embedded Python and only an execution proves it.
    """

    def _run(self, body: str, payload: dict) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["/bin/sh", "-c", body],
            input=json.dumps(payload),
            capture_output=True,
            text=True,
        )

    def test_a_multi_word_output_value_is_not_truncated(self) -> None:
        """`parts[0]` kept only the first word of an unquoted value."""
        body = _build_command_node_script('printf "GREETING=%s\\n" "hello world"', ("GREETING",))
        result = self._run(body, {})
        assert json.loads(result.stdout) == {"GREETING": "hello world"}

    def test_a_shell_quoted_output_value_is_unquoted_exactly_once(self) -> None:
        """The rejoin must not disturb the well-behaved quoted case."""
        body = _build_command_node_script('printf "NAME=%s\\n" "\'ada lovelace\'"', ("NAME",))
        result = self._run(body, {})
        assert json.loads(result.stdout) == {"NAME": "ada lovelace"}

    def test_decoded_inputs_are_exported_so_a_child_process_sees_them(self) -> None:
        """The docstring promised the environment; plain assignments gave the
        shim's own shell only, so anything the command shelled out to saw
        nothing."""
        body = _build_command_node_script('sh -c \'printf "SEEN=%s\\n" "$NAME"\'', ("SEEN",))
        result = self._run(body, {"name": "ada"})
        assert json.loads(result.stdout) == {"SEEN": "ada"}

    def test_a_non_identifier_input_key_is_refused_not_evaluated(self, tmp_path: Path) -> None:
        """Keys are interpolated into an `eval`-ed assignment, and node inputs
        are the untrusted boundary.

        The marker lives under `tmp_path` rather than a fixed name in the
        system temp dir: a shared path races under `pytest-xdist` and can fail
        on another user's leftover file.
        """
        marker = tmp_path / "injection_probe"
        body = _build_command_node_script('printf "OK=%s\\n" yes', ("OK",))
        result = self._run(body, {f"bad-key; touch {marker}": "x", "good": "1"})
        assert not marker.exists(), "the injected command executed"
        assert "refused non-identifier input key" in result.stderr
        # The well-formed sibling key still decodes, and the node still runs.
        assert json.loads(result.stdout) == {"OK": "yes"}

    def test_a_structured_input_is_json_encoded_not_a_python_repr(self) -> None:
        """`str({'a': True})` yields `{'a': True}`, which no consumer parses.

        The command echoes ``$META`` back shell-quoted, which is the output
        convention the parse side documents -- a value carrying spaces or
        quotes must be quoted by the command, and JSON carries both.
        """
        body = _build_command_node_script(
            'printf "META=%s\\n" "$(printf %s "$META" | sed "s/.*/\'&\'/")"',
            ("META",),
        )
        result = self._run(body, {"meta": {"a": True}})
        assert json.loads(json.loads(result.stdout)["META"]) == {"a": True}

    def test_an_unquoted_json_output_value_is_a_command_side_convention_error(
        self,
    ) -> None:
        """Documents the boundary of the fix rather than overclaiming it.

        The rejoin recovers an unquoted multi-WORD value, but it cannot
        recover quotes the command never emitted: `shlex` strips them. A
        command emitting raw JSON unquoted therefore still loses the inner
        quoting, and that is a defect in the command, not in the shim.
        """
        body = _build_command_node_script('printf "META=%s\\n" \'{"a": true}\'', ("META",))
        result = self._run(body, {})
        assert json.loads(result.stdout)["META"] == "{a: true}"

    def test_a_quoted_value_spanning_lines_round_trips(self) -> None:
        """A newline cannot be written inside one shlex line, so a well-formed
        multi-line value spans lines and the parse must join them back
        (REQ-EXTENSION-078)."""
        body = _build_command_node_script(
            "python3 -c \"import shlex; print('NAME=' + shlex.quote('it' + chr(39) + 's one' + chr(10) + 'two'))\"; "
            "printf 'OTHER=%s\\n' after",
            ("NAME", "OTHER"),
        )
        result = self._run(body, {})
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout) == {"NAME": "it's one\ntwo", "OTHER": "after"}

    def test_a_quote_that_never_closes_still_fails_the_node(self) -> None:
        """Malformed output keeps failing rather than swallowing the rest of stdout silently."""
        body = _build_command_node_script('printf "NAME=\'open\\nOTHER=x\\n"', ("NAME", "OTHER"))
        result = self._run(body, {})
        assert result.returncode != 0
        assert "No closing quotation" in result.stderr

    @pytest.mark.parametrize(
        "value",
        [
            "it's",
            'say "hi"',
            "back\\slash",
            "line one\nline two",
            "trailing newline\n",
            "",
            "$HOME `id` ; exit 1",
            "mixed 'single' \"double\" \\ and\nnewline",
        ],
    )
    def test_quoted_output_line_publishes_any_value_unchanged(self, value: str) -> None:
        """`quoted_output_line` is the emitter every generated coalescing node uses (REQ-EXTENSION-078)."""
        body = _build_command_node_script(
            command_node_shim.quoted_output_line("VALUE", '"$INPUT"'),
            ("VALUE",),
        )
        result = self._run(body, {"input": value})
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout) == {"VALUE": value}

    def test_the_engine_and_the_generator_share_one_shim(self) -> None:
        """Both copies had independently grown the same truncation defect."""
        body = _build_command_node_script("true", ("X",))
        assert command_node_shim.INPUT_DECODE in body
        assert command_node_shim.OUTPUT_PARSE_LINES[0] in body
