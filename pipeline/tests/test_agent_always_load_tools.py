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

"""REQ-PIPELINE-115: an agent node's certainly-needed engine tools are callable
on the first turn.

Asserts the mechanism on the built command line and environment: the node's
``--mcp-config`` entry for the artalized server carries the CLI's
``alwaysLoad: true`` and names the certainly-needed tools in
``ARTALIZED_ALWAYS_LOAD_TOOLS``; a node that certainly needs none keeps every
engine tool deferred.
"""

import json
from contextlib import contextmanager
from unittest.mock import AsyncMock, MagicMock, patch

from artalized_pipeline import runner as _runner
from artalized_pipeline.models import (
    ContextMode,
    NodeType,
    OutputDelivery,
    OutputField,
    PipelineConfig,
    PipelineNode,
)
from artalized_pipeline.runner import (
    ALWAYS_LOAD_TOOLS_ENV_VAR,
    _certainly_needed_engine_tools,
    build_mcp_config,
    execute_agent_node,
)


def _config() -> PipelineConfig:
    return PipelineConfig(id="pipe", ai_tool="claude", nodes=[])


@contextmanager
def _captured_spawn(tmp_path):
    """Run an agent node with a mocked spawn; yield (argv, mcp_config) holder."""
    proc = MagicMock()
    proc.pid = None
    proc.returncode = 0
    proc.stdout = MagicMock()
    proc.stdout.readline = AsyncMock(return_value=b"")
    proc.stderr = MagicMock()
    proc.stderr.readline = AsyncMock(return_value=b"")
    proc.wait = AsyncMock(return_value=0)
    captured: dict = {}
    real_write = _runner.write_mcp_config_file

    def _record(config, *places):
        captured["mcp_config"] = json.loads(json.dumps(config))
        return real_write(config, *places)

    with (
        patch(
            "artalized_pipeline.runner.spawn_extension",
            new_callable=AsyncMock,
            return_value=proc,
        ) as spawn,
        patch("artalized_pipeline.runner.write_mcp_config_file", side_effect=_record),
    ):
        captured["spawn"] = spawn
        yield captured


def _engine_server(captured: dict) -> dict:
    return captured["mcp_config"]["mcpServers"]["artalized"]


def _prompt(captured: dict) -> str:
    argv = captured["spawn"].call_args[0][0]
    return argv[argv.index("-p") + 1]


def _run(node: PipelineNode, tmp_path) -> dict:
    with _captured_spawn(tmp_path) as captured:
        execute_agent_node(node, _config(), tmp_path, {}, "pipe-1", node_run_id="nr-1")
    return captured


def _loaded_tools(captured: dict) -> set[str]:
    return set(_engine_server(captured)["env"][ALWAYS_LOAD_TOOLS_ENV_VAR].split(","))


def test_node_with_outputs_loads_write_output_up_front(tmp_path):
    node = PipelineNode(
        id="summarize",
        type=NodeType.AGENT,
        prompt="Summarize.",
        output_schema={"summary": OutputField(type="string")},
        context=ContextMode.FRESH,
    )

    captured = _run(node, tmp_path)

    assert _engine_server(captured)["alwaysLoad"] is True
    assert _loaded_tools(captured) == {"write_output"}
    assert "mcp__artalized__" not in _prompt(captured)


def test_node_with_non_interpolated_inputs_loads_read_input_up_front(tmp_path):
    node = PipelineNode(
        id="consume",
        type=NodeType.AGENT,
        prompt="Use the input.",
        input_map={"spec": "${nodes.upstream.output}"},
        context=ContextMode.FRESH,
    )

    captured = _run(node, tmp_path)

    assert _engine_server(captured)["alwaysLoad"] is True
    assert _loaded_tools(captured) == {"read_input"}


def test_interactive_node_loads_human_input_up_front(tmp_path):
    node = PipelineNode(
        id="ask",
        type=NodeType.AGENT,
        prompt="Ask the human.",
        interactive=True,
        context=ContextMode.FRESH,
    )

    captured = _run(node, tmp_path)

    server = _engine_server(captured)
    assert server["alwaysLoad"] is True
    assert "--interactive" in server["args"]
    assert _loaded_tools(captured) == {"human_input"}
    assert "mcp__artalized__" not in _prompt(captured)


def test_node_needing_every_engine_tool_loads_all_three(tmp_path):
    node = PipelineNode(
        id="all",
        type=NodeType.AGENT,
        prompt="Do it.",
        input_map={"spec": "${nodes.upstream.output}"},
        output_schema={"summary": OutputField(type="string")},
        interactive=True,
        context=ContextMode.FRESH,
    )

    captured = _run(node, tmp_path)

    assert _loaded_tools(captured) == {"read_input", "write_output", "human_input"}


def test_isolated_default_spawn_still_reads_the_always_load_entry(tmp_path):
    """REQ-PIPELINE-117: an isolated spawn loads only --mcp-config, which carries alwaysLoad."""
    node = PipelineNode(
        id="isolated",
        type=NodeType.AGENT,
        prompt="Summarize.",
        output_schema={"summary": OutputField(type="string")},
        context=ContextMode.FRESH,
    )

    captured = _run(node, tmp_path)

    argv = captured["spawn"].call_args[0][0]
    assert "--strict-mcp-config" in argv
    assert "--mcp-config" in argv
    assert _engine_server(captured)["alwaysLoad"] is True


def test_final_message_node_keeps_write_output_deferred(tmp_path):
    """REQ-PIPELINE-116: outputs travel in the final message, not write_output."""
    node = PipelineNode(
        id="final",
        type=NodeType.AGENT,
        prompt="Summarize.",
        output_schema={"summary": OutputField(type="string")},
        output_delivery=OutputDelivery.FINAL_MESSAGE,
        context=ContextMode.FRESH,
    )

    captured = _run(node, tmp_path)

    server = _engine_server(captured)
    assert "alwaysLoad" not in server
    assert ALWAYS_LOAD_TOOLS_ENV_VAR not in server["env"]


def test_interactive_final_message_node_loads_only_human_input(tmp_path):
    node = PipelineNode(
        id="final-ask",
        type=NodeType.AGENT,
        prompt="Ask, then summarize.",
        input_map={"spec": "${nodes.upstream.output}"},
        output_schema={"summary": OutputField(type="string")},
        output_delivery=OutputDelivery.FINAL_MESSAGE,
        interactive=True,
        context=ContextMode.FRESH,
    )

    captured = _run(node, tmp_path)

    assert _engine_server(captured)["alwaysLoad"] is True
    assert _loaded_tools(captured) == {"read_input", "human_input"}


def test_node_needing_no_engine_tool_keeps_every_tool_deferred(tmp_path):
    node = PipelineNode(
        id="plain",
        type=NodeType.AGENT,
        prompt="Think.",
        context=ContextMode.FRESH,
    )

    captured = _run(node, tmp_path)

    server = _engine_server(captured)
    assert "alwaysLoad" not in server
    assert ALWAYS_LOAD_TOOLS_ENV_VAR not in server["env"]


def test_interpolated_inputs_do_not_load_read_input(tmp_path):
    node = PipelineNode(
        id="interp",
        type=NodeType.AGENT,
        prompt="Use the input.",
        input_map={"spec": "${nodes.upstream.output}"},
        interpolate_inputs=True,
        context=ContextMode.FRESH,
    )

    assert _certainly_needed_engine_tools(node, tmp_path, {"spec": "value"}) == ()
    assert _certainly_needed_engine_tools(node, tmp_path, None) == ("read_input",)


def test_unneeded_tools_stay_deferred_in_the_config():
    config = build_mcp_config("run", "node", "/tmp/state.db")

    assert "alwaysLoad" not in config["mcpServers"]["artalized"]
    assert ALWAYS_LOAD_TOOLS_ENV_VAR not in config["mcpServers"]["artalized"]["env"]


def test_build_mcp_config_marks_always_load_and_names_tools():
    config = build_mcp_config(
        "run", "node", "/tmp/state.db", always_load_tools=("read_input", "write_output")
    )

    server = config["mcpServers"]["artalized"]
    assert server["alwaysLoad"] is True
    assert server["env"][ALWAYS_LOAD_TOOLS_ENV_VAR] == "read_input,write_output"
