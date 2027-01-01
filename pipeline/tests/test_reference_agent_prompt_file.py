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

"""The reference ``example-agent-prompt-file`` pipeline.

It replaced the removed ``script_with_context`` reference example. It must pass
startup validation as an agent node with ``prompt_file:`` and run to completion
under the ``mock`` binding profile, with the prompt file's text reaching the
mock agent as the prompt.
"""

from pathlib import Path

from artalized_pipeline.engine import run_pipeline, validate_pipeline_startup
from artalized_pipeline.models import NodeType
from artalized_pipeline.state import SQLiteStateStore

_PIPELINE_ID = "example-agent-prompt-file"
_NODE_UUID = "a95dd760-61ac-4701-a982-3590f7ff5d77"
_PROMPT_ADDRESS = "reference:pipelines/example-agent-prompt-file.prompt.md"


def _pipeline_path(workspace: Path) -> Path:
    return (
        workspace
        / ".artalized"
        / "packs-fetched"
        / "reference"
        / "pipelines"
        / f"{_PIPELINE_ID}.yaml"
    )


def test_startup_accepts_the_agent_prompt_file_node(full_demo_workspace):
    config = validate_pipeline_startup(
        full_demo_workspace, _pipeline_path(full_demo_workspace), binding_profile="mock"
    )

    node = next(n for n in config.nodes if n.id == "contextual")
    assert node.type == NodeType.AGENT
    assert node.prompt_file == _PROMPT_ADDRESS
    assert node.prompt is None
    assert node.additional_context == "extra-context payload"
    assert config.ai_tool == "artalized-mock-agent"


def test_mock_profile_run_completes_with_the_file_text_as_prompt(full_demo_workspace, tmp_path):
    store = SQLiteStateStore(tmp_path / "engine.db")
    store.register_pipeline(_PIPELINE_ID, str(full_demo_workspace), "test")

    run_pipeline(
        _PIPELINE_ID,
        _pipeline_path(full_demo_workspace),
        full_demo_workspace,
        store,
        binding_profile="mock",
    )

    output = store.get_node_output(_PIPELINE_ID, _NODE_UUID)
    assert output is not None
    assert "[mock-inline-prompt] REFERENCE-PROMPT-FILE" in output
