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

"""REQ-EXTENSION-096 AC-004: an isolated agent node never receives the auto-memory index.

Asserts the mechanism on the environment the engine spawns the Claude Code process with:
``CLAUDE_CODE_DISABLE_AUTO_MEMORY=1`` and ``CLAUDE_CODE_DISABLE_BUNDLED_SKILLS=1`` ride on
every isolated invocation and are absent from an ambient one.
"""

from unittest.mock import AsyncMock, MagicMock, patch

from artalized_pipeline.assistant_backends.claude_code import (
    CLAUDE_AUTO_MEMORY_DISABLE_VARIABLE,
    CLAUDE_BUNDLED_SKILLS_DISABLE_VARIABLE,
    CLAUDE_ISOLATION_ENV,
    _isolation_env,
)
from artalized_pipeline.models import (
    AgentEnvironment,
    ContextMode,
    NodeType,
    OutputField,
    PipelineConfig,
    PipelineNode,
)
from artalized_pipeline.runner import execute_agent_node


def _spawned_environment(tmp_path, agent_environment: AgentEnvironment) -> dict[str, str]:
    node = PipelineNode(
        id="summarize",
        type=NodeType.AGENT,
        prompt="Summarize.",
        output_schema={"summary": OutputField(type="string")},
        context=ContextMode.FRESH,
    )
    config = PipelineConfig(
        id="pipe",
        ai_tool="claude",
        nodes=[],
        agent_environment=agent_environment,
        agent_environment_reason=(
            "stated reason" if agent_environment == AgentEnvironment.AMBIENT else None
        ),
    )
    proc = MagicMock()
    proc.pid = None
    proc.returncode = 0
    proc.stdout = MagicMock()
    proc.stdout.readline = AsyncMock(return_value=b"")
    proc.stderr = MagicMock()
    proc.stderr.readline = AsyncMock(return_value=b"")
    proc.wait = AsyncMock(return_value=0)
    with patch(
        "artalized_pipeline.runner.spawn_extension", new_callable=AsyncMock, return_value=proc
    ) as spawn:
        execute_agent_node(node, config, tmp_path, {}, "pipe-1", node_run_id="nr-1")
    return spawn.call_args[0][1].env


def test_isolation_environment_disables_auto_memory():
    assert CLAUDE_ISOLATION_ENV == {
        CLAUDE_AUTO_MEMORY_DISABLE_VARIABLE: "1",
        CLAUDE_BUNDLED_SKILLS_DISABLE_VARIABLE: "1",
    }
    assert _isolation_env(True) == CLAUDE_ISOLATION_ENV
    assert _isolation_env(False) == {}


def test_an_isolated_agent_node_spawns_with_auto_memory_disabled(tmp_path):
    environment = _spawned_environment(tmp_path, AgentEnvironment.ISOLATED)

    assert environment[CLAUDE_AUTO_MEMORY_DISABLE_VARIABLE] == "1"
    assert environment[CLAUDE_BUNDLED_SKILLS_DISABLE_VARIABLE] == "1"


def test_an_ambient_agent_node_spawns_without_the_switch(tmp_path):
    environment = _spawned_environment(tmp_path, AgentEnvironment.AMBIENT)

    assert CLAUDE_AUTO_MEMORY_DISABLE_VARIABLE not in environment
    assert CLAUDE_BUNDLED_SKILLS_DISABLE_VARIABLE not in environment
