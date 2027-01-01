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

"""An agent node with no ``model:`` passes no ``--model`` flag (REQ-PLATFORM-051 AC-004).

The documented default for ``model`` must be the AI tool's own default: there is
no contract or binding fallback. This crosses doc -> parser -> runner, so the
command-building seam is exercised for real, not only the doc text.
"""

import re
from pathlib import Path

from artalized_pipeline.engine import _parse_node
from artalized_pipeline.models import ContextMode, PipelineConfig
from artalized_pipeline.runner import _build_llm_command, execute_agent_node
from tests._helpers import patched_agent_spawn

REPO_ROOT = Path(__file__).resolve().parents[2]
AGENT_DOC = REPO_ROOT / "doc" / "nodes" / "agent.md"


def _command(model_id):
    return _build_llm_command(
        ai_tool="claude",
        skill=None,
        model_id=model_id,
        context=ContextMode.FRESH,
        additional_context=None,
        predecessor_session_id=None,
        mcp_config_path=Path("/tmp/mcp.json"),
        inline_prompt="do the work",
    )


def _dispatched_command(tmp_path, raw_node: dict) -> list[str]:
    node = _parse_node("step", raw_node)
    config = PipelineConfig(id="test-pipe", ai_tool="claude", nodes=[])
    with patched_agent_spawn() as spawn:
        execute_agent_node(node, config, tmp_path, {"sonnet": "claude-sonnet-x"}, "pipe-1")
    return spawn.call_args[0][0]


def _model_row_default_cell() -> str:
    for line in AGENT_DOC.read_text().splitlines():
        if line.startswith("| `model` |"):
            return re.split(r"(?<!\\)\|", line)[4].strip()
    raise AssertionError("agent.md has no `model` property row")


class TestCommandFlag:
    def test_no_model_id_emits_no_model_flag(self):
        assert "--model" not in _command(None)

    def test_a_model_id_is_passed_through(self):
        command = _command("x")

        assert command[command.index("--model") + 1] == "x"


class TestAgentDispatch:
    def test_an_agent_without_model_parses_to_none(self):
        assert _parse_node("step", {"type": "agent", "prompt": "go"}).model is None

    def test_an_agent_without_model_dispatches_with_no_model_flag(self, tmp_path):
        command = _dispatched_command(tmp_path, {"type": "agent", "prompt": "go"})

        assert "--model" not in command

    def test_an_agent_with_model_dispatches_the_resolved_id(self, tmp_path):
        command = _dispatched_command(
            tmp_path, {"type": "agent", "prompt": "go", "model": "sonnet"}
        )

        assert command[command.index("--model") + 1] == "claude-sonnet-x"


class TestDocumentedDefault:
    def test_the_model_default_names_the_ai_tools_own_default(self):
        default_cell = _model_row_default_cell().lower()

        assert "ai tool" in default_cell
        assert "contract" not in default_cell
        assert "binding" not in default_cell
