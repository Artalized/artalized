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

"""Golden argv for the Claude Code agent backend.

The fixture ``fixtures/golden_argv/claude_code.json`` was generated from the
code as it stood before the assistant-backend extraction (REQ-PIPELINE-093
AC-002). It freezes the exact argv the engine hands the ``claude`` CLI, so the
refactor is proven byte-identical rather than asserted to be.

Run this module as a script with ``--write`` to regenerate the fixture.
"""

import json
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from artalized_pipeline import runner
from artalized_pipeline.models import (
    AgentEnvironment,
    ContextMode,
    NodeType,
    PipelineConfig,
    PipelineNode,
)
from artalized_pipeline.runner import _build_llm_command

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "golden_argv" / "claude_code.json"
MCP_PLACEHOLDER = "<MCP_CONFIG>"
GOLDEN_MCP_PATH = Path("/golden/mcp.json")

_BASE_KWARGS = dict(
    ai_tool="claude",
    skill=None,
    model_id=None,
    context=ContextMode.FRESH,
    additional_context=None,
    predecessor_session_id=None,
    mcp_config_path=GOLDEN_MCP_PATH,
)

_BUILDER_CASES: dict[str, dict] = {
    "fresh": {},
    "shared_predecessor": {"context": ContextMode.SHARED, "predecessor_session_id": "sess-1"},
    "fork_predecessor": {"context": ContextMode.FORK, "predecessor_session_id": "sess-1"},
    "streaming": {"output_format": "stream-json"},
    "json_result": {"output_format": "json"},
    "model_id": {"model_id": "claude-sonnet-4-5"},
    "skill": {"skill": "pack:review"},
    "node_bundle_context": {"skill": "pack:review", "node_bundle_context": "BUNDLE CONTEXT"},
    "inline_prompt": {"inline_prompt": "do the thing"},
    "skill_and_inline_prompt": {"skill": "pack:review", "inline_prompt": "do the thing"},
    "new_session_context_parts": {
        "io_manifest": "IO MANIFEST",
        "additional_context": "EXTRA",
        "pipeline_context": "PIPELINE CTX",
    },
    "resumed_session_context_parts": {
        "context": ContextMode.SHARED,
        "predecessor_session_id": "sess-1",
        "io_manifest": "IO MANIFEST",
        "additional_context": "EXTRA",
        "pipeline_context": "PIPELINE CTX",
    },
    "interactive": {"interactive": True},
    "isolate": {"isolate": True},
    "tools": {"tools": ("Bash", "Read")},
    "everything": {
        "skill": "pack:review",
        "model_id": "claude-sonnet-4-5",
        "context": ContextMode.FORK,
        "predecessor_session_id": "sess-9",
        "additional_context": "EXTRA",
        "pipeline_context": "PIPELINE CTX",
        "interactive": True,
        "inline_prompt": "inline",
        "node_bundle_context": "BUNDLE",
        "io_manifest": "IO",
        "output_format": "stream-json",
        "isolate": True,
        "tools": ("Read",),
    },
}


def _normalise(argv: list[str]) -> list[str]:
    """Replace the per-run temp ``--mcp-config`` path with a stable placeholder."""
    normalised = list(argv)
    for index, token in enumerate(normalised[:-1]):
        if token == "--mcp-config":
            normalised[index + 1] = MCP_PLACEHOLDER
    return normalised


def _recorder(stdout: str):
    captured: list[list[str]] = []

    def record(cmd, policy=None, **kwargs):
        captured.append(list(cmd))
        return MagicMock(returncode=0, stdout=stdout, stderr="")

    return captured, record


def _logic_argv(workspace: Path, monkeypatch) -> list[str]:
    node = PipelineNode(
        id="decide",
        type=NodeType.AGENT_ROUTER,
        additional_context="is it good",
        model=None,
        tools=("Read",),
    )
    config = PipelineConfig(
        id="p", nodes=[node], ai_tool="claude", agent_environment=AgentEnvironment.ISOLATED
    )
    captured, record = _recorder('{"result":"yes"}')
    monkeypatch.setattr("artalized_pipeline.runner.run_extension", record)
    runner.execute_agent_router_node(
        node=node,
        pipeline_config=config,
        workspace_root=workspace,
        model_mapping={},
        pipeline_id="p",
        branch_keys=["yes", "no"],
    )
    return _normalise(captured[0])


def _spawned_agent_argv(node: PipelineNode, workspace: Path, monkeypatch) -> list[str]:
    """The argv of a non-streaming agent node: it is still parsed as stream-json."""
    config = PipelineConfig(id="p", nodes=[node], ai_tool="claude", streaming=False)
    captured: list[list[str]] = []

    async def spawn(cmd, policy=None, **kwargs):
        captured.append(list(cmd))
        proc = MagicMock(returncode=0, pid=None)
        proc.stdout.readline = AsyncMock(
            side_effect=[b'{"type":"result","result":"ok","session_id":"s1"}\n', b""]
        )
        proc.stderr.readline = AsyncMock(return_value=b"")
        proc.wait = AsyncMock(return_value=0)
        return proc

    monkeypatch.setattr("artalized_pipeline.runner.spawn_extension", spawn)
    runner.execute_agent_node(node, config, workspace, {}, "p")
    return _normalise(captured[0])


def _agent_prompt_file_argv(workspace: Path, monkeypatch) -> list[str]:
    (workspace / "task.md").write_text("summarise the input", encoding="utf-8")
    node = PipelineNode(
        id="ctx",
        type=NodeType.AGENT,
        prompt_file="task.md",
        additional_context="look at this",
    )
    return _spawned_agent_argv(node, workspace, monkeypatch)


def _agent_node_argv(workspace: Path, monkeypatch) -> list[str]:
    node = PipelineNode(id="work", type=NodeType.AGENT, prompt="do the work", tools=("Bash",))
    return _spawned_agent_argv(node, workspace, monkeypatch)


def build_cases(workspace: Path, monkeypatch) -> list[dict]:
    """Return every golden case as ``{"case": name, "argv": [...]}``."""
    cases = [
        {
            "case": f"builder/{name}",
            "argv": _normalise(_build_llm_command(**{**_BASE_KWARGS, **overrides})),
        }
        for name, overrides in _BUILDER_CASES.items()
    ]
    cases.append({"case": "logic_node", "argv": _logic_argv(workspace, monkeypatch)})
    cases.append(
        {
            "case": "agent_node_prompt_file",
            "argv": _agent_prompt_file_argv(workspace, monkeypatch),
        }
    )
    cases.append({"case": "agent_node", "argv": _agent_node_argv(workspace, monkeypatch)})
    return cases


def test_argv_matches_the_committed_golden_fixture(tmp_path, monkeypatch):
    workspace = tmp_path / "ws"
    workspace.mkdir()
    expected = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))

    actual = build_cases(workspace, monkeypatch)

    assert [case["case"] for case in actual] == [case["case"] for case in expected]
    for got, want in zip(actual, expected, strict=True):
        assert got["argv"] == want["argv"], f"argv drifted for {want['case']}"


if __name__ == "__main__":
    if "--write" not in sys.argv:
        raise SystemExit("pass --write to regenerate the golden fixture")
    import tempfile

    with tempfile.TemporaryDirectory() as scratch, pytest.MonkeyPatch.context() as patcher:
        scratch_workspace = Path(scratch) / "ws"
        scratch_workspace.mkdir()
        generated = build_cases(scratch_workspace, patcher)
    FIXTURE_PATH.write_text(json.dumps(generated, indent=2) + "\n", encoding="utf-8")
