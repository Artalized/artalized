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

"""REQ-PIPELINE-111 AC-001: a binding that does not stream still records turns.

Every agent invocation is run with ``--output-format stream-json`` and parsed
by the one stream parser, so the per-turn ledger and the offered-context row
exist whether or not the binding forwards live text. The CLI double replays a
recorded stream-json transcript (``fixtures/non_streaming_turns.jsonl``): an
init event, three assistant turns (one ``Read``, one ``Bash`` tool call, a final
text) with their tool results, and the terminal ``result`` event.
"""

import json
from pathlib import Path

import pytest
import yaml

from tests._helpers import register_cli_double
from tests.e2e.harness import E2EHarness

_CONTRACT_NAME = "svc.report"
_PIPELINE_ID = "turn-capture-test"
_FIXTURE = Path(__file__).parent / "fixtures" / "non_streaming_turns.jsonl"
_RESULT_TEXT = "the narration"

# Replays the recorded transcript when asked for stream-json, and answers a
# bare text invocation with the result text only -- so a regression that stops
# asking for stream-json yields no turns and fails the assertions below.
_FAKE_AI_TOOL_SCRIPT = f"""#!/usr/bin/env python3
import sys

argv = sys.argv[1:]
output_format = (
    argv[argv.index("--output-format") + 1] if "--output-format" in argv else "text"
)
if output_format == "stream-json":
    sys.stdout.write(open({str(_FIXTURE)!r}).read())
else:
    print({_RESULT_TEXT!r})
"""


@pytest.fixture(autouse=True)
def _registered_fake_ai_tool():
    with register_cli_double("fake-ai-tool"):
        yield


def _recorded_assistant_usages() -> list[dict]:
    events = [json.loads(line) for line in _FIXTURE.read_text().splitlines() if line.strip()]
    return [e["message"]["usage"] for e in events if e["type"] == "assistant"]


def _prepare_workspace(workspace: Path, streaming: bool) -> Path:
    bin_dir = workspace / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    tool = bin_dir / "fake-ai-tool"
    tool.write_text(_FAKE_AI_TOOL_SCRIPT)
    tool.chmod(0o755)

    contracts_dir = workspace / ".artalized" / "contracts"
    contracts_dir.mkdir(parents=True, exist_ok=True)
    (contracts_dir / f"{_CONTRACT_NAME}.json").write_text(
        json.dumps({"name": _CONTRACT_NAME, "output": {}})
    )
    (workspace / ".artalized" / "nodes" / _CONTRACT_NAME).mkdir(parents=True, exist_ok=True)

    bindings_dir = workspace / ".artalized" / "bindings"
    bindings_dir.mkdir(parents=True, exist_ok=True)
    binding_body: dict = {
        "pipeline": _PIPELINE_ID,
        "profile": "default",
        "ai_tool": "fake-ai-tool",
        "resolve": {_CONTRACT_NAME: _CONTRACT_NAME},
    }
    if streaming:
        binding_body["streaming"] = True
    (bindings_dir / f"{_PIPELINE_ID}.default.binding.yaml").write_text(
        yaml.dump({"binding": binding_body})
    )

    config = {
        "pipeline": {
            "id": _PIPELINE_ID,
            "binding_profile": "default",
            "agent_environment": "ambient",
            "agent_environment_reason": "The fake AI tool cannot isolate.",
            "nodes": {
                "report": {
                    "type": "agent",
                    "contract": _CONTRACT_NAME,
                    "additional_context": "Narrate something.",
                },
            },
        }
    }
    path = workspace / f"{_PIPELINE_ID}.yaml"
    path.write_text(yaml.dump(config))
    return path


def _run(e2e_harness, monkeypatch, streaming: bool):
    workspace = e2e_harness.workspace_root
    pipeline_path = _prepare_workspace(workspace, streaming)
    # The PATH-prepended CLI double is fully controlled; the sandbox's
    # executable-grant machinery is not what this test is about.
    monkeypatch.setenv("PATH", f"{workspace / 'bin'}:/usr/bin:/bin")
    monkeypatch.setenv("ARTALIZED_SANDBOX", "disabled")
    result = e2e_harness.run(_PIPELINE_ID, pipeline_path, binding_profile="default")
    node_run = {(r.get("short_id") or r["node_id"]): r for r in result.node_runs()}["report"]
    return result, node_run


def _turn_rows(result, node_run: dict) -> list[dict]:
    turns = result.identity_store.list_node_run_turns(result.run_id, node_run["node_id"])
    return [
        {
            key: turn[key]
            for key in (
                "turn_index",
                "turn_kind",
                "tool_name",
                "input_tokens",
                "output_tokens",
                "cache_write_tokens",
                "cache_read_tokens",
            )
        }
        for turn in turns
    ]


class TestNonStreamingTurnCapture:
    def test_non_streaming_binding_records_turns_and_offered_context(
        self, e2e_harness, monkeypatch
    ) -> None:
        result, node_run = _run(e2e_harness, monkeypatch, streaming=False)

        turns = _turn_rows(result, node_run)
        assert [turn["tool_name"] for turn in turns] == [None, "Read", "Bash"]
        recorded = _recorded_assistant_usages()
        assert len(turns) == len(recorded)
        for turn, usage in zip(turns, recorded, strict=True):
            assert turn["input_tokens"] == usage["input_tokens"]
            assert turn["output_tokens"] == usage["output_tokens"]
            assert turn["cache_write_tokens"] == usage["cache_creation_input_tokens"]
            assert turn["cache_read_tokens"] == usage["cache_read_input_tokens"]

        offered = result.identity_store.list_offered_context(result.run_id, node_run["node_id"])
        assert len(offered) == 1
        assert offered[0]["source"] == "claude_code.init"
        assert offered[0]["prefix_tokens"] is not None
        assert offered[0]["prefix_derivation"]
        assert offered[0]["prefix_node_prompt_tokens"] > 0

    def test_non_streaming_forwards_no_stdout_and_output_is_the_result_text(
        self, e2e_harness, monkeypatch
    ) -> None:
        result, node_run = _run(e2e_harness, monkeypatch, streaming=False)

        chunks = result.identity_store.list_output_chunks(node_run["id"])
        assert [c for c in chunks if c["stream"] == "stdout"] == []
        assert node_run["output"] == _RESULT_TEXT

    def test_streaming_binding_records_the_same_turn_rows(
        self, e2e_harness, monkeypatch, tmp_path
    ) -> None:
        plain_result, plain_run = _run(e2e_harness, monkeypatch, streaming=False)
        streaming_harness = E2EHarness(workspace_root=tmp_path / "streaming_workspace")
        streaming_result, streaming_run = _run(streaming_harness, monkeypatch, streaming=True)

        assert _turn_rows(streaming_result, streaming_run) == _turn_rows(plain_result, plain_run)
        assert len(_turn_rows(plain_result, plain_run)) == 3
        assert streaming_run["output"] == plain_run["output"] == _RESULT_TEXT
