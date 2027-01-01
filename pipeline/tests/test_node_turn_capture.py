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
"""REQ-PIPELINE-090 task-01: per-turn ledger captured from a stream-json transcript."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.node_turns import TurnLedger
from artalized_pipeline.runner import _is_human_input_tool, _stream_agent_json
from artalized_pipeline.sandbox import SandboxPolicy

MCP_TOOL = "mcp__artalized_workspace__read_file"
HUMAN_TOOL = "mcp__artalized_human_input"


def _assistant(message_id, usage, content, parent=None):
    event = {
        "type": "assistant",
        "message": {
            "id": message_id,
            "model": "claude-sonnet-5",
            "usage": usage,
            "content": content,
        },
    }
    if parent:
        event["parent_tool_use_id"] = parent
    return event


def _tool_use(tool_id, name):
    return {"type": "tool_use", "id": tool_id, "name": name, "input": {}}


def _tool_result(tool_id, parent=None):
    event = {
        "type": "user",
        "message": {"content": [{"type": "tool_result", "tool_use_id": tool_id, "content": "ok"}]},
    }
    if parent:
        event["parent_tool_use_id"] = parent
    return event


def _usage(input_tokens, output_tokens, cache_write=0, cache_read=0):
    return {
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cache_creation_input_tokens": cache_write,
        "cache_read_input_tokens": cache_read,
    }


def _transcript():
    return [
        _assistant("m1", _usage(5, 10, 100, 0), [_tool_use("t1", MCP_TOOL)]),
        _tool_result("t1"),
        # Helper agent (sidechain) spawned under t2 -- its own marked turn.
        _assistant("m2", _usage(2, 20, 0, 100), [_tool_use("t2", "Task")]),
        _assistant("s1", _usage(1, 4, 7, 9), [{"type": "text", "text": "helper"}], parent="t2"),
        _tool_result("t2"),
        _assistant("m3", _usage(1, 3, 0, 120), [_tool_use("t3", HUMAN_TOOL)]),
        _tool_result("t3"),
        _assistant("m4", _usage(1, 6, 0, 130), [{"type": "text", "text": "done"}]),
    ]


def _ledger(events):
    ledger = TurnLedger(_is_human_input_tool)
    for event in events:
        ledger.observe(event)
    return ledger.turns


class TestTurnLedger:
    def test_turn_kinds_and_labels(self):
        turns = _ledger(_transcript())
        assert [t.turn_kind for t in turns] == [
            "human_prompt",
            "tool_round_trip",
            "tool_round_trip",
            "human_prompt",
        ]
        assert [t.prompt_source for t in turns] == ["node_prompt", None, None, "hitl_reply"]
        assert [t.tool_name for t in turns] == [None, MCP_TOOL, "Task", None]
        assert [t.turn_index for t in turns] == [0, 1, 2, 3]

    def test_sidechain_usage_is_its_own_marked_turn(self):
        events = _transcript()
        ledger = TurnLedger(_is_human_input_tool)
        for event in events:
            ledger.observe(event)
        assert len(ledger.turns) == 4
        dispatching = ledger.turns[1]
        assert (dispatching.input_tokens, dispatching.output_tokens) == (2, 20)
        assert (dispatching.cache_write_tokens, dispatching.cache_read_tokens) == (0, 100)
        (sub_turn,) = ledger.all_turns()[len(ledger.turns) :]
        assert sub_turn.sub_agent_tool_use_id == "t2"
        assert sub_turn.sub_agent_parent_turn_index == 1
        assert (sub_turn.input_tokens, sub_turn.output_tokens) == (1, 4)
        assert (sub_turn.cache_write_tokens, sub_turn.cache_read_tokens) == (7, 9)

    def test_repeated_message_id_is_one_turn(self):
        events = [
            _assistant("m1", _usage(5, 2), [{"type": "thinking", "thinking": "x"}]),
            _assistant("m1", _usage(5, 9), [{"type": "text", "text": "y"}]),
        ]
        turns = _ledger(events)
        assert len(turns) == 1
        assert turns[0].output_tokens == 9

    def test_malformed_events_are_ignored(self):
        assert _ledger([{"type": "assistant"}, {"type": "user", "message": "x"}, {}]) == []

    def test_assistant_without_usage_opens_no_turn(self):
        assert _ledger([_assistant("m1", None, [{"type": "text", "text": "x"}])]) == []


class TestTurnPersistence:
    def test_stream_agent_json_persists_turns_beside_usage(self, tmp_path: Path):
        store = IdentityStore(tmp_path / "state.db")
        branch = store.create_branch("pipe-A", "main")
        run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
        store.transition_run(run["id"], RunStatus.RUNNING)
        node_run = store.create_node_run(run["id"], node_id="n1")
        lines = [json.dumps(event) for event in _transcript()]
        script = "\n".join(f'printf "%s\\n" {json.dumps(line)}' for line in lines)
        script_path = tmp_path / "agent.sh"
        script_path.write_text(script, encoding="utf-8")
        asyncio.run(
            _stream_agent_json(
                ["/bin/sh", str(script_path)],
                policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                run_id=run["id"],
                node_run_id=node_run["id"],
                node_id="n1",
                registry=None,
                chunk_sink=None,
                workspace_root=tmp_path,
                db_path=store._db_path,
            )
        )
        turns = store.list_node_run_turns(run["id"], "n1")
        main = [t for t in turns if t["sub_agent_tool_use_id"] is None]
        assert [t["turn_index"] for t in main] == [0, 1, 2, 3]
        assert [t["sub_agent_tool_use_id"] for t in turns[len(main) :]] == ["t2"]
        assert {t["attempt_number"] for t in turns} == {1}
        assert turns[1]["tool_name"] == MCP_TOOL
        assert turns[3]["prompt_source"] == "hitl_reply"
        assert store.list_node_run_turns(run["id"], "n1", attempt_number=9) == []
