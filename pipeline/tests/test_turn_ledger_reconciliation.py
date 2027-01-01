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
"""REQ-PIPELINE-119: the turn ledger's figures add up to the invocation's own usage.

The fixtures under ``fixtures/turn_ledger/`` are trimmed real Claude Code
``--output-format stream-json --verbose --include-partial-messages`` transcripts
recorded with ``CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1`` (which the engine
does not set, see ``test_single_shot_caching``), their terminal
``result`` envelopes intact: ``plain`` (one text message), ``tools`` (a ``Read``
tool round trip) and ``sub`` (an Agent sub-agent that read a file, with the
sub-agent's own transcript under ``sub_agent_config/``). The same stream is
parsed whether the binding streams live (``forward_live``) or not.
"""

import asyncio
import json
import shlex
import shutil
from pathlib import Path

import pytest

from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.node_turns import TurnLedger, sidechain_transcript_locator
from artalized_pipeline.offered_context import prefix_from_turns
from artalized_pipeline.runner import _is_human_input_tool, _stream_agent_json
from artalized_pipeline.sandbox import SandboxPolicy

_FIXTURES = Path(__file__).parent / "fixtures" / "turn_ledger"
_SUB_AGENT_CONFIG = _FIXTURES / "sub_agent_config"


def _events(name: str) -> list[dict]:
    return [
        json.loads(line) for line in (_FIXTURES / f"{name}.stream.jsonl").read_text().splitlines()
    ]


def _recorded_usage(name: str) -> dict:
    """The invocation's own usage as the recorded ``result`` envelope reports it."""
    result = next(event for event in _events(name) if event["type"] == "result")
    model_usage = next(iter(result["modelUsage"].values()))
    return {
        "output": model_usage["outputTokens"],
        "cache_read": model_usage["cacheReadInputTokens"],
        "cache_write": model_usage["cacheCreationInputTokens"],
    }


def _sums(rows: list[dict]) -> dict:
    return {
        "output": sum(row["output_tokens"] for row in rows),
        "cache_read": sum(row["cache_read_tokens"] for row in rows),
        "cache_write": sum(row["cache_write_tokens"] for row in rows),
    }


def _run_fixture(tmp_path: Path, name: str, *, forward_live: bool, config_dir: Path | None = None):
    store = IdentityStore(tmp_path / "state.db")
    branch = store.create_branch("pipe-A", "main")
    run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
    store.transition_run(run["id"], RunStatus.RUNNING)
    node_run = store.create_node_run(run["id"], node_id="n1")
    env = {"CLAUDE_CONFIG_DIR": str(config_dir)} if config_dir is not None else None
    # The confined agent can only read inside the workspace, so replay a copy.
    replay = tmp_path / f"{name}.stream.jsonl"
    shutil.copy(_FIXTURES / f"{name}.stream.jsonl", replay)
    asyncio.run(
        _stream_agent_json(
            ["/bin/sh", "-c", f"cat {shlex.quote(str(replay))}"],
            policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home", env=env),
            run_id=run["id"],
            node_run_id=node_run["id"],
            node_id="n1",
            registry=None,
            chunk_sink=None,
            workspace_root=tmp_path,
            db_path=store._db_path,
            forward_live=forward_live,
        )
    )
    turns = store.list_node_run_turns(run["id"], "n1")
    usage = store.aggregate_node_usage(node_run["id"])
    return turns, usage


@pytest.mark.parametrize("forward_live", [True, False], ids=["streaming", "non-streaming"])
@pytest.mark.parametrize("name", ["plain", "tools"])
def test_turn_rows_sum_to_the_invocations_own_usage(tmp_path, name, forward_live):
    turns, usage = _run_fixture(tmp_path, name, forward_live=forward_live)
    assert _sums(turns) == {
        "output": usage["usage_output_tokens"],
        "cache_read": usage["usage_cache_read_tokens"],
        "cache_write": usage["usage_cache_creation_tokens"],
    }
    assert _sums(turns) == _recorded_usage(name)
    assert all(row["sub_agent_tool_use_id"] is None for row in turns)


def test_final_per_message_output_replaces_the_message_start_snapshot(tmp_path):
    turns, _ = _run_fixture(tmp_path, "tools", forward_live=True)
    snapshots = [
        event["message"]["usage"]["output_tokens"]
        for event in _events("tools")
        if event["type"] == "assistant"
    ]
    assert max(snapshots) < 20
    assert turns[0]["output_tokens"] > max(snapshots)


@pytest.mark.parametrize("forward_live", [True, False], ids=["streaming", "non-streaming"])
def test_sub_agent_turns_are_their_own_marked_rows(tmp_path, forward_live):
    turns, usage = _run_fixture(
        tmp_path, "sub", forward_live=forward_live, config_dir=_SUB_AGENT_CONFIG
    )
    main = [row for row in turns if row["sub_agent_tool_use_id"] is None]
    sub = [row for row in turns if row["sub_agent_tool_use_id"] is not None]
    assert [row["turn_index"] for row in main] == [0, 1]
    assert main[0]["prompt_source"] == "node_prompt"
    assert main[0]["tool_name"] is None
    assert len(sub) == 2
    assert [row["turn_index"] for row in sub] == [0, 1]
    assert {row["sub_agent_type"] for row in sub} == {"general-purpose"}
    assert {row["sub_agent_parent_turn_index"] for row in sub} == {0}
    dispatch_id = next(
        block["id"]
        for event in _events("sub")
        if event["type"] == "assistant" and not event.get("parent_tool_use_id")
        for block in event["message"]["content"]
        if block["type"] == "tool_use"
    )
    assert {row["sub_agent_tool_use_id"] for row in sub} == {dispatch_id}
    # The dispatching turn holds only its own message's figures.
    dispatching_delta = next(
        event["event"]["usage"]
        for event in _events("sub")
        if event["type"] == "stream_event" and event["event"]["type"] == "message_delta"
    )
    assert main[0]["output_tokens"] == dispatching_delta["output_tokens"]
    assert _sums(turns) == {
        "output": usage["usage_output_tokens"],
        "cache_read": usage["usage_cache_read_tokens"],
        "cache_write": usage["usage_cache_creation_tokens"],
    }
    assert _sums(turns) == _recorded_usage("sub")


def test_unreadable_sub_agent_transcript_keeps_the_stream_view_and_warns(tmp_path, capsys):
    turns, _ = _run_fixture(tmp_path, "sub", forward_live=True, config_dir=tmp_path / "empty")
    sub = [row for row in turns if row["sub_agent_tool_use_id"] is not None]
    assert len(sub) == 1
    assert "sub-agent transcript not readable" in capsys.readouterr().err
    assert _sums(turns)["output"] < _recorded_usage("sub")["output"]


def test_sub_agent_turns_never_enter_the_turn_zero_prefix():
    ledger = TurnLedger(_is_human_input_tool)
    for event in _events("sub"):
        ledger.observe(event)
    ledger.finalize(sidechain_transcript_locator(_SUB_AGENT_CONFIG))
    main_only, _ = prefix_from_turns(ledger.turns)
    with_sub_agent, _ = prefix_from_turns(ledger.all_turns())
    turn_zero = ledger.turns[0]
    assert main_only == with_sub_agent
    assert (
        main_only
        == turn_zero.input_tokens + turn_zero.cache_write_tokens + turn_zero.cache_read_tokens
    )
    assert all(turn.sub_agent_tool_use_id for turn in ledger.all_turns()[len(ledger.turns) :])


def test_stored_transcript_drops_per_token_stream_events(tmp_path):
    from artalized_pipeline.assistant_backends.claude_code import _is_per_token_stream_event

    delta = {"type": "stream_event", "event": {"type": "content_block_delta"}}
    boundary = {"type": "stream_event", "event": {"type": "message_delta", "usage": {}}}
    assert _is_per_token_stream_event(delta)
    assert not _is_per_token_stream_event(boundary)
    assert not _is_per_token_stream_event({"type": "assistant"})


def test_ledger_ignores_message_delta_before_the_assistant_event():
    ledger = TurnLedger()
    ledger.observe(
        {"type": "stream_event", "event": {"type": "message_start", "message": {"id": "m1"}}}
    )
    ledger.observe(
        {
            "type": "stream_event",
            "event": {"type": "message_delta", "usage": {"output_tokens": 90}},
        }
    )
    ledger.observe(
        {
            "type": "assistant",
            "message": {
                "id": "m1",
                "usage": {"input_tokens": 1, "output_tokens": 3},
                "content": [{"type": "text", "text": "x"}],
            },
        }
    )
    assert [turn.output_tokens for turn in ledger.turns] == [90]
    assert ledger.turns[0].input_tokens == 1
