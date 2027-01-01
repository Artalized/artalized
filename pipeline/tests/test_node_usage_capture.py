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
"""Tests for REQ-PIPELINE-076 task-02: usage/cost/served-model capture.

Covers the parsing/accumulation helpers in ``runner.py`` (``NodeUsage``,
``_parse_usage_block``, ``_accumulate_usage``, ``_extract_reported_cost``,
``_extract_served_model``, ``_parse_completed_output_usage``) and the
end-to-end streaming capture path through ``_stream_agent_json``, including
its live DB persistence via ``_record_node_run_usage``.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from artalized_pipeline.identity import IdentityStore, RunStatus
from artalized_pipeline.runner import (
    NodeUsage,
    _accumulate_usage,
    _extract_reported_cost,
    _extract_served_model,
    _parse_completed_output_usage,
    _parse_model_usage_dict,
    _parse_usage_block,
    _resolve_node_usage,
    _stream_agent_json,
)
from artalized_pipeline.sandbox import SandboxPolicy


def _make_stream_json_script(tmp_path: Path, lines: list[str]) -> list[str]:
    script = "\n".join(f'printf "%s\\n" {json.dumps(line)}' for line in lines)
    script_path = tmp_path / "fake_agent_usage.sh"
    script_path.write_text(script, encoding="utf-8")
    return ["/bin/sh", str(script_path)]


class TestParseUsageBlock:
    def test_parses_all_fields(self):
        usage = _parse_usage_block(
            {
                "input_tokens": 10,
                "output_tokens": 20,
                "cache_creation_input_tokens": 3,
                "cache_read_input_tokens": 4,
                "output_tokens_details": {"thinking_tokens": 7},
            }
        )
        assert usage == NodeUsage(
            input_tokens=10,
            output_tokens=20,
            cache_creation_tokens=3,
            cache_read_tokens=4,
            thinking_tokens=7,
        )

    def test_missing_usage_yields_all_none_never_zero(self):
        assert _parse_usage_block(None) == NodeUsage()
        assert _parse_usage_block("not-a-dict") == NodeUsage()
        assert _parse_usage_block({}) == NodeUsage()

    def test_malformed_shape_does_not_raise(self):
        # Non-int values in a usage dict are tolerated (treated as absent),
        # matching `_render_stream_json_event`'s "never raise" convention.
        usage = _parse_usage_block({"input_tokens": "oops"})
        assert usage.input_tokens is None


class TestAccumulateUsage:
    def test_sums_token_fields_across_events(self):
        running = _accumulate_usage(NodeUsage(), NodeUsage(input_tokens=10, output_tokens=5))
        running = _accumulate_usage(running, NodeUsage(input_tokens=3, output_tokens=2))
        assert running.input_tokens == 13
        assert running.output_tokens == 7

    def test_none_plus_none_stays_none(self):
        running = _accumulate_usage(NodeUsage(), NodeUsage())
        assert running.input_tokens is None
        assert running.is_empty()

    def test_served_model_last_wins(self):
        running = _accumulate_usage(
            NodeUsage(served_model="model-a"), NodeUsage(served_model="model-b")
        )
        assert running.served_model == "model-b"


class TestExtractReportedCost:
    def test_reads_total_cost_usd(self):
        assert _extract_reported_cost({"total_cost_usd": 0.42}) == 0.42

    def test_falls_back_to_cost_usd(self):
        assert _extract_reported_cost({"cost_usd": 0.1}) == 0.1

    def test_absent_cost_is_none(self):
        assert _extract_reported_cost({}) is None


class TestExtractServedModel:
    def test_reads_message_model(self):
        event = {"type": "assistant", "message": {"model": "claude-sonnet-5"}}
        assert _extract_served_model(event) == "claude-sonnet-5"

    def test_reads_top_level_model(self):
        assert _extract_served_model({"model": "claude-opus-5"}) == "claude-opus-5"

    def test_absent_model_is_none(self):
        assert _extract_served_model({"type": "assistant", "message": {}}) is None


class TestParseCompletedOutputUsage:
    def test_json_result_yields_usage(self):
        stdout = json.dumps(
            {
                "usage": {"input_tokens": 1, "output_tokens": 2},
                "total_cost_usd": 0.05,
                "model": "claude-sonnet-5",
            }
        )
        usage = _parse_completed_output_usage(stdout)
        assert usage.input_tokens == 1
        assert usage.output_tokens == 2
        assert usage.cost == 0.05
        assert usage.served_model == "claude-sonnet-5"

    def test_plain_text_yields_none(self):
        assert _parse_completed_output_usage("just some plain text output") is None

    def test_empty_stdout_yields_none(self):
        assert _parse_completed_output_usage("") is None

    def test_json_with_no_usage_fields_yields_none(self):
        assert _parse_completed_output_usage(json.dumps({"foo": "bar"})) is None


class TestStreamAgentJsonUsageCapture:
    """End-to-end: `_stream_agent_json` parses, accumulates and persists usage."""

    def _db_with_node_run(self, tmp_path: Path) -> tuple[Path, str, str]:
        store = IdentityStore(tmp_path / "state.db")
        branch = store.create_branch("pipe-A", "main")
        run = store.create_run("pipe-A", branch["id"], "api", dag_snapshot_id="snap-1")
        store.transition_run(run["id"], RunStatus.RUNNING)
        node_run = store.create_node_run(run["id"], node_id="n1")
        return store._db_path, node_run["id"], run["id"]

    def test_accumulates_across_assistant_messages(self, tmp_path):
        lines = [
            json.dumps({"type": "system", "subtype": "init", "session_id": "s"}),
            json.dumps(
                {
                    "type": "assistant",
                    "message": {
                        "model": "claude-sonnet-5",
                        "usage": {"input_tokens": 10, "output_tokens": 5},
                        "content": [{"type": "text", "text": "one"}],
                    },
                }
            ),
            json.dumps(
                {
                    "type": "assistant",
                    "message": {
                        "model": "claude-sonnet-5",
                        "usage": {"input_tokens": 3, "output_tokens": 2},
                        "content": [{"type": "text", "text": "two"}],
                    },
                }
            ),
        ]
        cmd = _make_stream_json_script(tmp_path, lines)
        rc, raw, err, session_id, final_result, usage = asyncio.run(
            _stream_agent_json(
                cmd,
                policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                run_id="run-1",
                node_run_id="nr-1",
                registry=None,
                chunk_sink=None,
                workspace_root=tmp_path,
            )
        )
        assert usage.input_tokens == 13
        assert usage.output_tokens == 7
        assert usage.served_model == "claude-sonnet-5"

    def test_no_usage_anywhere_yields_none_not_zero(self, tmp_path):
        lines = [
            json.dumps(
                {
                    "type": "assistant",
                    "message": {"content": [{"type": "text", "text": "hi"}]},
                }
            ),
        ]
        cmd = _make_stream_json_script(tmp_path, lines)
        rc, raw, err, session_id, final_result, usage = asyncio.run(
            _stream_agent_json(
                cmd,
                policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                run_id="run-1",
                node_run_id="nr-1",
                registry=None,
                chunk_sink=None,
                workspace_root=tmp_path,
            )
        )
        assert usage is None

    def test_terminal_result_event_overrides_accumulation(self, tmp_path):
        lines = [
            json.dumps(
                {
                    "type": "assistant",
                    "message": {
                        "usage": {"input_tokens": 1, "output_tokens": 1},
                        "content": [{"type": "text", "text": "partial"}],
                    },
                }
            ),
            json.dumps(
                {
                    "type": "result",
                    "result": "FINAL",
                    "usage": {"input_tokens": 100, "output_tokens": 50},
                    "total_cost_usd": 0.99,
                }
            ),
        ]
        cmd = _make_stream_json_script(tmp_path, lines)
        rc, raw, err, session_id, final_result, usage = asyncio.run(
            _stream_agent_json(
                cmd,
                policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                run_id="run-1",
                node_run_id="nr-1",
                registry=None,
                chunk_sink=None,
                workspace_root=tmp_path,
            )
        )
        # The terminal result event's own totals replace the accumulation,
        # not add to it.
        assert usage.input_tokens == 100
        assert usage.output_tokens == 50
        assert usage.cost == 0.99

    def test_served_model_captured_from_assistant_message(self, tmp_path):
        lines = [
            json.dumps(
                {
                    "type": "assistant",
                    "message": {
                        "model": "claude-haiku-5",
                        "usage": {"input_tokens": 1},
                        "content": [{"type": "text", "text": "x"}],
                    },
                }
            ),
        ]
        cmd = _make_stream_json_script(tmp_path, lines)
        rc, raw, err, session_id, final_result, usage = asyncio.run(
            _stream_agent_json(
                cmd,
                policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                run_id="run-1",
                node_run_id="nr-1",
                registry=None,
                chunk_sink=None,
                workspace_root=tmp_path,
            )
        )
        assert usage.served_model == "claude-haiku-5"

    def test_live_persists_and_final_overwrite_lands_in_db(self, tmp_path):
        """AC-004 A: the DB row (what the server polls) carries a live figure,
        and the unconditional final write matches the returned usage exactly."""
        db_path, node_run_id, run_id = self._db_with_node_run(tmp_path)
        lines = [
            json.dumps(
                {
                    "type": "assistant",
                    "message": {
                        "usage": {"input_tokens": 5, "output_tokens": 5},
                        "content": [{"type": "text", "text": "a"}],
                    },
                }
            ),
            json.dumps(
                {
                    "type": "result",
                    "result": "done",
                    "usage": {"input_tokens": 5, "output_tokens": 5},
                }
            ),
        ]
        cmd = _make_stream_json_script(tmp_path, lines)
        rc, raw, err, session_id, final_result, usage = asyncio.run(
            _stream_agent_json(
                cmd,
                policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                run_id=run_id,
                node_run_id=node_run_id,
                node_id="n1",
                registry=None,
                chunk_sink=None,
                workspace_root=tmp_path,
                db_path=db_path,
            )
        )
        store = IdentityStore(db_path)
        fetched = store.get_node_run(node_run_id)
        assert fetched["usage_input_tokens"] == usage.input_tokens == 5
        assert fetched["usage_output_tokens"] == usage.output_tokens == 5


class TestModelUsageDict:
    """OQ-002: `modelUsage` is authoritative; top-level `usage` is cross-check only."""

    def test_sums_across_models_including_subagents(self):
        # modelUsage blocks use camelCase keys (inputTokens/outputTokens/...),
        # unlike the sibling top-level `usage` field's snake_case shape --
        # this is the real Claude Code CLI shape, verified against a live
        # `claude -p --output-format stream-json` run's terminal `result`
        # event.
        model_usage = {
            "claude-sonnet-5": {
                "inputTokens": 100,
                "outputTokens": 50,
                "costUSD": 0.10,
            },
            "claude-haiku-5": {
                "inputTokens": 20,
                "outputTokens": 10,
                "costUSD": 0.01,
            },
        }
        total = _parse_model_usage_dict(model_usage)
        assert total.input_tokens == 120
        assert total.output_tokens == 60
        assert total.cost == pytest.approx(0.11)
        assert total.served_model == "claude-haiku-5"

    def test_missing_or_malformed_yields_empty(self):
        assert _parse_model_usage_dict(None).is_empty()
        assert _parse_model_usage_dict({}).is_empty()
        assert _parse_model_usage_dict("not-a-dict").is_empty()

    def test_resolve_prefers_model_usage_over_toplevel(self):
        event = {
            "usage": {"input_tokens": 5, "output_tokens": 5},
            "total_cost_usd": 0.02,
            "modelUsage": {
                "claude-sonnet-5": {"inputTokens": 100, "outputTokens": 50},
                "claude-haiku-5": {"inputTokens": 20, "outputTokens": 10},
            },
        }
        resolved = _resolve_node_usage(event)
        # Authoritative totals come from modelUsage (subagent-inclusive), not
        # the main-agent-only top-level usage.
        assert resolved.input_tokens == 120
        assert resolved.output_tokens == 60
        # The top-level figures are retained only as cross-check columns.
        assert resolved.toplevel_input_tokens == 5
        assert resolved.toplevel_output_tokens == 5
        assert resolved.toplevel_cost == 0.02

    def test_resolve_falls_back_to_toplevel_without_model_usage(self):
        event = {
            "usage": {"input_tokens": 5, "output_tokens": 5},
            "total_cost_usd": 0.02,
        }
        resolved = _resolve_node_usage(event)
        assert resolved.input_tokens == 5
        assert resolved.output_tokens == 5
        assert resolved.cost == 0.02
        assert resolved.toplevel_input_tokens == 5
        assert resolved.toplevel_cost == 0.02


class TestErrorExitStillCapturesUsage:
    """bug: an auth-error exit previously stored 0 despite reported spend."""

    def test_streaming_error_result_event_still_yields_usage(self, tmp_path):
        lines = [
            json.dumps(
                {
                    "type": "result",
                    "subtype": "error_during_execution",
                    "is_error": True,
                    "result": "auth error",
                    "modelUsage": {
                        "claude-sonnet-5": {
                            "inputTokens": 10,
                            "cacheReadInputTokens": 800_000,
                        }
                    },
                }
            ),
        ]
        cmd = _make_stream_json_script(tmp_path, lines)
        rc, raw, err, session_id, final_result, usage = asyncio.run(
            _stream_agent_json(
                cmd,
                policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                run_id="run-1",
                node_run_id="nr-1",
                registry=None,
                chunk_sink=None,
                workspace_root=tmp_path,
            )
        )
        assert usage is not None
        assert usage.cache_read_tokens == 800_000
        assert usage.usage_reported is True

    def test_non_streaming_error_envelope_still_yields_usage(self):
        stdout = json.dumps(
            {
                "type": "result",
                "is_error": True,
                "result": "auth error",
                "usage": {"input_tokens": 3, "cache_read_input_tokens": 800_000},
                "total_cost_usd": 0.5,
            }
        )
        usage = _parse_completed_output_usage(stdout)
        assert usage is not None
        assert usage.cache_read_tokens == 800_000
        assert usage.cost == 0.5


class TestServedModelNamesTheNodesOwnSession:
    """A dispatched sub-agent on another tier never becomes the node's served model."""

    _MODEL_USAGE = {
        "claude-sonnet-5-5": {"inputTokens": 100, "outputTokens": 50},
        "claude-haiku-5-5": {"inputTokens": 20, "outputTokens": 10},
    }

    def test_main_model_wins_over_a_later_listed_subagent_model(self):
        total = _parse_model_usage_dict(self._MODEL_USAGE, "claude-sonnet-5-5")
        assert total.served_model == "claude-sonnet-5-5"
        assert total.input_tokens == 120

    def test_unlisted_main_model_falls_back_to_last_listed(self):
        total = _parse_model_usage_dict(self._MODEL_USAGE, "claude-opus-5-5")
        assert total.served_model == "claude-haiku-5-5"

    def test_streamed_run_records_the_init_model_not_the_subagent_model(self, tmp_path):
        lines = [
            json.dumps({"type": "system", "subtype": "init", "model": "claude-sonnet-5-5"}),
            json.dumps(
                {
                    "type": "assistant",
                    "parent_tool_use_id": "toolu_1",
                    "message": {
                        "model": "claude-haiku-5-5",
                        "usage": {"input_tokens": 1, "output_tokens": 1},
                        "content": [],
                    },
                }
            ),
            json.dumps(
                {
                    "type": "result",
                    "is_error": False,
                    "result": "done",
                    "modelUsage": self._MODEL_USAGE,
                }
            ),
        ]
        cmd = _make_stream_json_script(tmp_path, lines)
        *_, usage = asyncio.run(
            _stream_agent_json(
                cmd,
                policy=SandboxPolicy.for_execution(tmp_path, home_dir=tmp_path / "home"),
                run_id="run-1",
                node_run_id="nr-1",
                registry=None,
                chunk_sink=None,
                workspace_root=tmp_path,
            )
        )
        assert usage is not None
        assert usage.served_model == "claude-sonnet-5-5"


class TestNoUsageOutput:
    """A plain-text (no JSON, or JSON with no usage fields) output yields None."""

    def test_plain_text_output_yields_none(self):
        assert _parse_completed_output_usage("just some plain text output") is None

    def test_json_without_usage_fields_yields_none(self):
        stdout = json.dumps({"type": "result", "result": "done"})
        assert _parse_completed_output_usage(stdout) is None
