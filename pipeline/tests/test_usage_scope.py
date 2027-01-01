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

"""REQ-PIPELINE-111 AC-003: own versus session-cumulative usage of a resumed session.

The fixtures under ``fixtures/resumed_session`` are RECORDED with the real
``claude`` CLI (2.1.311, ``claude-haiku-4-5``): ``first.jsonl`` is a fresh
invocation, ``second.jsonl`` resumes its session with ``--resume``, and
``fork.jsonl`` resumes that session again with ``--resume --fork-session``.
The SessionStart hook events and the host-specific fields of the ``init``
event were removed from the recordings; every ``assistant`` and ``result``
event is verbatim. They confirm the rule in ``usage_scope``: ``modelUsage``
and ``total_cost_usd`` are cumulative after both kinds of resume while the
top-level ``usage`` is the invocation's own.
"""

import json
from pathlib import Path

import pytest

from artalized_pipeline.assistant_backends.claude_code import _parse_completed_output_usage
from artalized_pipeline.usage_scope import (
    CUMULATIVE_CONTEXT_MODES,
    CUMULATIVE_FIELDS_ON_RESUME,
    SCOPE_OWN,
    SCOPE_SESSION_CUMULATIVE,
    split_session_usage,
)
from tests._agent_run_harness import TOOL_NAME, run_agent_pipeline
from tests._helpers import register_cli_double

_FIXTURES = Path(__file__).parent / "fixtures" / "resumed_session"
_TOKEN_FIELDS = (
    "input_tokens",
    "output_tokens",
    "cache_creation_tokens",
    "cache_read_tokens",
    "thinking_tokens",
)


def _result_event(name: str) -> dict:
    events = [json.loads(line) for line in (_FIXTURES / f"{name}.jsonl").read_text().splitlines()]
    return next(event for event in events if event["type"] == "result")


def _cumulative(name: str) -> dict:
    """The figures the engine records for the recorded invocation (modelUsage-derived)."""
    usage = _parse_completed_output_usage(json.dumps(_result_event(name)))
    figures = {field: getattr(usage, field) for field in _TOKEN_FIELDS}
    figures["cost"] = usage.cost
    return figures


def _own_from_toplevel(name: str) -> dict:
    """The invocation's own figures as the tool reports them in the top-level usage."""
    event = _result_event(name)
    toplevel = event["usage"]
    return {
        "input_tokens": toplevel["input_tokens"],
        "output_tokens": toplevel["output_tokens"],
        "cache_creation_tokens": toplevel["cache_creation_input_tokens"],
        "cache_read_tokens": toplevel["cache_read_input_tokens"],
        "thinking_tokens": toplevel["output_tokens_details"]["thinking_tokens"],
    }


@pytest.fixture(autouse=True)
def _registered_fake_ai_tool():
    with register_cli_double(TOOL_NAME):
        yield


class TestRecordedResumeContract:
    def test_resume_and_fork_report_cumulative_model_usage(self) -> None:
        first, second, fork = _cumulative("first"), _cumulative("second"), _cumulative("fork")

        for field in (*_TOKEN_FIELDS, "cost"):
            assert second[field] > first[field]
            assert fork[field] > second[field]

    def test_constants_cover_the_recorded_cumulative_fields_and_modes(self) -> None:
        assert CUMULATIVE_FIELDS_ON_RESUME == {*_TOKEN_FIELDS, "cost"}
        assert CUMULATIVE_CONTEXT_MODES == {"shared", "fork"}


class TestSplitSessionUsage:
    def test_shared_resume_own_is_cumulative_minus_predecessor(self) -> None:
        scoped = split_session_usage(
            _cumulative("second"), resumed=True, predecessor=_cumulative("first")
        )

        expected_own = _own_from_toplevel("second")
        assert {field: scoped.own[field] for field in _TOKEN_FIELDS} == expected_own
        assert scoped.own["input_tokens"] != _cumulative("second")["input_tokens"]
        assert scoped.own["cost"] == pytest.approx(0.035003 - 0.0307957)
        assert scoped.session == _cumulative("second")
        assert scoped.cost_scope == SCOPE_OWN

    def test_fork_resume_own_is_cumulative_minus_the_forked_session_state(self) -> None:
        scoped = split_session_usage(
            _cumulative("fork"), resumed=True, predecessor=_cumulative("second")
        )

        assert {field: scoped.own[field] for field in _TOKEN_FIELDS} == _own_from_toplevel("fork")
        assert scoped.cost_scope == SCOPE_OWN

    def test_fresh_session_reports_its_own_figures(self) -> None:
        scoped = split_session_usage(_cumulative("first"), resumed=False, predecessor=None)

        assert scoped.own == _cumulative("first")
        assert scoped.session is None
        assert scoped.cost_scope == SCOPE_OWN

    def test_missing_predecessor_never_presents_cumulative_as_own(self) -> None:
        scoped = split_session_usage(_cumulative("second"), resumed=True, predecessor=None)

        assert all(scoped.own[field] is None for field in _TOKEN_FIELDS)
        assert scoped.own["cost"] == _cumulative("second")["cost"]
        assert scoped.session == _cumulative("second")
        assert scoped.cost_scope == SCOPE_SESSION_CUMULATIVE

    def test_negative_difference_falls_back_to_cumulative_scope(self) -> None:
        scoped = split_session_usage(
            _cumulative("first"), resumed=True, predecessor=_cumulative("second")
        )

        assert all(scoped.own[field] is None for field in _TOKEN_FIELDS)
        assert scoped.cost_scope == SCOPE_SESSION_CUMULATIVE

    def test_a_field_the_tool_did_not_report_stays_unknown(self) -> None:
        reported = {**_cumulative("second"), "thinking_tokens": None}

        scoped = split_session_usage(reported, resumed=True, predecessor=_cumulative("first"))

        assert scoped.own["thinking_tokens"] is None
        assert scoped.own["input_tokens"] == _own_from_toplevel("second")["input_tokens"]


def _replaying_tool_script(call_log: Path, recordings: list[str]) -> str:
    """A Claude-shaped double replaying one recorded stream per call, in order."""
    paths = [str(_FIXTURES / f"{name}.jsonl") for name in recordings]
    return f"""
import sys

recordings = {paths!r}
with open({str(call_log)!r}, "a+") as log:
    log.write(repr(sys.argv[1:]) + "\\n")
    log.seek(0)
    call_index = len(log.read().splitlines()) - 1
sys.stdout.write(open(recordings[call_index]).read())
"""


def _run_two_shared_nodes(tmp_path: Path, monkeypatch, recordings: list[str]):
    nodes = {
        "first": {"type": "agent", "prompt": "Start."},
        "second": {
            "type": "agent",
            "prompt": "Continue.",
            "context": "shared",
            "input": {"upstream_output": "${nodes.first.output}"},
        },
    }
    script = _replaying_tool_script(tmp_path / "calls.log", recordings)
    store, run_id = run_agent_pipeline(tmp_path, monkeypatch, nodes, script, "usage-scope-test")
    rows = {row["node_id"]: row for row in store.list_invocation_usage(run_id)}
    return store, run_id, rows


class TestEngineSeparatesOwnFromCumulative:
    def test_resumed_node_records_own_usage_and_the_cumulative_session_figures(
        self, tmp_path, monkeypatch
    ) -> None:
        store, run_id, rows = _run_two_shared_nodes(tmp_path, monkeypatch, ["first", "second"])

        first, second = rows["first"], rows["second"]
        assert first["session_id"] == second["session_id"] == _result_event("first")["session_id"]
        assert first["resumed_session_id"] is None
        assert second["resumed_session_id"] == first["session_id"]
        assert first["reported_cost_scope"] == second["reported_cost_scope"] == SCOPE_OWN

        own_second = _own_from_toplevel("second")
        assert second["usage_input_tokens"] == own_second["input_tokens"]
        assert second["usage_output_tokens"] == own_second["output_tokens"]
        assert second["usage_cache_read_tokens"] == own_second["cache_read_tokens"]
        assert second["session_input_tokens"] == _cumulative("second")["input_tokens"]
        assert second["usage_input_tokens"] != second["session_input_tokens"]
        assert second["session_cost"] == pytest.approx(_cumulative("second")["cost"])
        assert second["reported_cost"] == pytest.approx(0.035003 - 0.0307957)
        assert first["session_input_tokens"] is None

    def test_run_total_is_the_sum_of_own_figures_not_of_cumulative_ones(
        self, tmp_path, monkeypatch
    ) -> None:
        store, run_id, rows = _run_two_shared_nodes(tmp_path, monkeypatch, ["first", "second"])

        total = store.aggregate_run_usage(run_id)

        # The session's last cumulative figure is the whole session's usage, so the
        # per-node sum must equal it -- summing both cumulative figures would exceed it.
        cumulative_second = _cumulative("second")
        assert total["usage_input_tokens"] == cumulative_second["input_tokens"]
        assert total["usage_output_tokens"] == cumulative_second["output_tokens"]
        assert total["usage_cache_read_tokens"] == cumulative_second["cache_read_tokens"]
        assert total["reported_cost"] == pytest.approx(cumulative_second["cost"])
        double_counted = _cumulative("first")["input_tokens"] + cumulative_second["input_tokens"]
        assert total["usage_input_tokens"] != double_counted

    def test_fork_resume_is_scoped_against_the_session_it_forked(
        self, tmp_path, monkeypatch
    ) -> None:
        # The first node replays the recorded state of the session that is then forked
        # (`second.jsonl`'s cumulative figures); the second node replays the recorded fork.
        store, run_id, rows = _run_two_shared_nodes(tmp_path, monkeypatch, ["second", "fork"])

        forked = rows["second"]
        assert forked["session_id"] == _result_event("fork")["session_id"]
        assert forked["resumed_session_id"] == rows["first"]["session_id"]
        assert forked["session_id"] != forked["resumed_session_id"]
        own_fork = _own_from_toplevel("fork")
        assert forked["usage_input_tokens"] == own_fork["input_tokens"]
        assert forked["usage_output_tokens"] == own_fork["output_tokens"]
        assert forked["usage_thinking_tokens"] == own_fork["thinking_tokens"]
        assert forked["session_input_tokens"] == _cumulative("fork")["input_tokens"]
        assert forked["reported_cost_scope"] == SCOPE_OWN
