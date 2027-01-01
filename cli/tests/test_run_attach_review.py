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

"""The attached terminal shows what a review gate reviews and decides it."""

import asyncio
import io
import json
import threading
from collections.abc import Callable

import pytest

from artalized_cli import run_attach
from artalized_cli.review_gate import format_review, split_long_review
from artalized_cli.run_attach import EndOfInput, TerminalInput, _handle_hitl_pending
from tests.fakes import FakeServerClient

_EVENT = {"node_run_id": "nr-1", "node_id": "approve", "node_label": "Approve the entry"}


def _chunk(content_blocks: list[dict]) -> dict:
    return {
        "type": "hitl.get_chunk",
        "run_id": "run-1",
        "node_run_id": "nr-1",
        "index": 0,
        "content": "Review requested for the output of node 'write_entry'",
        "turn_index": 0,
        "final": True,
        "content_blocks": content_blocks,
    }


def _review(output: str | None, paths: list[str] | None = None) -> dict:
    return {
        "type": "review",
        "producer_node_id": "write_entry",
        "in_band_output": output,
        "out_of_band_paths": paths or [],
    }


def _client(gate: Callable[[dict], dict]) -> FakeServerClient:
    return FakeServerClient(
        {
            "hitl.get": gate,
            "hitl.review.decide": lambda msg: {"type": "hitl.review.decide_ok", **msg},
            "hitl.respond.message": lambda _msg: {"type": "hitl.respond.message_ok"},
            "hitl.respond.accept": lambda _msg: {"type": "hitl.respond.accept_ok"},
        }
    )


def _handle(client: FakeServerClient, reader: Callable[[], str]) -> str:
    stdout = io.StringIO()

    async def drive() -> None:
        await _handle_hitl_pending(
            client,
            "run-1",
            _EVENT,
            stdout=stdout,
            stderr=io.StringIO(),
            terminal_input=TerminalInput(reader),
            cancel_event=asyncio.Event(),
        )

    asyncio.run(asyncio.wait_for(drive(), timeout=10))
    return stdout.getvalue()


def _decide(answers: list[str]) -> tuple[list[dict], str]:
    client = _client(lambda _msg: _chunk([_review("## Added\n- a button")]))
    lines = iter(answers)
    out = _handle(client, lambda: next(lines))
    return [m for m in client.sent_requests if m["type"] != "hitl.get"], out


@pytest.mark.parametrize("answer", ["a", "approve", " Yes "])
def test_an_approval_is_sent_as_a_decision(answer: str) -> None:
    sent, out = _decide([answer])

    assert "- a button" in out
    assert [(m["type"], m["decision"]) for m in sent] == [("hitl.review.decide", "approved")]


def test_a_rejection_asks_what_should_change() -> None:
    sent, out = _decide(["r", "", "name the button"])

    assert "what should change?" in out
    assert [(m["decision"], m["feedback"]) for m in sent] == [("rejected", "name the button")]


def test_an_answer_that_is_neither_is_asked_again() -> None:
    sent, _out = _decide(["looks fine", "", "a"])

    assert [m["decision"] for m in sent] == ["approved"]


def test_a_closed_stdin_leaves_the_gate_open_and_says_how_to_decide() -> None:
    sent, out = _decide([EndOfInput()])

    assert sent == []
    assert "artalized runs review run-1 approve --approve" in out


@pytest.mark.parametrize("content_blocks", [[], [_review("text")]])
def test_a_gate_answered_elsewhere_frees_the_terminal(
    content_blocks: list[dict], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(run_attach, "GATE_OPEN_CHECK_SECONDS", 0.01)
    closed = {"type": "error", "code": "already_resolved", "message": "No open HITL turn"}
    replies = iter([_chunk(content_blocks), _chunk(content_blocks)])
    client = _client(lambda _msg: next(replies, closed))
    never_typed = threading.Event()

    def parked_read() -> str:
        never_typed.wait(10)
        return ""

    out = _handle(client, parked_read)
    never_typed.set()

    assert "answered elsewhere" in out
    assert {m["type"] for m in client.sent_requests} == {"hitl.get"}


def test_a_parked_read_serves_the_next_prompt(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run_attach, "GATE_OPEN_CHECK_SECONDS", 0.01)
    typed = threading.Event()
    reads: list[None] = []

    def read() -> str:
        reads.append(None)
        typed.wait(10)
        return "approve"

    async def drive() -> tuple[str | None, str | None]:
        terminal_input = TerminalInput(read)

        async def is_open(value: bool) -> bool:
            return value

        first = await terminal_input.read_line(asyncio.Event(), lambda: is_open(False))
        typed.set()
        return first, await terminal_input.read_line(asyncio.Event(), lambda: is_open(True))

    assert asyncio.run(drive()) == (None, "approve")
    assert len(reads) == 1


def test_a_typed_output_is_shown_key_by_key() -> None:
    shown = format_review(_review(json.dumps({"title": "Entry", "body": "one\ntwo"}), ["out.md"]))

    assert shown == "title: Entry\nbody:\none\ntwo\n\n\nfiles to look at:\n  out.md"


def test_a_review_without_anything_to_show_says_so() -> None:
    assert "no output" in format_review(_review(None))


_LONG_PROPOSAL = "\n".join(
    [
        "# Proposal",
        "",
        *["what changes"] * 12,
        "",
        "## Details of every round",
        "",
        *["a round"] * 10,
        "## More",
        *["a round"] * 40,
    ]
)


def _decide_long(answers: list[str]) -> tuple[list[dict], str]:
    client = _client(lambda _msg: _chunk([_review(_LONG_PROPOSAL)]))
    lines = iter(answers)
    out = _handle(client, lambda: next(lines))
    return [m for m in client.sent_requests if m["type"] != "hitl.get"], out


def test_a_long_proposal_shows_its_start_and_offers_the_rest() -> None:
    sent, out = _decide_long(["a"])

    assert "what changes" in out
    assert "a round" not in out
    assert "(53 more lines: answer m to read them)" in out
    assert [m["decision"] for m in sent] == ["approved"]


def test_the_rest_of_a_long_proposal_is_printed_on_request() -> None:
    sent, out = _decide_long(["m", "r", "smaller"])

    assert out.count("a round") == 50
    assert [m["decision"] for m in sent] == ["rejected"]


def test_a_closed_stdin_prints_all_of_a_long_proposal() -> None:
    _sent, out = _decide_long([EndOfInput()])

    assert out.count("a round") == 50


def test_a_long_text_without_sections_is_cut_between_paragraphs() -> None:
    text = "\n".join(["line"] * 30 + ["", *["other"] * 30])

    assert split_long_review(text) == ("\n".join(["line"] * 30), "\n".join(["other"] * 30))
