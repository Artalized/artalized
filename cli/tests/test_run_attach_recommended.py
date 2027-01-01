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

"""The blocking prompt shows a gate's recommended answer (REQ-CLI-037 AC-003)."""

import asyncio
import io

from artalized_cli.run_attach import TerminalInput, _handle_hitl_pending, fetch_hitl_turn
from tests.fakes import FakeServerClient


def _chunk(**extra: object) -> dict:
    return {
        "type": "hitl.get_chunk",
        "run_id": "run-1",
        "node_run_id": "nr-1",
        "index": 0,
        "content": "Pick a colour",
        "turn_index": 2,
        "final": True,
        **extra,
    }


def _client(chunk: dict) -> FakeServerClient:
    return FakeServerClient(
        {
            "hitl.get": lambda _msg: chunk,
            "hitl.respond.message": lambda msg: {
                "type": "hitl.respond.message_ok",
                "run_id": msg["run_id"],
                "node_run_id": msg["node_run_id"],
            },
            "hitl.respond.accept": lambda msg: {
                "type": "hitl.respond.accept_ok",
                "run_id": msg["run_id"],
                "node_run_id": msg["node_run_id"],
            },
        }
    )


def _prompt_output(chunk: dict) -> str:
    stdout = io.StringIO()

    async def drive() -> None:
        await _handle_hitl_pending(
            _client(chunk),
            "run-1",
            {"node_run_id": "nr-1", "node_label": "pick"},
            stdout=stdout,
            stderr=io.StringIO(),
            terminal_input=TerminalInput(lambda: "red"),
            cancel_event=asyncio.Event(),
        )

    asyncio.run(drive())
    return stdout.getvalue()


def test_fetch_reads_recommended_from_the_final_chunk() -> None:
    chunk = _chunk(recommended={"value": "red", "reason": "safest"})

    turn = asyncio.run(fetch_hitl_turn(_client(chunk), "run-1", "nr-1"))

    assert turn.recommended == {"value": "red", "reason": "safest"}


def test_fetch_leaves_recommended_none_when_the_server_sends_none() -> None:
    turn = asyncio.run(fetch_hitl_turn(_client(_chunk()), "run-1", "nr-1"))

    assert turn.recommended is None


def test_prompt_prints_the_recommended_value_and_reason_beside_the_question() -> None:
    out = _prompt_output(_chunk(recommended={"value": "red", "reason": "safest"}))

    assert "[pick] Pick a colour" in out
    assert "red" in out.split("Pick a colour", 1)[1]
    assert "safest" in out


def test_prompt_prints_the_value_alone_when_there_is_no_reason() -> None:
    out = _prompt_output(_chunk(recommended={"value": "red"}))

    assert "recommended" in out.lower()
    assert "red" in out.split("Pick a colour", 1)[1]


def test_prompt_is_the_old_line_when_nothing_is_recommended() -> None:
    assert _prompt_output(_chunk()) == "[pick] Pick a colour\n"
