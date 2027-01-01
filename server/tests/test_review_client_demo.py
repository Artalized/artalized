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

"""The demo review client sends an edited approval (REQ-SERVER-041 AC-007) and
per-row decision-form edits (REQ-PIPELINE-129 AC-006)."""

import asyncio
import importlib.util
import json
import subprocess
import sys
import types
from pathlib import Path

import pytest

CLIENT_PATH = Path(__file__).resolve().parents[2] / "demo" / "scripts" / "review_client.py"


def _load_client():
    spec = importlib.util.spec_from_file_location("review_client_demo", CLIENT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _RecordingSocket:
    """Records what the client sends and answers with a decision acknowledgement."""

    def __init__(self) -> None:
        self.sent: list[dict] = []

    async def send(self, raw: str) -> None:
        self.sent.append(json.loads(raw))

    async def recv(self) -> str:
        return json.dumps({"type": "hitl.review.decide_ok"})


def test_a_typed_producer_edit_is_sent_as_a_json_object():
    client = _load_client()
    review = {"output_schema": {"output": {"type": "string", "required": True}}}
    assert client._build_edited_output(review, '{"output": "edited"}') == {"output": "edited"}


def test_an_untyped_producer_edit_is_sent_as_text():
    client = _load_client()
    assert client._build_edited_output({"output_schema": None}, "plain text") == "plain text"


def test_a_typed_producer_edit_that_is_not_an_object_is_refused():
    client = _load_client()
    review = {"output_schema": {"output": {"type": "string", "required": True}}}
    with pytest.raises(SystemExit):
        client._build_edited_output(review, "not json")


def test_the_edited_output_rides_on_the_approval_request():
    client = _load_client()
    socket = _RecordingSocket()
    asyncio.run(
        client._send_decision(
            socket, "run-1", "nr-1", "approved", None, timeout=1.0, edited_output={"output": "x"}
        )
    )
    assert socket.sent == [
        {
            "type": "hitl.review.decide",
            "run_id": "run-1",
            "node_run_id": "nr-1",
            "decision": "approved",
            "edited_output": {"output": "x"},
        }
    ]


def test_a_plain_approval_request_carries_no_edited_output():
    client = _load_client()
    socket = _RecordingSocket()
    asyncio.run(client._send_decision(socket, "run-1", "nr-1", "approved", None, timeout=1.0))
    assert "edited_output" not in socket.sent[0]


def test_an_edit_with_a_rejection_is_refused_before_connecting():
    completed = subprocess.run(
        [
            sys.executable,
            str(CLIENT_PATH),
            "--decision",
            "rejected",
            "--feedback",
            "no",
            "--edited-output",
            "text",
        ],
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 1
    assert "--edited-output is only valid with --decision approved" in completed.stderr


_DECISION_FORM = {
    "rows": "rows",
    "label": "item",
    "context": "note",
    "choice": {"key": "decision", "choices": ["keep", "swap", "drop"]},
    "text_fields": ["comment"],
}

_ROWS = [
    {"item": "flour", "note": "500 g", "decision": "keep", "comment": ""},
    {"item": "butter", "note": "250 g", "decision": "swap", "comment": ""},
    {"item": "eggs", "note": "3", "decision": "keep", "comment": ""},
]


def _form_review(rows_value: object = None) -> dict:
    rows = _ROWS if rows_value is None else rows_value
    return {
        "type": "review",
        "producer_node_id": "check_recipe",
        "in_band_output": json.dumps({"rows": rows}),
        "output_schema": {"rows": {"type": "list", "required": True}},
        "decision_form": _DECISION_FORM,
    }


def test_a_row_spec_is_parsed_into_index_key_and_value():
    client = _load_client()
    assert client.parse_row_spec("2:comment=no eggs=left") == (2, "comment", "no eggs=left")
    assert client.parse_row_spec("0:comment=") == (0, "comment", "")


@pytest.mark.parametrize(
    "spec", ["decision=swap", "0:decision", "x:decision=swap", "-1:a=b", "0:=b"]
)
def test_a_malformed_row_spec_is_refused(spec):
    client = _load_client()
    with pytest.raises(ValueError):
        client.parse_row_spec(spec)


def test_row_edits_change_only_the_edited_fields_of_the_typed_output():
    client = _load_client()
    edited = client.apply_row_edits(_form_review(), ["0:decision=drop", "2:comment=no eggs left"])
    expected_rows = [dict(row) for row in _ROWS]
    expected_rows[0]["decision"] = "drop"
    expected_rows[2]["comment"] = "no eggs left"
    assert edited == {"rows": expected_rows}


def test_row_edits_decode_a_rows_value_carried_as_a_json_string():
    client = _load_client()
    edited = client.apply_row_edits(_form_review(json.dumps(_ROWS)), ["1:decision=keep"])
    assert edited["rows"][1]["decision"] == "keep"
    assert edited["rows"][0] == _ROWS[0]


@pytest.mark.parametrize(
    "spec",
    [
        "3:decision=keep",
        "0:item=lentils",
        "0:note=changed",
        "0:decision=burn",
    ],
)
def test_a_row_edit_outside_the_form_is_refused(spec):
    client = _load_client()
    with pytest.raises(ValueError):
        client.apply_row_edits(_form_review(), [spec])


def test_a_row_edit_without_a_decision_form_is_refused():
    client = _load_client()
    review = {"in_band_output": json.dumps({"output": "x"}), "output_schema": None}
    with pytest.raises(ValueError, match="decision form"):
        client.apply_row_edits(review, ["0:decision=keep"])


def test_an_invalid_row_edit_exits_without_a_decision():
    client = _load_client()
    with pytest.raises(SystemExit):
        client._build_row_edited_output(_form_review(), ["0:decision=burn"])


def test_a_row_edit_with_a_rejection_is_refused_before_connecting():
    completed = subprocess.run(
        [
            sys.executable,
            str(CLIENT_PATH),
            "--decision",
            "rejected",
            "--feedback",
            "no",
            "--row",
            "0:decision=swap",
        ],
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 1
    assert "--row is only valid with --decision approved" in completed.stderr


def test_a_row_edit_with_an_edited_output_is_refused_before_connecting():
    completed = subprocess.run(
        [
            sys.executable,
            str(CLIENT_PATH),
            "--decision",
            "approved",
            "--edited-output",
            "text",
            "--row",
            "0:decision=swap",
        ],
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 1
    assert "mutually exclusive" in completed.stderr


def test_a_malformed_row_spec_is_refused_before_connecting():
    completed = subprocess.run(
        [sys.executable, str(CLIENT_PATH), "--decision", "approved", "--row", "oops"],
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 1
    assert "INDEX:KEY=VALUE" in completed.stderr


class _ReviewServerSocket:
    """A scripted server: authenticates, pushes one pending review and records decisions."""

    def __init__(self, review: dict) -> None:
        self.review = review
        self.sent: list[dict] = []
        self._replies: list[dict] = [
            {"type": "auth_ok", "user_id": "u"},
            {
                "type": "hitl.pending",
                "run_id": "run-1",
                "node_run_id": "nr-1",
                "node_label": "gate",
            },
            {"type": "hitl.get_chunk", "final": True, "content_blocks": [review]},
            {"type": "hitl.review.decide_ok"},
        ]

    async def send(self, raw: str) -> None:
        self.sent.append(json.loads(raw))

    async def recv(self) -> str:
        return json.dumps(self._replies.pop(0))


def test_the_row_edits_ride_on_the_approval_request(monkeypatch):
    client = _load_client()
    socket = _ReviewServerSocket(_form_review())

    class _Connection:
        async def __aenter__(self):
            return socket

        async def __aexit__(self, *exc_info):
            return False

    monkeypatch.setitem(
        sys.modules, "websockets", types.SimpleNamespace(connect=lambda url: _Connection())
    )
    args = client.argparse.Namespace(
        url="ws://unused",
        id_token="token",
        session_token=None,
        decision="approved",
        feedback=None,
        edited_output=None,
        row=["0:decision=swap"],
        timeout=5,
    )

    asyncio.run(client._run(args))

    decision_request = socket.sent[-1]
    assert decision_request["type"] == "hitl.review.decide"
    assert decision_request["decision"] == "approved"
    edited_rows = decision_request["edited_output"]["rows"]
    assert edited_rows[0]["decision"] == "swap"
    assert edited_rows[1:] == _ROWS[1:]
