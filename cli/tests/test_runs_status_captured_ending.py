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

"""``artalized runs status`` shows the callee ending a ``pipeline`` node captured (REQ-PIPELINE-135 AC-004).

The ``output_detail`` shape is the wire shape documented in ``doc/server-websocket-api.md``
("Pipeline node run output_detail"): a JSON string of ``kind`` ``pipeline`` whose
``captured_ending`` is ``{end_status, end_message}``, or ``null`` when the callee completed.
"""

import json

from artalized_cli.commands import EXIT_OK
from artalized_cli.commands.runs import _captured_ending_line
from tests.fakes import FakeServerClient
from tests.test_subcommand_runs import _RUN_ID, _invoke, _projects_handler


def _detail(captured_ending: dict | None) -> str:
    return json.dumps({"kind": "pipeline", "captured_ending": captured_ending})


_HALTED = {"end_status": "halted", "end_message": "callee halted: nothing to deliver"}


def _client(output_detail: str | None) -> FakeServerClient:
    return FakeServerClient(
        {
            **_projects_handler(),
            "runs.get": lambda _msg: {
                "type": "run",
                "run": {
                    "id": _RUN_ID,
                    "status": "completed",
                    "node_runs": [
                        {
                            "node_id": "call",
                            "node_name": "call",
                            "status": "completed",
                            "output_detail": output_detail,
                        },
                        {"node_id": "report", "node_name": "report", "status": "completed"},
                    ],
                },
            },
        }
    )


class TestCapturedEndingLine:
    def test_names_the_end_status_and_message(self) -> None:
        assert _captured_ending_line(_detail(_HALTED)) == (
            "callee ended: halted (callee halted: nothing to deliver)"
        )

    def test_a_missing_message_has_no_dangling_parentheses(self) -> None:
        line = _captured_ending_line(_detail({"end_status": "failed", "end_message": ""}))

        assert line == "callee ended: failed"

    def test_a_completed_callee_prints_nothing(self) -> None:
        assert _captured_ending_line(_detail(None)) is None

    def test_other_details_and_malformed_values_print_nothing(self) -> None:
        assert _captured_ending_line(json.dumps({"kind": "agent"})) is None
        assert _captured_ending_line("not json") is None
        assert _captured_ending_line(None) is None


class TestRunsStatusCapturedEnding:
    def test_the_ending_is_indented_beneath_its_call_node(self) -> None:
        rc, out, _err = _invoke(["runs", "status", _RUN_ID], _client(_detail(_HALTED)))

        assert rc == EXIT_OK
        assert (
            "  call: completed\n    callee ended: halted (callee halted: nothing to deliver)\n"
            "  report: completed" in out
        )

    def test_a_completed_callee_prints_no_ending_line(self) -> None:
        _rc, out, _err = _invoke(["runs", "status", _RUN_ID], _client(_detail(None)))

        assert "callee ended" not in out

    def test_json_mode_carries_the_output_detail_unchanged(self) -> None:
        detail = _detail(_HALTED)

        _rc, out, _err = _invoke(["runs", "status", _RUN_ID, "--json"], _client(detail))

        assert json.loads(out)["node_runs"][0]["output_detail"] == detail
