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

"""REQ-BUG-034 AC-002/AC-004: ``artalized runs status`` shows partial usage as partial.

The reply shapes are the wire shapes documented in ``doc/server-websocket-api.md``: a usage
object whose ``partial`` is true names the ``partial_cause``, and a run total holding a partial
row is itself partial. A run with no partial row prints exactly what it printed before.
"""

from artalized_cli.commands import EXIT_OK
from tests.fakes import FakeServerClient
from tests.test_subcommand_runs import _RUN_ID, _invoke, _projects_handler


def _usage(input_tokens: int, output_tokens: int, **marker: object) -> dict:
    return {
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cache_creation_tokens": 0,
        "cache_read_tokens": 0,
        "thinking_tokens": 0,
        "reported_cost": None,
        "cache_lapse": None,
        **marker,
    }


def _status_client(node_usage: dict, total_usage: dict) -> FakeServerClient:
    return FakeServerClient(
        {
            **_projects_handler(),
            "runs.get": lambda _msg: {
                "type": "run",
                "run": {
                    "id": _RUN_ID,
                    "status": "cancelled",
                    "node_runs": [
                        {
                            "node_id": "execute_task",
                            "node_name": "execute_task",
                            "status": "failed",
                            "usage": node_usage,
                            "served_model": "claude-sonnet-5",
                        },
                        {"node_id": "report", "node_name": "report", "status": "pending"},
                    ],
                    "usage_total": total_usage,
                },
            },
        }
    )


class TestRunsStatusPartialUsage:
    def test_a_partial_node_run_is_shown_with_its_figure_and_its_cause(self) -> None:
        client = _status_client(
            _usage(11, 22, partial=True, partial_cause="wall_clock"),
            _usage(11, 22, partial=True, partial_cause="wall_clock"),
        )

        rc, out, _err = _invoke(["runs", "status", _RUN_ID], client)

        assert rc == EXIT_OK
        assert (
            "  execute_task: failed (in=11 out=22 partial=wall_clock model=claude-sonnet-5)" in out
        )

    def test_the_run_total_holding_a_partial_row_is_shown_as_partial(self) -> None:
        client = _status_client(
            _usage(11, 22, partial=True, partial_cause="cancel"),
            _usage(111, 32, partial=True, partial_cause="cancel"),
        )

        _rc, out, _err = _invoke(["runs", "status", _RUN_ID], client)

        assert "  total: (in=111 out=32 partial=cancel)" in out

    def test_a_run_with_no_partial_row_prints_exactly_as_before(self) -> None:
        client = _status_client(_usage(100, 10), _usage(100, 10))

        _rc, out, _err = _invoke(["runs", "status", _RUN_ID], client)

        assert "  execute_task: failed (in=100 out=10 model=claude-sonnet-5)" in out
        assert "  total: (in=100 out=10)" in out
        assert "partial" not in out

    def test_json_mode_carries_the_marker_and_the_cause_unchanged(self) -> None:
        client = _status_client(
            _usage(11, 22, partial=True, partial_cause="run_timeout"),
            _usage(11, 22, partial=True, partial_cause="run_timeout"),
        )

        _rc, out, _err = _invoke(["runs", "status", _RUN_ID, "--json"], client)

        assert '"partial": true' in out
        assert '"partial_cause": "run_timeout"' in out


def _usage_invocation(node_id: str, **marker: object) -> dict:
    return {
        "node_id": node_id,
        "item_key": None,
        "attempt": 1,
        "served_model": "claude-sonnet-5",
        "input_tokens": 11,
        "output_tokens": 22,
        "cache_write_tokens": 33,
        "cache_read_tokens": 44,
        "cache_status": "cold_start_expected",
        **marker,
    }


class TestRunsUsagePartialColumn:
    def test_the_table_names_the_cause_of_a_partial_invocation(self) -> None:
        message = {
            "type": "run_usage",
            "run_id": _RUN_ID,
            "invocations": [
                _usage_invocation("plan"),
                _usage_invocation("execute_task", partial=True, partial_cause="wall_clock"),
            ],
        }
        client = FakeServerClient({**_projects_handler(), "runs.usage": lambda _m: message})

        rc, out, _err = _invoke(["runs", "usage", _RUN_ID], client)

        assert rc == EXIT_OK
        lines = out.splitlines()
        assert lines[0].split()[-1] == "partial"
        assert lines[2].split()[-1] == "wall_clock"
        assert lines[1].split()[-1] == "-"

    def test_a_ledger_without_a_partial_row_prints_no_partial_column(self) -> None:
        message = {
            "type": "run_usage",
            "run_id": _RUN_ID,
            "invocations": [_usage_invocation("plan")],
        }
        client = FakeServerClient({**_projects_handler(), "runs.usage": lambda _m: message})

        _rc, out, _err = _invoke(["runs", "usage", _RUN_ID], client)

        assert "partial" not in out

    def test_cached_tokens_are_named_when_there_are_any(self) -> None:
        cached = {"cache_creation_tokens": 1200, "cache_read_tokens": 157800}
        client = _status_client(_usage(10, 5, **cached), _usage(10, 5, **cached))

        _rc, out, _err = _invoke(["runs", "status", _RUN_ID], client)

        assert "  total: (in=10 out=5 cache_write=1200 cache_read=157800)" in out
