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

"""Coverage for the ``artalized runs`` supervision verbs (REQ-CLI-031).

``runs list``, ``runs status --json`` (waiting gates), ``runs answer``,
``runs review``, ``runs cancel`` and ``runs output`` against a fake server whose
payloads copy the wire shape the real server sends (``hitl.get_chunk``,
``runs_list``, ``pipelines_list``, ``runs.cancel_ok``, ``hitl.review.decide_ok``
and the ``error`` frames). ``tests/integration/test_runs_gate_verbs_e2e.py``
checks the same shapes against a running server.
"""

import argparse
import io
import json
from collections.abc import Callable
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_RUNTIME
from artalized_cli.commands import runs as runs_command
from artalized_cli.config import Config
from tests.fakes import FakeServerClient

_WORKSPACE = Path("/workspace/project")
_PROJECT_ID = "proj-1"
_RUN_ID = "run-77"
_DIALOGUE_NODE_RUN = "nr-dialogue"
_CHOICE_NODE_RUN = "nr-choice"
_REVIEW_NODE_RUN = "nr-review"


def _parse_argv(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def _invoke(argv: list[str], client: FakeServerClient) -> tuple[int, str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    code = runs_command.run(
        _parse_argv(argv),
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=lambda _config: client,
        workspace_root=_WORKSPACE,
        stdout=stdout,
        stderr=stderr,
        signal_installer=lambda _event: lambda: None,
    )
    return code, stdout.getvalue(), stderr.getvalue()


def _node_run(node_run_id: str, name: str, status: str) -> dict:
    return {
        "id": node_run_id,
        "node_id": f"uuid-{name}",
        "short_id": name,
        "node_name": name,
        "status": status,
    }


def _run(status: str = "running", result: str | None = None) -> dict:
    return {
        "id": _RUN_ID,
        "status": status,
        "result": result,
        "node_runs": [
            _node_run("nr-begin", "begin", "completed"),
            _node_run(_DIALOGUE_NODE_RUN, "ask", "hitl_needed"),
            _node_run(_CHOICE_NODE_RUN, "pick", "hitl_needed"),
            _node_run(_REVIEW_NODE_RUN, "gate", "hitl_needed"),
        ],
    }


def _chunk(node_run_id: str, content: str, content_blocks: list[dict] | None = None) -> dict:
    frame: dict = {
        "type": "hitl.get_chunk",
        "run_id": _RUN_ID,
        "node_run_id": node_run_id,
        "index": 0,
        "content": content,
        "turn_index": 3,
        "final": True,
    }
    if content_blocks:
        frame["content_blocks"] = content_blocks
    return frame


_CHOICE_BLOCK = {
    "type": "choice",
    "options": [{"value": "red", "label": "Red"}, {"value": "blue", "label": "Blue"}],
}
_REVIEW_BLOCK = {
    "type": "review",
    "producer_node_id": "apply_change",
    "in_band_output": '{"output": "applied change v1"}',
    "out_of_band_paths": ["src/example_module.py"],
}


def _error(code: str, message: str) -> dict:
    return {"type": "error", "code": code, "message": message}


def _handlers(run: dict | None = None, **overrides: Callable[[dict], dict]) -> dict:
    prompts = {
        _DIALOGUE_NODE_RUN: _chunk(_DIALOGUE_NODE_RUN, "Confirm to continue?"),
        _CHOICE_NODE_RUN: _chunk(_CHOICE_NODE_RUN, "Pick a colour", [_CHOICE_BLOCK]),
        _REVIEW_NODE_RUN: _chunk(_REVIEW_NODE_RUN, "Review requested", [_REVIEW_BLOCK]),
    }
    handlers: dict[str, Callable[[dict], dict]] = {
        "list_projects": lambda _msg: {
            "type": "projects_list",
            "projects": [
                {
                    "id": _PROJECT_ID,
                    "name": "project",
                    "workspace_path": str(_WORKSPACE.resolve()),
                }
            ],
        },
        "runs.get": lambda _msg: {"type": "run", "run": run or _run()},
        "hitl.get": lambda msg: prompts[msg["node_run_id"]],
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
        "hitl.review.decide": lambda msg: {
            "type": "hitl.review.decide_ok",
            "run_id": msg["run_id"],
            "node_run_id": msg["node_run_id"],
            "decision": msg["decision"],
        },
        "runs.cancel": lambda msg: {
            "type": "runs.cancel_ok",
            "run_id": msg["run_id"],
            "status": "cancelled",
        },
    }
    handlers.update(overrides)
    return handlers


def _sent(client: FakeServerClient, message_type: str) -> list[dict]:
    return [request for request in client.sent_requests if request["type"] == message_type]


class TestRunsListVerb:
    _PIPELINES = [
        {"id": "pl-a", "name": "alpha", "workspace_path": str(_WORKSPACE.resolve())},
        {"id": "pl-b", "name": "beta", "workspace_path": str(_WORKSPACE.resolve())},
        {"id": "pl-other", "name": "elsewhere", "workspace_path": "/somewhere/else"},
    ]
    _RUNS = {
        "pl-a": [{"id": "r1", "status": "completed", "start_timestamp": "2026-01-01T10:00:00Z"}],
        "pl-b": [{"id": "r2", "status": "running", "start_timestamp": "2026-01-02T10:00:00Z"}],
    }
    _PIPELINE_NAMES = {"pl-a": "alpha", "pl-b": "beta"}

    def _project_wide_runs(self, msg: dict) -> dict:
        runs = [
            {**run, "pipeline_id": pipeline_id, "pipeline_name": self._PIPELINE_NAMES[pipeline_id]}
            for pipeline_id, pipeline_runs in self._RUNS.items()
            for run in pipeline_runs
            if msg.get("status") in (None, run["status"])
        ]
        runs.sort(key=lambda run: run["start_timestamp"], reverse=True)
        return {"type": "runs_list", "runs": runs, "page": 0, "page_size": 20, "has_more": False}

    def _per_pipeline_runs(self, msg: dict) -> dict:
        return {
            "type": "runs_list",
            "runs": self._RUNS[msg["pipeline_id"]],
            "page": 0,
            "page_size": msg["page_size"],
            "has_more": False,
        }

    def _handlers_for(self, runs_list: Callable[[dict], dict]) -> dict:
        return _handlers(
            **{
                "list_pipelines": lambda _msg: {
                    "type": "pipelines_list",
                    "pipelines": self._PIPELINES,
                },
                "runs.list": runs_list,
            }
        )

    def _current_server(self) -> dict:
        return self._handlers_for(
            lambda msg: (
                self._per_pipeline_runs(msg)
                if msg.get("pipeline_id")
                else self._project_wide_runs(msg)
            )
        )

    def _older_server(self) -> dict:
        def runs_list(msg: dict) -> dict:
            if not msg.get("pipeline_id"):
                return {
                    "type": "error",
                    "message": "Missing required field: pipeline_id",
                    "field": "pipeline_id",
                }
            return self._per_pipeline_runs(msg)

        return self._handlers_for(runs_list)

    def test_text_lists_each_run_with_id_pipeline_and_state_newest_first(self) -> None:
        client = FakeServerClient(self._current_server())

        code, out, _err = _invoke(["runs", "list"], client)

        assert code == EXIT_OK
        lines = [line for line in out.splitlines() if line.strip()]
        assert lines[1].split()[:3] == ["r2", "beta", "running"]
        assert lines[2].split()[:3] == ["r1", "alpha", "completed"]
        # One project-wide request answers it: no pipeline enumeration, no per-pipeline loop.
        assert _sent(client, "list_pipelines") == []
        (request,) = _sent(client, "runs.list")
        assert request["project_id"] == _PROJECT_ID
        assert "pipeline_id" not in request

    def test_json_carries_the_same_runs(self) -> None:
        client = FakeServerClient(self._current_server())

        code, out, _err = _invoke(["runs", "list", "--json"], client)

        assert code == EXIT_OK
        listed = json.loads(out)
        assert [(run["id"], run["pipeline"], run["status"]) for run in listed] == [
            ("r2", "beta", "running"),
            ("r1", "alpha", "completed"),
        ]
        assert all("pipeline_name" not in run for run in listed)

    def test_status_filter_is_sent_with_the_project_wide_request(self) -> None:
        client = FakeServerClient(self._current_server())

        code, out, _err = _invoke(["runs", "list", "--status", "running", "--json"], client)

        assert code == EXIT_OK
        assert [run["id"] for run in json.loads(out)] == ["r2"]
        assert _sent(client, "runs.list")[0]["status"] == "running"

    def test_pipeline_filter_narrows_the_listing(self) -> None:
        client = FakeServerClient(self._current_server())

        code, out, _err = _invoke(["runs", "list", "--pipeline", "alpha", "--json"], client)

        assert code == EXIT_OK
        assert [run["id"] for run in json.loads(out)] == ["r1"]
        assert [request["pipeline_id"] for request in _sent(client, "runs.list")] == ["pl-a"]

    def test_unknown_pipeline_filter_exits_non_zero(self) -> None:
        client = FakeServerClient(self._current_server())

        code, _out, err = _invoke(["runs", "list", "--pipeline", "nope"], client)

        assert code == EXIT_INPUT
        assert "nope" in err

    def test_an_older_server_is_asked_once_per_pipeline_of_the_project(self) -> None:
        client = FakeServerClient(self._older_server())

        code, out, _err = _invoke(["runs", "list", "--json"], client)

        assert code == EXIT_OK
        assert [(run["id"], run["pipeline"]) for run in json.loads(out)] == [
            ("r2", "beta"),
            ("r1", "alpha"),
        ]
        assert _sent(client, "list_pipelines")[0]["project_id"] == _PROJECT_ID
        per_pipeline = {request.get("pipeline_id") for request in _sent(client, "runs.list")}
        assert per_pipeline == {None, "pl-a", "pl-b"}

    def test_any_other_refusal_is_reported_without_the_fallback(self) -> None:
        client = FakeServerClient(
            self._handlers_for(lambda _msg: _error("not_authorized", "caller is not allowlisted"))
        )

        code, _out, err = _invoke(["runs", "list"], client)

        assert code != EXIT_OK
        assert "not_authorized" in err
        assert _sent(client, "list_pipelines") == []


class TestRunsStatusGates:
    def test_json_reports_every_waiting_gate_with_kind_question_and_choices(self) -> None:
        client = FakeServerClient(_handlers())

        code, out, _err = _invoke(["runs", "status", _RUN_ID, "--json"], client)

        assert code == EXIT_OK
        gates = {gate["node_name"]: gate for gate in json.loads(out)["gates"]}
        assert set(gates) == {"ask", "pick", "gate"}
        assert gates["ask"]["kind"] == "dialogue"
        assert gates["ask"]["question"] == "Confirm to continue?"
        assert gates["ask"]["node_run_id"] == _DIALOGUE_NODE_RUN
        assert gates["ask"]["node_id"] == "uuid-ask"
        assert "choices" not in gates["ask"]
        assert gates["pick"]["kind"] == "choice"
        assert gates["pick"]["choices"] == ["red", "blue"]
        assert gates["gate"]["kind"] == "review"
        assert gates["gate"]["review"]["producer_node_id"] == "apply_change"

    def test_json_gate_passes_through_created_at_and_reprompt_when_the_server_sends_them(
        self,
    ) -> None:
        reasked = {
            **_chunk(_CHOICE_NODE_RUN, "Pick a colour", [_CHOICE_BLOCK]),
            "created_at": "2026-12-01T10:00:00.000000+00:00",
            "reprompt": True,
        }
        client = FakeServerClient(_handlers(**{"hitl.get": lambda _msg: reasked}))

        code, out, _err = _invoke(["runs", "status", _RUN_ID, "--json"], client)

        assert code == EXIT_OK
        gate = json.loads(out)["gates"][0]
        assert gate["created_at"] == "2026-12-01T10:00:00.000000+00:00"
        assert gate["reprompt"] is True

    def test_json_gate_omits_created_at_and_reprompt_when_an_older_server_sends_neither(
        self,
    ) -> None:
        client = FakeServerClient(_handlers())

        code, out, _err = _invoke(["runs", "status", _RUN_ID, "--json"], client)

        assert code == EXIT_OK
        for gate in json.loads(out)["gates"]:
            assert "created_at" not in gate
            assert "reprompt" not in gate

    def test_json_gate_carries_recommended_only_when_the_server_sends_it(self) -> None:
        recommended = {"value": "blue", "reason": "matches the brand"}
        sent = {
            **_chunk(_CHOICE_NODE_RUN, "Pick a colour", [_CHOICE_BLOCK]),
            "recommended": recommended,
        }
        client = FakeServerClient(
            _handlers(
                **{
                    "hitl.get": lambda msg: (
                        sent
                        if msg["node_run_id"] == _CHOICE_NODE_RUN
                        else _chunk(msg["node_run_id"], "Confirm to continue?")
                    )
                }
            )
        )

        code, out, _err = _invoke(["runs", "status", _RUN_ID, "--json"], client)

        assert code == EXIT_OK
        gates = {gate["node_name"]: gate for gate in json.loads(out)["gates"]}
        assert gates["pick"]["recommended"] == recommended
        assert "recommended" not in gates["ask"]

    def test_a_run_with_no_waiting_gate_has_an_empty_gate_list(self) -> None:
        finished = {**_run("completed"), "node_runs": [_node_run("nr-begin", "begin", "completed")]}
        client = FakeServerClient(_handlers(finished))

        code, out, _err = _invoke(["runs", "status", _RUN_ID, "--json"], client)

        assert code == EXIT_OK
        assert json.loads(out)["gates"] == []
        assert _sent(client, "hitl.get") == []

    def test_a_gate_resolved_between_read_and_fetch_is_left_out(self) -> None:
        client = FakeServerClient(
            _handlers(**{"hitl.get": lambda _msg: _error("already_resolved", "No open HITL turn")})
        )

        code, out, _err = _invoke(["runs", "status", _RUN_ID, "--json"], client)

        assert code == EXIT_OK
        assert json.loads(out)["gates"] == []


class TestRunsAnswerVerb:
    def test_message_and_accept_send_both_frames_with_the_open_turn(self) -> None:
        client = FakeServerClient(_handlers())

        code, out, _err = _invoke(
            ["runs", "answer", _RUN_ID, "ask", "--message", "yes", "--accept"], client
        )

        assert code == EXIT_OK
        assert "the run resumes" in out
        message = _sent(client, "hitl.respond.message")[0]
        assert message["response"] == "yes"
        assert message["node_run_id"] == _DIALOGUE_NODE_RUN
        assert message["turn_index"] == 3
        accept = _sent(client, "hitl.respond.accept")[0]
        assert accept["turn_index"] == 3
        assert "selected_choice" not in accept

    def test_message_alone_leaves_the_gate_open(self) -> None:
        client = FakeServerClient(_handlers())

        code, out, _err = _invoke(["runs", "answer", _RUN_ID, "ask", "--message", "hmm"], client)

        assert code == EXIT_OK
        assert "stays open" in out
        assert _sent(client, "hitl.respond.accept") == []

    def test_choice_finalises_with_the_selected_choice(self) -> None:
        client = FakeServerClient(_handlers())

        code, _out, _err = _invoke(["runs", "answer", _RUN_ID, "pick", "--choice", "blue"], client)

        assert code == EXIT_OK
        assert _sent(client, "hitl.respond.accept")[0]["selected_choice"] == "blue"
        assert _sent(client, "hitl.respond.message") == []

    def test_node_may_be_named_by_node_run_id(self) -> None:
        client = FakeServerClient(_handlers())

        code, _out, _err = _invoke(
            ["runs", "answer", _RUN_ID, _DIALOGUE_NODE_RUN, "--accept"], client
        )

        assert code == EXIT_OK
        assert _sent(client, "hitl.respond.accept")[0]["node_run_id"] == _DIALOGUE_NODE_RUN

    def test_invalid_choice_exits_non_zero_with_the_servers_code(self) -> None:
        client = FakeServerClient(
            _handlers(
                **{
                    "hitl.respond.accept": lambda _msg: _error(
                        "invalid_choice", "selected_choice is not one of the offered options"
                    )
                }
            )
        )

        code, _out, err = _invoke(["runs", "answer", _RUN_ID, "pick", "--choice", "green"], client)

        assert code == EXIT_INPUT
        assert "error[invalid_choice]" in err

    def test_already_resolved_gate_exits_non_zero_with_the_servers_code(self) -> None:
        client = FakeServerClient(
            _handlers(**{"hitl.get": lambda _msg: _error("already_resolved", "No open HITL turn")})
        )

        code, _out, err = _invoke(["runs", "answer", _RUN_ID, "ask", "--accept"], client)

        assert code == EXIT_INPUT
        assert "error[already_resolved]" in err
        assert _sent(client, "hitl.respond.accept") == []

    def test_unknown_node_exits_non_zero(self) -> None:
        client = FakeServerClient(_handlers())

        code, _out, err = _invoke(["runs", "answer", _RUN_ID, "missing", "--accept"], client)

        assert code == EXIT_INPUT
        assert "error[not_found]" in err

    def test_a_review_gate_is_pointed_at_runs_review(self) -> None:
        client = FakeServerClient(_handlers())

        code, _out, err = _invoke(["runs", "answer", _RUN_ID, "gate", "--accept"], client)

        assert code == EXIT_INPUT
        assert "runs review" in err
        assert _sent(client, "hitl.respond.accept") == []

    def test_nothing_to_send_is_refused_before_any_request(self) -> None:
        client = FakeServerClient(_handlers())

        code, _out, err = _invoke(["runs", "answer", _RUN_ID, "ask"], client)

        assert code == EXIT_INPUT
        assert "error[missing_field]" in err
        assert _sent(client, "runs.get") == []


def _recommending_handlers(node_run_id: str, recommended: dict, blocks: list[dict]) -> dict:
    frame = {**_chunk(node_run_id, "Question?", blocks), "recommended": recommended}
    return _handlers(
        **{
            "hitl.get": lambda msg: (
                frame if msg["node_run_id"] == node_run_id else _chunk(msg["node_run_id"], "Other?")
            )
        }
    )


class TestRunsAnswerRecommended:
    def test_choice_gate_is_accepted_with_the_recommended_value(self) -> None:
        client = FakeServerClient(
            _recommending_handlers(
                _CHOICE_NODE_RUN, {"value": "blue", "reason": "r"}, [_CHOICE_BLOCK]
            )
        )

        code, out, _err = _invoke(["runs", "answer", _RUN_ID, "pick", "--recommended"], client)

        assert code == EXIT_OK
        assert len(_sent(client, "hitl.respond.accept")) == 1
        assert _sent(client, "hitl.respond.accept")[0]["selected_choice"] == "blue"
        assert _sent(client, "hitl.respond.message") == []
        assert "blue" in out

    def test_dialogue_gate_gets_the_value_verbatim_then_the_accept(self) -> None:
        value = "line one\nline two\n" + "x" * 5000
        client = FakeServerClient(_recommending_handlers(_DIALOGUE_NODE_RUN, {"value": value}, []))

        code, out, _err = _invoke(["runs", "answer", _RUN_ID, "ask", "--recommended"], client)

        assert code == EXIT_OK
        assert _sent(client, "hitl.respond.message")[0]["response"] == value
        accept = _sent(client, "hitl.respond.accept")[0]
        assert "selected_choice" not in accept
        assert "line one" in out
        types = [r["type"] for r in client.sent_requests]
        assert types.index("hitl.respond.message") < types.index("hitl.respond.accept")

    def test_gate_without_recommended_is_refused_and_nothing_is_sent(self) -> None:
        client = FakeServerClient(_handlers())

        code, _out, err = _invoke(["runs", "answer", _RUN_ID, "pick", "--recommended"], client)

        assert code == EXIT_INPUT
        assert "error[no_recommended_default]" in err
        assert _sent(client, "hitl.respond.accept") == []
        assert _sent(client, "hitl.respond.message") == []

    def test_review_gate_is_refused_as_the_wrong_kind(self) -> None:
        client = FakeServerClient(_handlers())

        code, _out, err = _invoke(["runs", "answer", _RUN_ID, "gate", "--recommended"], client)

        assert code == EXIT_INPUT
        assert "error[wrong_gate_kind]" in err
        assert _sent(client, "hitl.respond.accept") == []

    def test_combined_with_choice_or_message_is_a_usage_error(self) -> None:
        for extra in (["--choice", "red"], ["--message", "hi"]):
            client = FakeServerClient(_handlers())
            try:
                _invoke(["runs", "answer", _RUN_ID, "pick", "--recommended", *extra], client)
            except SystemExit as exc:
                assert exc.code == 2
            else:
                raise AssertionError("expected an argparse usage error")
            assert client.sent_requests == []


class TestRunsReviewVerb:
    def test_approve_sends_an_approved_decision(self) -> None:
        client = FakeServerClient(_handlers())

        code, out, _err = _invoke(["runs", "review", _RUN_ID, "gate", "--approve"], client)

        assert code == EXIT_OK
        assert "the run resumes" in out
        decision = _sent(client, "hitl.review.decide")[0]
        assert decision["decision"] == "approved"
        assert decision["node_run_id"] == _REVIEW_NODE_RUN
        assert "feedback" not in decision

    def test_reject_sends_the_feedback(self) -> None:
        client = FakeServerClient(_handlers())

        code, _out, _err = _invoke(
            ["runs", "review", _RUN_ID, "gate", "--reject", "--feedback", "tighten it"], client
        )

        assert code == EXIT_OK
        decision = _sent(client, "hitl.review.decide")[0]
        assert decision["decision"] == "rejected"
        assert decision["feedback"] == "tighten it"

    def test_reject_without_feedback_is_refused_before_any_request(self) -> None:
        client = FakeServerClient(_handlers())

        code, _out, err = _invoke(["runs", "review", _RUN_ID, "gate", "--reject"], client)

        assert code == EXIT_INPUT
        assert "error[missing_field]" in err
        assert _sent(client, "hitl.review.decide") == []

    def test_a_non_review_gate_reports_the_servers_code(self) -> None:
        client = FakeServerClient(
            _handlers(
                **{
                    "hitl.review.decide": lambda _msg: _error(
                        "not_a_review_item", "only applies to a review-node HITL item"
                    )
                }
            )
        )

        code, _out, err = _invoke(["runs", "review", _RUN_ID, "ask", "--approve"], client)

        assert code == EXIT_INPUT
        assert "error[not_a_review_item]" in err

    def test_a_resolved_review_reports_already_resolved(self) -> None:
        client = FakeServerClient(
            _handlers(
                **{
                    "hitl.review.decide": lambda _msg: _error(
                        "already_resolved", "HITL item has already been resolved"
                    )
                }
            )
        )

        code, _out, err = _invoke(["runs", "review", _RUN_ID, "gate", "--approve"], client)

        assert code == EXIT_INPUT
        assert "error[already_resolved]" in err


class TestRunsCancelVerb:
    def test_cancels_a_running_run(self) -> None:
        client = FakeServerClient(_handlers())

        code, out, _err = _invoke(["runs", "cancel", _RUN_ID], client)

        assert code == EXIT_OK
        assert f"run {_RUN_ID} cancelled" in out
        assert _sent(client, "runs.cancel")[0]["project_id"] == _PROJECT_ID

    def test_an_already_terminal_run_exits_zero_without_changing_anything(self) -> None:
        client = FakeServerClient(
            _handlers(
                **{
                    "runs.cancel": lambda msg: {
                        "type": "runs.cancel_ok",
                        "run_id": msg["run_id"],
                        "status": "completed",
                    }
                }
            )
        )

        code, out, _err = _invoke(["runs", "cancel", _RUN_ID], client)

        assert code == EXIT_OK
        assert "already completed" in out
        assert "nothing changed" in out

    def test_an_unknown_run_exits_non_zero_with_the_servers_code(self) -> None:
        client = FakeServerClient(
            _handlers(**{"runs.cancel": lambda _msg: _error("not_found", "Run not found")})
        )

        code, _out, err = _invoke(["runs", "cancel", _RUN_ID], client)

        assert code == EXIT_INPUT
        assert "error[not_found]" in err


class TestRunsOutputVerb:
    def test_prints_the_final_output_as_text(self) -> None:
        client = FakeServerClient(_handlers(_run("completed", "all done")))

        code, out, _err = _invoke(["runs", "output", _RUN_ID], client)

        assert code == EXIT_OK
        assert out.strip() == "all done"

    def test_a_result_with_one_named_text_prints_as_that_text(self) -> None:
        result = json.dumps({"report": "# Report\n\nStart the pipeline with: ai changelog"})
        client = FakeServerClient(_handlers(_run("completed", result)))

        _code, out, _err = _invoke(["runs", "output", _RUN_ID], client)

        assert out == "# Report\n\nStart the pipeline with: ai changelog\n"

    @pytest.mark.parametrize("result", ['{"count": 2}', '{"a": "x", "b": "y"}', '["x"]'])
    def test_any_other_result_prints_as_it_is(self, result: str) -> None:
        client = FakeServerClient(_handlers(_run("completed", result)))

        _code, out, _err = _invoke(["runs", "output", _RUN_ID], client)

        assert out == f"{result}\n"

    def test_prints_the_final_output_as_json(self) -> None:
        client = FakeServerClient(_handlers(_run("completed", "all done")))

        code, out, _err = _invoke(["runs", "output", _RUN_ID, "--json"], client)

        assert code == EXIT_OK
        assert json.loads(out) == {"run_id": _RUN_ID, "status": "completed", "result": "all done"}

    def test_a_run_that_has_not_finished_exits_non_zero_naming_its_state(self) -> None:
        client = FakeServerClient(_handlers(_run("running")))

        code, out, err = _invoke(["runs", "output", _RUN_ID], client)

        assert code == EXIT_RUNTIME
        assert out == ""
        assert "error[not_finished]" in err
        assert "running" in err

    def test_a_finished_run_without_a_result_prints_nothing_and_exits_zero(self) -> None:
        client = FakeServerClient(_handlers(_run("completed", None)))

        code, out, _err = _invoke(["runs", "output", _RUN_ID], client)

        assert code == EXIT_OK
        assert out == ""


class TestRunReadTimeout:
    """A request that reads a run waits longer than any other request (REQ-CLI-042)."""

    @pytest.mark.parametrize(
        ("argv", "read_type", "reply"),
        [
            (["status", _RUN_ID], "runs.get", {"type": "run", "run": _run()}),
            (["audit", _RUN_ID], "runs.get", {"type": "run", "run": _run()}),
            (["output", _RUN_ID], "runs.get", {"type": "run", "run": _run("completed")}),
            (["dag", _RUN_ID], "runs.dag", {"type": "run_dag", "dag": {"nodes": []}}),
            (["repair", _RUN_ID, "ask"], "runs.dag", {"type": "run_dag", "dag": {"nodes": []}}),
            (["usage", _RUN_ID], "runs.usage", {"type": "run_usage", "invocations": []}),
            (
                ["interactions", _RUN_ID, "ask"],
                "runs.interactions",
                {"type": "run_interactions", "turns": []},
            ),
            (["incidents", _RUN_ID], "incidents.list", {"type": "incidents_list", "incidents": []}),
            (["list"], "runs.list", {"type": "runs_list", "runs": []}),
        ],
    )
    def test_the_run_read_waits_60_seconds_and_other_requests_5(
        self, argv: list[str], read_type: str, reply: dict
    ) -> None:
        client = FakeServerClient(_handlers(**{read_type: lambda _msg: reply}))

        _invoke(["runs", *argv], client)

        assert dict(client.request_timeouts) == {"list_projects": 5.0, read_type: 60.0}
