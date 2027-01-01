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

"""Entry-plan flags of `artalized runs continue` and `artalized run` (REQ-PIPELINE-136 AC-010)."""

import json
from pathlib import Path

import pytest

from artalized_cli.commands import EXIT_INPUT, EXIT_OK
from artalized_cli.project_config import ProjectConfig
from tests.fakes import FakeServerClient
from tests.test_subcommand_run import (
    _WORKSPACE,
    _pipeline_entry,
    _run,
    _subscription_handlers,
    _terminal_event,
)
from tests.test_subcommand_runs_continue import _PROJECT_ID, _handlers, _invoke, _sent, _terminal

_PLAN = {
    "entry_nodes": ["second"],
    "assumed": {
        "first": {
            "outputs": {"output": "from-probe"},
            "evidence": [{"kind": "file", "locator": "a.md", "note": "n", "verified": True}],
            "origin": "probe",
        }
    },
    "origin": "probe",
}


def _server_info(_message: dict) -> dict:
    return {"type": "server.info", "state_probe_timeout_seconds": 120}


class TestContinueFlags:
    def test_from_assume_output_and_from_state_build_the_request(self) -> None:
        client = FakeServerClient(
            _handlers(**{"server.info": _server_info}), pushed_events=[_terminal()]
        )

        code, out, err = _invoke(
            [
                "runs",
                "continue",
                "run-77",
                "--from",
                "second",
                "--assume-output",
                "first.output=a=b",
                "--from-state",
            ],
            client,
        )

        assert code == EXIT_OK, err
        request = _sent(client, "runs.continue")[0]
        assert request["entry_plan"] == {
            "entry_nodes": ["second"],
            "assumed": {"first": {"outputs": {"output": "a=b"}}},
        }
        assert request["from_state"] is True

    def test_a_plan_file_is_sent_and_the_answer_names_origin_and_evidence(
        self, tmp_path: Path
    ) -> None:
        plan_file = tmp_path / "plan.json"
        plan_file.write_text(json.dumps({"entry_nodes": ["second"], "assumed": {}}))
        answer = {"entry_plan": _PLAN, "dry_run": True}
        client = FakeServerClient(
            _handlers(
                **{
                    "server.info": _server_info,
                    "runs.continue": lambda msg: {
                        "type": "runs.continue_ok",
                        "source_run_id": msg["run_id"],
                        "continuation_run_id": None,
                        "plan": [],
                        "workspace_differences": [],
                        "reused_existing": False,
                        **answer,
                    },
                }
            )
        )

        code, out, err = _invoke(
            ["runs", "continue", "run-77", "--entry-plan", str(plan_file), "--dry-run"], client
        )

        assert code == EXIT_OK, err
        assert "assumed first (origin probe)" in out
        assert "evidence file: a.md (verified)" in out

    def test_the_typed_form_supplies_booleans_numbers_and_lists(self) -> None:
        client = FakeServerClient(
            _handlers(**{"server.info": _server_info}), pushed_events=[_terminal()]
        )

        code, _out, err = _invoke(
            [
                "runs",
                "continue",
                "run-77",
                "--from",
                "second",
                "--assume-output",
                "first.proceed:=true",
                "--assume-output",
                "first.count:=3",
                "--assume-output",
                'first.names:=["a"]',
                "--assume-output",
                "first.label=true",
            ],
            client,
        )

        assert code == EXIT_OK, err
        outputs = _sent(client, "runs.continue")[0]["entry_plan"]["assumed"]["first"]["outputs"]
        assert outputs == {"proceed": True, "count": 3, "names": ["a"], "label": "true"}

    def test_a_typed_value_that_is_not_json_is_a_usage_error_and_sends_nothing(self) -> None:
        client = FakeServerClient(_handlers())

        code, _out, err = _invoke(
            ["runs", "continue", "run-77", "--assume-output", "first.proceed:=yes"], client
        )

        assert code == EXIT_INPUT
        assert "not JSON" in err
        assert _sent(client, "runs.continue") == []

    def test_a_malformed_assume_output_is_a_usage_error_and_sends_nothing(self) -> None:
        client = FakeServerClient(_handlers())

        code, _out, err = _invoke(
            ["runs", "continue", "run-77", "--assume-output", "no-equals"], client
        )

        assert code == EXIT_INPUT
        assert "NODE.KEY=VALUE" in err
        assert _sent(client, "runs.continue") == []

    def test_a_contradiction_refusal_lists_the_nodes_and_exits_with_the_input_code(self) -> None:
        refusal = {
            "type": "error",
            "code": "state_contradiction",
            "message": "the artifacts contradict each other",
            "nodes": ["first", "second"],
            "contradictions": [{"statement": "a reads from b"}],
        }
        client = FakeServerClient(
            _handlers(**{"server.info": _server_info, "runs.continue": lambda _m: refusal})
        )

        code, _out, err = _invoke(["runs", "continue", "run-77", "--from-state"], client)

        assert code == EXIT_INPUT
        assert "error[state_contradiction]" in err
        assert "first, second" in err


def _run_client(replies: dict) -> FakeServerClient:
    handlers = {
        "list_pipelines": lambda _msg: {
            "type": "pipelines_list",
            "pipelines": [_pipeline_entry("acme-implement", "pid-1")],
        },
        "list_projects": lambda _msg: {
            "type": "projects_list",
            "projects": [
                {"id": _PROJECT_ID, "name": "project", "workspace_path": str(_WORKSPACE.resolve())}
            ],
        },
        "server.info": _server_info,
        **replies,
        **_subscription_handlers(),
    }
    return FakeServerClient(handlers, pushed_events=[_terminal_event("run-1", "completed")])


def _execute(client: FakeServerClient, *flags: str) -> tuple[int, str, str]:
    return _run(["run", "acme-implement", *flags], client, ProjectConfig(aliases={}))


class TestRunFlags:
    def test_enter_sends_runs_enter_with_the_plan_and_the_project(self) -> None:
        client = _run_client(
            {
                "runs.enter": lambda _m: {
                    "type": "runs.enter_ok",
                    "pipeline_id": "pid-1",
                    "run_id": "run-1",
                    "dry_run": False,
                    "entry_plan": _PLAN,
                }
            }
        )

        code, out, err = _execute(client, "--from", "second", "--assume-output", "first.output=x")

        assert code == EXIT_OK, err
        sent = [r for r in client.sent_requests if r["type"] == "runs.enter"][0]
        assert sent["pipeline_id"] == "pid-1" and sent["project_id"] == _PROJECT_ID
        assert sent["entry_plan"]["assumed"] == {"first": {"outputs": {"output": "x"}}}
        assert "assumed first (origin probe)" in out

    def test_a_dry_run_prints_the_plan_and_attaches_to_nothing(self) -> None:
        client = _run_client(
            {
                "runs.enter": lambda _m: {
                    "type": "runs.enter_ok",
                    "pipeline_id": "pid-1",
                    "run_id": None,
                    "dry_run": True,
                    "entry_plan": _PLAN,
                }
            }
        )

        code, out, _err = _execute(client, "--enter", "--dry-run")

        assert code == EXIT_OK
        assert "dry run: no run created" in out

    def test_a_probe_limit_above_the_trigger_wait_extends_the_trigger_timeout(self) -> None:
        client = _run_client(
            {
                "server.info": lambda _m: {
                    "type": "server.info",
                    "state_probe_timeout_seconds": 600,
                },
                "trigger_pipeline": lambda msg: {
                    "type": "pipeline_triggered",
                    "pipeline_id": msg["pipeline_id"],
                    "run_id": "run-1",
                },
            }
        )

        code, _out, err = _execute(client, "--fresh")

        assert code == EXIT_OK, err
        assert ("trigger_pipeline", 630.0) in client.request_timeouts

    def test_fresh_travels_on_the_trigger(self) -> None:
        client = _run_client(
            {
                "trigger_pipeline": lambda msg: {
                    "type": "pipeline_triggered",
                    "pipeline_id": msg["pipeline_id"],
                    "run_id": "run-1",
                }
            }
        )

        code, _out, err = _execute(client, "--fresh")

        assert code == EXIT_OK, err
        assert [r for r in client.sent_requests if r["type"] == "trigger_pipeline"][0]["fresh"]

    def test_work_exists_prints_the_result_and_both_commands_and_exits_non_zero(self) -> None:
        client = _run_client(
            {
                "trigger_pipeline": lambda _m: {
                    "type": "error",
                    "code": "work_exists",
                    "message": "the state probe reports work that exists already",
                    "probe_result": {"nodes": {"first": {"state": "done"}}},
                }
            }
        )

        code, _out, err = _execute(client)

        assert code == EXIT_INPUT
        assert "first: done" in err
        assert "artalized run acme-implement --enter" in err
        assert "artalized run acme-implement --fresh" in err

    @pytest.mark.parametrize("flags", [("--fresh", "--enter"), ("--fresh", "--from", "second")])
    def test_fresh_with_enter_is_a_usage_error(self, flags: tuple[str, ...]) -> None:
        client = _run_client({})

        code, _out, err = _execute(client, *flags)

        assert code == EXIT_INPUT
        assert "--fresh" in err

    def test_dry_run_alone_implies_enter(self) -> None:
        client = _run_client(
            {
                "runs.enter": lambda _m: {
                    "type": "runs.enter_ok",
                    "pipeline_id": "pid-1",
                    "run_id": None,
                    "dry_run": True,
                    "entry_plan": _PLAN,
                }
            }
        )

        code, out, err = _execute(client, "--dry-run")

        assert code == EXIT_OK, err
        sent = [r for r in client.sent_requests if r["type"] == "runs.enter"][0]
        assert sent["dry_run"] is True
        assert "dry run: no run created" in out
