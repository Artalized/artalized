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

"""End-to-end coverage for the ``artalized runs`` re-attach surface.

Asserts that ``runs attach`` reproduces attached-mode output and exit codes on a
run started elsewhere, that ``--quiet`` suppresses per-node progress while still
blocking, that a pending human-input turn stays answerable through a re-attached
terminal (so detaching never strands a run), and that ``runs status`` returns
immediately with the run's current state.
"""

import argparse
import io
import json
from collections.abc import Callable
from pathlib import Path

from artalized_cli.app import build_arg_parser
from artalized_cli.client import NotConnectedError
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_OTHER_SERVER, EXIT_RUNTIME
from artalized_cli.commands import runs as runs_command
from artalized_cli.config import Config
from tests.fakes import (
    DisconnectedRunClient,
    FakeServerClient,
    RequestFailingClient,
    SilentRunClient,
    UnsubscribeFailingClient,
)

_WORKSPACE = Path("/workspace/project")
_PROJECT_ID = "proj-1"
_RUN_ID = "run-77"


def _parse_argv(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


def _factory_for(client: FakeServerClient) -> Callable[[Config], FakeServerClient]:
    def _factory(_config: Config) -> FakeServerClient:
        return client

    return _factory


def _projects_handler() -> dict:
    return {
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
    }


def _subscription_handlers() -> dict:
    return {
        "runs.subscribe": lambda msg: {
            "type": "runs_subscribed",
            "scope": msg.get("scope"),
            "scope_id": msg.get("scope_id"),
        },
        "runs.unsubscribe": lambda msg: {
            "type": "runs_unsubscribed",
            "scope": msg.get("scope"),
            "scope_id": msg.get("scope_id"),
        },
        **_projects_handler(),
    }


def _terminal_event(status: str, **extra: object) -> dict:
    return {
        "type": "run_state_changed",
        "run_id": _RUN_ID,
        "status": status,
        **extra,
    }


def _node_event(node_name: str, status: str) -> dict:
    return {
        "type": "node_run_state_changed",
        "run_id": _RUN_ID,
        "node_run_id": f"nr-{node_name}",
        "node_name": node_name,
        "status": status,
    }


def _invoke(
    argv: list[str],
    client: FakeServerClient,
    *,
    stdin_reader: Callable[[], str] | None = None,
) -> tuple[int, str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    rc = runs_command.run(
        _parse_argv(argv),
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=_factory_for(client),
        workspace_root=_WORKSPACE,
        stdout=stdout,
        stderr=stderr,
        stdin_reader=stdin_reader,
        signal_installer=lambda _event: lambda: None,
    )
    return rc, stdout.getvalue(), stderr.getvalue()


class TestRunsAttach:
    def test_blocks_to_terminal_state_and_exits_zero_on_completion(self) -> None:
        client = FakeServerClient(
            _subscription_handlers(),
            pushed_events=[
                _node_event("build", "running"),
                _terminal_event("completed"),
            ],
        )

        rc, out, _err = _invoke(["runs", "attach", _RUN_ID], client)

        assert rc == EXIT_OK
        assert f"run {_RUN_ID} completed" in out
        # Same run-scope subscription attached mode uses: that is the tier that
        # both replays current state and pushes node progress.
        subscribe = [r for r in client.sent_requests if r["type"] == "runs.subscribe"]
        assert subscribe == [{"type": "runs.subscribe", "scope": "run", "scope_id": _RUN_ID}]

    def test_failed_run_maps_to_the_same_non_zero_exit_as_attached_mode(self) -> None:
        client = FakeServerClient(
            _subscription_handlers(),
            pushed_events=[_terminal_event("failed", failure_reason="boom")],
        )

        rc, out, _err = _invoke(["runs", "attach", _RUN_ID], client)

        assert rc == EXIT_RUNTIME
        assert f"run {_RUN_ID} failed (boom)" in out

    def test_cancelled_run_exits_non_zero(self) -> None:
        client = FakeServerClient(
            _subscription_handlers(),
            pushed_events=[_terminal_event("cancelled")],
        )

        rc, _out, _err = _invoke(["runs", "attach", _RUN_ID], client)

        assert rc == EXIT_RUNTIME

    def test_prints_per_node_progress_by_default(self) -> None:
        client = FakeServerClient(
            _subscription_handlers(),
            pushed_events=[
                _node_event("build", "running"),
                _node_event("build", "completed"),
                _terminal_event("completed"),
            ],
        )

        _rc, out, _err = _invoke(["runs", "attach", _RUN_ID], client)

        assert "build: running" in out
        assert "build: completed" in out

    def test_quiet_suppresses_node_progress_but_still_blocks(self) -> None:
        client = FakeServerClient(
            _subscription_handlers(),
            pushed_events=[
                _node_event("build", "running"),
                _terminal_event("completed"),
            ],
        )

        rc, out, _err = _invoke(["runs", "attach", _RUN_ID, "--quiet"], client)

        # Quiet changes what is rendered, never whether the command waits: the
        # terminal line is still printed and the exit code still mapped.
        assert rc == EXIT_OK
        assert "build: running" not in out
        assert f"run {_RUN_ID} completed" in out

    def test_events_for_other_runs_are_ignored(self) -> None:
        client = FakeServerClient(
            _subscription_handlers(),
            pushed_events=[
                {
                    "type": "run_state_changed",
                    "run_id": "someone-elses-run",
                    "status": "failed",
                },
                _terminal_event("completed"),
            ],
        )

        rc, out, _err = _invoke(["runs", "attach", _RUN_ID], client)

        assert rc == EXIT_OK
        assert "someone-elses-run" not in out

    def test_subscribe_failure_exits_non_zero(self) -> None:
        script = _subscription_handlers()
        script["runs.subscribe"] = lambda _msg: {
            "type": "error",
            "message": "no such run",
        }
        client = FakeServerClient(script)

        rc, _out, err = _invoke(["runs", "attach", _RUN_ID], client)

        assert rc == EXIT_OTHER_SERVER
        assert "subscribe_failed" in err

    def test_pending_human_input_is_answerable_through_a_reattached_terminal(
        self,
    ) -> None:
        # A detached run that paused at a gate is not stranded: re-attaching
        # reaches the still-open turn, prints it, and submits the answer so the
        # run resumes to completion.
        script = _subscription_handlers()
        script["hitl.get"] = lambda _msg: {
            "type": "hitl.get_chunk",
            "run_id": _RUN_ID,
            "node_run_id": "nr-approve",
            "index": 0,
            "turn_index": 0,
            "content": "Approve the change?",
            "final": True,
        }
        script["hitl.respond.message"] = lambda _msg: {"type": "hitl.respond.message_ok"}
        script["hitl.respond.accept"] = lambda _msg: {"type": "hitl.respond.accept_ok"}
        client = FakeServerClient(
            script,
            pushed_events=[
                {
                    "type": "hitl.pending",
                    "run_id": _RUN_ID,
                    "node_run_id": "nr-approve",
                    "turn_index": 0,
                    "node_label": "approve",
                },
                _terminal_event("completed"),
            ],
        )

        rc, out, _err = _invoke(["runs", "attach", _RUN_ID], client, stdin_reader=lambda: "yes")

        assert rc == EXIT_OK
        assert "Approve the change?" in out
        answered = [r for r in client.sent_requests if r["type"] == "hitl.respond.message"]
        assert answered and answered[0]["response"] == "yes"
        # The turn was finalised, so the node resumed rather than staying open.
        assert any(r["type"] == "hitl.respond.accept" for r in client.sent_requests)
        assert f"run {_RUN_ID} completed" in out


class TestRunsStatusRequest:
    """What ``runs status`` asks the server for (REQ-CLI-042)."""

    @staticmethod
    def _sent_run_read(argv: list[str]) -> tuple[dict, str]:
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {
                    "type": "run",
                    "run": {"id": _RUN_ID, "status": "completed", "node_runs": [], "extra": "kept"},
                },
            }
        )
        _rc, out, _err = _invoke(argv, client)
        (sent,) = [r for r in client.sent_requests if r["type"] == "runs.get"]
        return sent, out

    def test_the_text_form_asks_for_the_summary(self) -> None:
        sent, _out = self._sent_run_read(["runs", "status", _RUN_ID])

        assert sent.get("view") == "summary"

    def test_json_asks_for_and_prints_the_whole_record(self) -> None:
        sent, out = self._sent_run_read(["runs", "status", _RUN_ID, "--json"])

        assert "view" not in sent
        assert json.loads(out)["extra"] == "kept"


class TestRunsAttachResilience:
    """A blocking attach reports every failure; it never emits a traceback.

    ``runs attach`` exists for runs that outlive the terminal that started them,
    which is exactly what makes the no-event ceiling and a dropped socket
    ordinary conditions rather than exotic ones.
    """

    def test_a_run_that_emits_no_event_is_reported_not_raised(self) -> None:
        client = SilentRunClient(_subscription_handlers())

        rc, _out, err = _invoke(["runs", "attach", _RUN_ID], client)

        assert rc == EXIT_RUNTIME
        assert "error[attach_timeout]" in err
        # The message must point back at the way in, since the run continues.
        assert f"artalized runs attach {_RUN_ID}" in err

    def test_a_dropped_connection_is_reported_not_raised(self) -> None:
        client = DisconnectedRunClient(_subscription_handlers())

        rc, _out, err = _invoke(["runs", "attach", _RUN_ID], client)

        assert rc == EXIT_OTHER_SERVER
        assert "error[connection_lost]" in err

    def test_a_failing_unsubscribe_cannot_mask_the_runs_outcome(self) -> None:
        client = UnsubscribeFailingClient(
            _subscription_handlers(),
            pushed_events=[_terminal_event("completed")],
        )

        rc, out, err = _invoke(["runs", "attach", _RUN_ID], client)

        # The run completed; a teardown failure is not the run's outcome.
        assert rc == EXIT_OK
        assert f"run {_RUN_ID} completed" in out
        assert err == ""
        assert any(r["type"] == "runs.unsubscribe" for r in client.sent_requests)

    def test_a_failing_unsubscribe_cannot_mask_a_failed_run_either(self) -> None:
        client = UnsubscribeFailingClient(
            _subscription_handlers(),
            pushed_events=[_terminal_event("failed", failure_reason="boom")],
        )

        rc, out, _err = _invoke(["runs", "attach", _RUN_ID], client)

        assert rc == EXIT_RUNTIME
        assert f"run {_RUN_ID} failed (boom)" in out


class TestRunsStatus:
    def test_prints_current_state_without_blocking(self) -> None:
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {
                    "type": "run",
                    "run": {"id": _RUN_ID, "status": "running", "node_runs": []},
                },
            }
        )

        rc, out, _err = _invoke(["runs", "status", _RUN_ID], client)

        assert rc == EXIT_OK
        assert f"run {_RUN_ID} running" in out
        # No subscription: the query returns immediately.
        assert not any(r["type"] == "runs.subscribe" for r in client.sent_requests)

    def test_prints_the_binding_profile_the_run_resolved(self) -> None:
        # REQ-BUG-030 AC-004 (D-9): the profile a run executes on is visible.
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {
                    "type": "run",
                    "run": {
                        "id": _RUN_ID,
                        "status": "running",
                        "binding_profile": "mock",
                        "node_runs": [],
                    },
                },
            }
        )

        rc, out, _err = _invoke(["runs", "status", _RUN_ID], client)

        assert rc == EXIT_OK
        assert "profile: mock" in out

    def test_a_run_row_without_a_profile_prints_no_profile_line(self) -> None:
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {
                    "type": "run",
                    "run": {"id": _RUN_ID, "status": "running", "node_runs": []},
                },
            }
        )

        _rc, out, _err = _invoke(["runs", "status", _RUN_ID], client)

        assert "profile:" not in out

    def test_json_relays_the_binding_profile(self) -> None:
        run_payload = {
            "id": _RUN_ID,
            "status": "running",
            "binding_profile": "default",
            "node_runs": [],
        }
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {"type": "run", "run": run_payload},
            }
        )

        _rc, out, _err = _invoke(["runs", "status", _RUN_ID, "--json"], client)

        assert json.loads(out)["binding_profile"] == "default"

    def test_status_is_project_scoped(self) -> None:
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {
                    "type": "run",
                    "run": {"id": _RUN_ID, "status": "running", "node_runs": []},
                },
            }
        )

        _rc, _out, _err = _invoke(["runs", "status", _RUN_ID], client)

        get_request = [r for r in client.sent_requests if r["type"] == "runs.get"][0]
        assert get_request["project_id"] == _PROJECT_ID
        assert get_request["run_id"] == _RUN_ID

    def test_prints_node_states(self) -> None:
        # `runs.get` carries the server-resolved `node_name` (the same field the
        # `node_run_state_changed` frames `runs attach` consumes carry), so the
        # two halves of this verb describe one run with one set of labels.
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {
                    "type": "run",
                    "run": {
                        "id": _RUN_ID,
                        "status": "running",
                        "node_runs": [
                            {
                                "node_id": "build_artifacts",
                                "short_id": "build_artifacts",
                                "node_name": "Building the artifacts",
                                "status": "completed",
                            },
                            {
                                "node_id": "deploy_artifacts",
                                "short_id": "deploy_artifacts",
                                "node_name": "Deploying the artifacts",
                                "status": "running",
                            },
                        ],
                    },
                },
            }
        )

        _rc, out, _err = _invoke(["runs", "status", _RUN_ID], client)

        assert "Building the artifacts: completed" in out
        assert "Deploying the artifacts: running" in out
        # The display label supersedes the raw id, never sits beside it.
        assert "build_artifacts" not in out

    def test_a_fan_out_interior_node_is_listed_per_item_with_its_item_key(self) -> None:
        # REQ-BUG-021 AC-002: one row per item, labelled with node name and item key.
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {
                    "type": "run",
                    "run": {
                        "id": _RUN_ID,
                        "status": "completed",
                        "node_runs": [
                            {
                                "node_id": "by_language.branches.0.nodes.check",
                                "short_id": "check",
                                "node_name": "Check",
                                "item_key": "by_language/0",
                                "status": "completed",
                            },
                            {
                                "node_id": "by_language.branches.1.nodes.check",
                                "short_id": "check",
                                "node_name": "Check",
                                "item_key": "by_language/1",
                                "status": "skipped",
                            },
                            {"node_id": "begin", "node_name": "begin", "status": "completed"},
                        ],
                    },
                },
            }
        )

        _rc, out, _err = _invoke(["runs", "status", _RUN_ID], client)

        assert "Check [by_language/0]: completed" in out
        assert "Check [by_language/1]: skipped" in out
        assert "begin: completed" in out

    def test_a_failed_node_prints_its_failure_class_beneath_it(self) -> None:
        diagnostic = json.dumps(
            {
                "failure_class": "git_remote_unavailable",
                "configuration_finding_detail": "a git remote is unreachable",
            }
        )
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {
                    "type": "run",
                    "run": {
                        "id": _RUN_ID,
                        "status": "failed",
                        "node_runs": [
                            {
                                "node_id": "push",
                                "node_name": "push",
                                "status": "failed",
                                "failure_diagnostic": diagnostic,
                            },
                            {"node_id": "ok", "node_name": "ok", "status": "completed"},
                        ],
                    },
                },
            }
        )

        _rc, out, _err = _invoke(["runs", "status", _RUN_ID], client)

        assert "  push: failed\n    failure_class: git_remote_unavailable -- a git remote" in out
        assert out.count("failure_class") == 1

    def test_an_unnamed_node_falls_back_to_its_id(self) -> None:
        # A node with no `name:` resolves to its own short id server-side, so
        # the rendering degrades to the id rather than to an empty label.
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {
                    "type": "run",
                    "run": {
                        "id": _RUN_ID,
                        "status": "running",
                        "node_runs": [
                            {
                                "node_id": "build_artifacts",
                                "short_id": "build_artifacts",
                                "node_name": "build_artifacts",
                                "status": "running",
                            },
                        ],
                    },
                },
            }
        )

        _rc, out, _err = _invoke(["runs", "status", _RUN_ID], client)

        assert "build_artifacts: running" in out

    def test_failed_run_still_exits_zero(self) -> None:
        # The question "where is the run" was answered successfully; the run's
        # own outcome is the answer, not this command's exit code.
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {
                    "type": "run",
                    "run": {
                        "id": _RUN_ID,
                        "status": "failed",
                        "failure_reason": "boom",
                        "node_runs": [],
                    },
                },
            }
        )

        rc, out, _err = _invoke(["runs", "status", _RUN_ID], client)

        assert rc == EXIT_OK
        assert "failed (boom)" in out

    def test_incomplete_run_reports_its_node_and_reason(self) -> None:
        # REQ-PIPELINE-112: a run that ended `incomplete` is a distinct terminal
        # state, so `runs status` prints it with the deciding node and reason
        # rather than reading as completed or failed.
        reason = "phase_7_definition_of_done: open-feedback: 2 open findings remain"
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {
                    "type": "run",
                    "run": {
                        "id": _RUN_ID,
                        "status": "incomplete",
                        "failure_reason": reason,
                        "failure_kind": "verdict_failed",
                        "node_runs": [],
                    },
                },
            }
        )

        rc, out, _err = _invoke(["runs", "status", _RUN_ID], client)

        assert rc == EXIT_OK
        assert f"run {_RUN_ID} incomplete ({reason})" in out

    def test_a_run_a_node_ended_reports_the_message_the_node_declared(self) -> None:
        # REQ-PIPELINE-126 AC-004: the run record carries the status and message a
        # node ended the run with, and `runs status` shows the message -- also for a
        # run that completed, which has no failure reason to show.
        message = "No open requirements -- nothing to plan."
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {
                    "type": "run",
                    "run": {
                        "id": _RUN_ID,
                        "status": "completed",
                        "end_status": "completed",
                        "end_message": message,
                        "node_runs": [],
                    },
                },
            }
        )

        rc, out, _err = _invoke(["runs", "status", _RUN_ID], client)

        assert rc == EXIT_OK
        assert f"run {_RUN_ID} completed ({message})" in out

    def test_incomplete_run_json_carries_state_and_reason(self) -> None:
        run_payload = {
            "id": _RUN_ID,
            "status": "incomplete",
            "failure_reason": "gate: open-feedback",
            "failure_kind": "verdict_failed",
            "node_runs": [],
        }
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {"type": "run", "run": run_payload},
            }
        )

        _rc, out, _err = _invoke(["runs", "status", _RUN_ID, "--json"], client)

        parsed = json.loads(out)
        assert parsed["status"] == "incomplete"
        assert parsed["failure_reason"] == "gate: open-feedback"

    def test_json_output_is_machine_readable(self) -> None:
        run_payload = {"id": _RUN_ID, "status": "completed", "node_runs": []}
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {"type": "run", "run": run_payload},
            }
        )

        rc, out, _err = _invoke(["runs", "status", _RUN_ID, "--json"], client)

        assert rc == EXIT_OK
        # The record is verbatim; `gates` is the one key added beside it
        # (REQ-CLI-031), empty here because no node is waiting.
        assert json.loads(out) == {**run_payload, "gates": []}

    def test_unknown_run_exits_non_zero(self) -> None:
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.get": lambda _msg: {
                    "type": "error",
                    "code": "not_found",
                    "message": "Run not found: 'run-77'",
                },
            }
        )

        rc, _out, err = _invoke(["runs", "status", _RUN_ID], client)

        assert rc == EXIT_INPUT
        assert "not_found" in err

    def test_unregistered_workspace_fails_before_querying(self) -> None:
        client = FakeServerClient(
            {
                "list_projects": lambda _msg: {
                    "type": "projects_list",
                    "projects": [],
                },
            }
        )

        rc, _out, err = _invoke(["runs", "status", _RUN_ID], client)

        assert rc == EXIT_INPUT
        assert "no_project" in err
        assert not any(r["type"] == "runs.get" for r in client.sent_requests)


class TestRunsRoundTripFailures:
    """No round-trip the verb makes can exit by traceback.

    A request fails in two ways that produce no ``error`` response for a handler
    to branch on: the socket dropped since ``connect()`` succeeded, and the
    server never answers. Both are raised, not returned, so every round-trip the
    verb makes -- the subscribe that opens an attach, the ``runs.get`` behind
    ``status``, and the project-scope resolution both actions share -- has to be
    covered by a guard, not just the ones inside the attach loop. The contract
    both actions owe the caller is a structured ``error[...]`` line plus a
    documented exit code (AC-003/AC-007).
    """

    def test_attach_reports_a_dropped_subscribe(self) -> None:
        client = RequestFailingClient(
            _subscription_handlers(),
            failing_type="runs.subscribe",
            error=NotConnectedError("Client is not connected"),
        )

        rc, _out, err = _invoke(["runs", "attach", _RUN_ID], client)

        assert rc == EXIT_OTHER_SERVER
        assert "error[connection_lost]" in err

    def test_attach_reports_an_unanswered_subscribe(self) -> None:
        client = RequestFailingClient(
            _subscription_handlers(),
            failing_type="runs.subscribe",
            error=TimeoutError("Timed out waiting for runs_subscribed"),
        )

        rc, _out, err = _invoke(["runs", "attach", _RUN_ID], client)

        assert rc == EXIT_OTHER_SERVER
        assert "error[server_timeout]" in err

    def test_status_reports_a_dropped_run_query(self) -> None:
        client = RequestFailingClient(
            _projects_handler(),
            failing_type="runs.get",
            error=NotConnectedError("Client is not connected"),
        )

        rc, _out, err = _invoke(["runs", "status", _RUN_ID], client)

        assert rc == EXIT_OTHER_SERVER
        assert "error[connection_lost]" in err

    def test_status_reports_an_unanswered_run_query(self) -> None:
        client = RequestFailingClient(
            _projects_handler(),
            failing_type="runs.get",
            error=TimeoutError("Timed out waiting for run"),
        )

        rc, _out, err = _invoke(["runs", "status", _RUN_ID], client)

        assert rc == EXIT_OTHER_SERVER
        assert "error[server_timeout]" in err

    def test_a_dropped_project_resolution_is_reported_not_raised(self) -> None:
        # The project-scope resolution runs before either action dispatches, so
        # it is the one round-trip neither action's own guards can cover.
        client = RequestFailingClient(
            _subscription_handlers(),
            failing_type="list_projects",
            error=NotConnectedError("Client is not connected"),
        )

        rc, _out, err = _invoke(["runs", "status", _RUN_ID], client)

        assert rc == EXIT_OTHER_SERVER
        assert "error[connection_lost]" in err


_USAGE_MESSAGE = {
    "type": "run_usage",
    "run_id": _RUN_ID,
    "invocations": [
        {
            "node_id": "plan",
            "attempt": 1,
            "served_model": "claude-sonnet-5",
            "input_tokens": 10,
            "output_tokens": 200,
            "cache_write_tokens": 9000,
            "cache_read_tokens": 0,
            "cache_status": "cold_start_expected",
        },
        {
            "node_id": "review",
            "attempt": 1,
            "served_model": "claude-haiku-5",
            "input_tokens": 4,
            "output_tokens": 80,
            "cache_write_tokens": 100,
            "cache_read_tokens": 0,
            "cache_status": "miss",
        },
    ],
}

_INTERACTIONS_MESSAGE = {
    "type": "run_interactions",
    "run_id": _RUN_ID,
    "node_id": "plan",
    "attempt": 1,
    "turns": [
        {
            "turn_index": 0,
            "turn_kind": "human_prompt",
            "prompt_source": "node_prompt",
            "tool_name": None,
            "cache_read_tokens": 0,
            "cache_write_tokens": 9000,
            "input_tokens": 10,
            "output_tokens": 50,
        },
        {
            "turn_index": 1,
            "turn_kind": "tool_round_trip",
            "prompt_source": None,
            "tool_name": "mcp__ws__read_file",
            "cache_read_tokens": 9000,
            "cache_write_tokens": 0,
            "input_tokens": 2,
            "output_tokens": 150,
        },
    ],
}


class TestRunsUsage:
    def test_json_is_the_server_message_verbatim(self) -> None:
        client = FakeServerClient({**_projects_handler(), "runs.usage": lambda _m: _USAGE_MESSAGE})

        rc, out, _err = _invoke(["runs", "usage", _RUN_ID, "--json"], client)

        assert rc == EXIT_OK
        assert json.loads(out) == _USAGE_MESSAGE

    def test_filters_are_forwarded_unchanged(self) -> None:
        client = FakeServerClient({**_projects_handler(), "runs.usage": lambda _m: _USAGE_MESSAGE})

        _invoke(
            ["runs", "usage", _RUN_ID, "--node", "plan", "--node", "review", "--model", "m1"],
            client,
        )

        request = [r for r in client.sent_requests if r["type"] == "runs.usage"][0]
        assert request == {
            "type": "runs.usage",
            "run_id": _RUN_ID,
            "project_id": _PROJECT_ID,
            "node_ids": ["plan", "review"],
            "models": ["m1"],
        }

    def test_default_output_is_a_table_with_cache_status(self) -> None:
        client = FakeServerClient({**_projects_handler(), "runs.usage": lambda _m: _USAGE_MESSAGE})

        rc, out, _err = _invoke(["runs", "usage", _RUN_ID], client)

        assert rc == EXIT_OK
        assert "cold_start_expected" in out and "miss" in out
        assert "claude-haiku-5" in out
        assert "$" not in out

    def test_table_shows_the_fan_out_item_key_of_each_invocation(self) -> None:
        # REQ-BUG-021 AC-003: cost per item reads straight from the table.
        message = {
            "type": "run_usage",
            "run_id": _RUN_ID,
            "invocations": [
                {**_USAGE_MESSAGE["invocations"][0], "node_id": "write", "item_key": "regions/0"},
                {**_USAGE_MESSAGE["invocations"][1], "node_id": "write", "item_key": "regions/1"},
                {**_USAGE_MESSAGE["invocations"][1], "node_id": "plan", "item_key": None},
            ],
        }
        client = FakeServerClient({**_projects_handler(), "runs.usage": lambda _m: message})

        rc, out, _err = _invoke(["runs", "usage", _RUN_ID], client)

        assert rc == EXIT_OK
        lines = out.splitlines()
        assert lines[0].split()[:2] == ["node", "item"]
        assert lines[1].split()[:2] == ["write", "regions/0"]
        assert lines[2].split()[:2] == ["write", "regions/1"]
        assert lines[3].split()[:2] == ["plan", "-"]

    def test_json_carries_the_item_key_verbatim(self) -> None:
        message = {
            "type": "run_usage",
            "run_id": _RUN_ID,
            "invocations": [
                {**_USAGE_MESSAGE["invocations"][0], "node_id": "write", "item_key": "regions/2"}
            ],
        }
        client = FakeServerClient({**_projects_handler(), "runs.usage": lambda _m: message})

        _rc, out, _err = _invoke(["runs", "usage", _RUN_ID, "--json"], client)

        assert json.loads(out)["invocations"][0]["item_key"] == "regions/2"

    def test_unknown_run_exits_with_input_error(self) -> None:
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.usage": lambda _m: {"type": "error", "code": "not_found", "message": "gone"},
            }
        )

        rc, _out, err = _invoke(["runs", "usage", _RUN_ID], client)

        assert rc == EXIT_INPUT
        assert "error[not_found]" in err


class TestRunsInteractions:
    def test_json_is_the_server_message_verbatim(self) -> None:
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.interactions": lambda _m: _INTERACTIONS_MESSAGE,
            }
        )

        rc, out, _err = _invoke(
            ["runs", "interactions", _RUN_ID, "plan", "--attempt", "1", "--json"], client
        )

        assert rc == EXIT_OK
        assert json.loads(out) == _INTERACTIONS_MESSAGE
        request = [r for r in client.sent_requests if r["type"] == "runs.interactions"][0]
        assert request["node_id"] == "plan" and request["attempt"] == 1

    def test_default_output_labels_turns(self) -> None:
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.interactions": lambda _m: _INTERACTIONS_MESSAGE,
            }
        )

        _rc, out, _err = _invoke(["runs", "interactions", _RUN_ID, "plan"], client)

        assert "node_prompt" in out and "mcp__ws__read_file" in out


_SCOPE = f"{_RUN_ID}/implement/review-scope"


def _dag_message(scope: str, nodes: list[dict]) -> dict:
    return {
        "type": "run_dag",
        "dag": {"run_id": _RUN_ID, "variable_scope": scope, "nodes": nodes, "edges": []},
    }


class TestRunsDag:
    def test_scoped_dag_lists_nested_nodes_with_states(self) -> None:
        nodes = [
            {"id": "scan", "type": "script", "run_state": "completed"},
            {
                "id": "fan",
                "type": "pipeline",
                "run_state": "running",
                "sub_run_scopes": [f"{_SCOPE}/a", f"{_SCOPE}/b"],
                "sub_run_urgency": "waiting_for_input",
            },
        ]
        client = FakeServerClient(
            {**_projects_handler(), "runs.dag": lambda _m: _dag_message(_SCOPE, nodes)}
        )

        rc, out, _err = _invoke(["runs", "dag", _RUN_ID, "--scope", _SCOPE], client)

        request = [r for r in client.sent_requests if r["type"] == "runs.dag"][0]
        assert rc == EXIT_OK
        assert request["variable_scope"] == _SCOPE
        assert request["project_id"] == _PROJECT_ID
        assert "scan" in out and "completed" in out
        assert f"{_SCOPE}/a,{_SCOPE}/b" in out
        assert "waiting_for_input" in out

    def test_unscoped_dag_sends_no_variable_scope(self) -> None:
        client = FakeServerClient(
            {**_projects_handler(), "runs.dag": lambda _m: _dag_message(_RUN_ID, [])}
        )

        rc, _out, _err = _invoke(["runs", "dag", _RUN_ID], client)

        request = [r for r in client.sent_requests if r["type"] == "runs.dag"][0]
        assert rc == EXIT_OK
        assert "variable_scope" not in request

    def test_unknown_scope_exits_nonzero_with_scope_not_found(self) -> None:
        client = FakeServerClient(
            {
                **_projects_handler(),
                "runs.dag": lambda _m: {
                    "type": "error",
                    "code": "scope_not_found",
                    "message": "Sub-run scope not found: 'x'",
                },
            }
        )

        rc, _out, err = _invoke(["runs", "dag", _RUN_ID, "--scope", "x"], client)

        assert rc == EXIT_INPUT
        assert "scope_not_found" in err


_REPAIR_SCOPE_1 = f"{_RUN_ID}/deploy__agent_watchdog_recovery"
_REPAIR_SCOPE_2 = f"{_RUN_ID}/deploy__agent_watchdog_recovery_2"
_REPAIR_ENTRIES = [
    {
        "kind": "agent_watchdog_repair",
        "scope": _REPAIR_SCOPE_1,
        "attempt": 1,
        "item_key": None,
        "urgency": "failed",
    },
    {
        "kind": "agent_watchdog_repair",
        "scope": _REPAIR_SCOPE_2,
        "attempt": 2,
        "item_key": None,
        "urgency": None,
    },
]


def _repair_handlers() -> dict:
    top_nodes = [
        {
            "id": "deploy",
            "type": "script",
            "run_state": "completed",
            "repair_runs": _REPAIR_ENTRIES,
        },
        {"id": "announce", "type": "script", "run_state": "completed", "repair_runs": []},
    ]
    repair_nodes = [
        {"id": "begin", "type": "start", "run_state": "completed", "repair_runs": []},
        {"id": "patch", "type": "script", "run_state": "completed", "repair_runs": []},
    ]

    def dag(message: dict) -> dict:
        scope = message.get("variable_scope")
        if scope is None:
            return _dag_message(_RUN_ID, top_nodes)
        if scope == _REPAIR_SCOPE_2:
            return _dag_message(scope, repair_nodes)
        return {"type": "error", "code": "scope_not_found", "message": f"scope {scope}"}

    node_runs = [
        {"node_id": "deploy", "variable_scope": _RUN_ID, "status": "completed"},
        {
            "node_id": "patch",
            "variable_scope": _REPAIR_SCOPE_2,
            "status": "completed",
            "output": "published a patched copy\nsecond line",
            "usage": {"input_tokens": 120, "output_tokens": 30, "reported_cost": None},
            "served_model": "claude-sonnet-5-5",
        },
        {"node_id": "patch", "variable_scope": _REPAIR_SCOPE_1, "status": "failed", "output": "x"},
    ]
    return {
        **_projects_handler(),
        "runs.dag": dag,
        "runs.get": lambda _m: {"type": "run", "run": {"id": _RUN_ID, "node_runs": node_runs}},
    }


class TestRunsRepair:
    """REQ-UI-116 AC-005: art lists a failed node's repair runs and shows a selected one."""

    def test_dag_lists_each_repair_run_beside_its_node(self) -> None:
        client = FakeServerClient(_repair_handlers())

        rc, out, _err = _invoke(["runs", "dag", _RUN_ID], client)

        assert rc == EXIT_OK
        assert "REPAIR RUNS" in out
        assert f"1={_REPAIR_SCOPE_1},2={_REPAIR_SCOPE_2}" in out

    def test_repair_lists_the_nodes_repair_runs_one_per_attempt(self) -> None:
        client = FakeServerClient(_repair_handlers())

        rc, out, _err = _invoke(["runs", "repair", _RUN_ID, "deploy"], client)

        assert rc == EXIT_OK
        assert "ATTEMPT" in out
        assert f"1        failed  -     {_REPAIR_SCOPE_1}" in out
        assert _REPAIR_SCOPE_2 in out

    def test_repair_for_a_node_without_repair_runs_says_so(self) -> None:
        client = FakeServerClient(_repair_handlers())

        rc, out, _err = _invoke(["runs", "repair", _RUN_ID, "announce"], client)

        assert rc == EXIT_OK
        assert "no Agent Watchdog repair runs" in out

    def test_repair_attempt_shows_node_states_output_and_usage(self) -> None:
        client = FakeServerClient(_repair_handlers())

        rc, out, _err = _invoke(["runs", "repair", _RUN_ID, "deploy", "--attempt", "2"], client)

        scoped = [r for r in client.sent_requests if r["type"] == "runs.dag"][-1]
        assert rc == EXIT_OK
        assert scoped["variable_scope"] == _REPAIR_SCOPE_2
        assert "Agent Watchdog repair, attempt 2 of node deploy" in out
        assert "patch: completed" in out
        assert "in=120" in out and "out=30" in out
        assert "published a patched copy" in out and "second line" in out
        # Only the selected attempt's node runs are shown.
        assert "      x" not in out

    def test_repair_attempt_json_carries_the_entry_dag_and_node_runs(self) -> None:
        client = FakeServerClient(_repair_handlers())

        rc, out, _err = _invoke(
            ["runs", "repair", _RUN_ID, "deploy", "--attempt", "2", "--json"], client
        )

        report = json.loads(out)
        assert rc == EXIT_OK
        assert report["repair_run"]["scope"] == _REPAIR_SCOPE_2
        assert [n["id"] for n in report["dag"]["nodes"]] == ["begin", "patch"]
        assert [n["node_id"] for n in report["node_runs"]] == ["patch"]

    def test_an_unknown_node_or_attempt_exits_with_an_input_error(self) -> None:
        client = FakeServerClient(_repair_handlers())

        rc_node, _out, err_node = _invoke(["runs", "repair", _RUN_ID, "ghost"], client)
        rc_attempt, _out, err_attempt = _invoke(
            ["runs", "repair", _RUN_ID, "deploy", "--attempt", "9"], client
        )

        assert rc_node == EXIT_INPUT and "node_not_found" in err_node
        assert rc_attempt == EXIT_INPUT and "repair_run_not_found" in err_attempt

    def test_a_scope_the_server_cannot_resolve_surfaces_its_error(self) -> None:
        client = FakeServerClient(_repair_handlers())

        rc, _out, err = _invoke(["runs", "repair", _RUN_ID, "deploy", "--attempt", "1"], client)

        assert rc == EXIT_INPUT
        assert "scope_not_found" in err


_INCIDENTS_MESSAGE = {
    "type": "incidents_list",
    "incidents": [
        {
            "id": 3,
            "node_id": "build",
            "failure_reason": "boom",
            "attempts": 2,
            "watchdog_not_attempted": None,
            "budget_consumed": 900,
        }
    ],
}


class TestRunsIncidents:
    """REQ-CLI-035: a supervising script reads the watchdog's recorded outcome through the CLI."""

    def test_json_is_the_server_message_verbatim_and_filters_to_the_run(self) -> None:
        client = FakeServerClient(
            {**_projects_handler(), "incidents.list": lambda _m: _INCIDENTS_MESSAGE}
        )

        rc, out, _err = _invoke(["runs", "incidents", _RUN_ID, "--json"], client)

        assert rc == EXIT_OK
        assert json.loads(out) == _INCIDENTS_MESSAGE
        request = [r for r in client.sent_requests if r["type"] == "incidents.list"][0]
        assert request == {"type": "incidents.list", "run_id": _RUN_ID, "include_sub_runs": True}

    def test_default_output_names_attempts_and_budget_consumed(self) -> None:
        client = FakeServerClient(
            {**_projects_handler(), "incidents.list": lambda _m: _INCIDENTS_MESSAGE}
        )

        rc, out, _err = _invoke(["runs", "incidents", _RUN_ID], client)

        assert rc == EXIT_OK
        assert "attempts=2" in out and "budget_consumed=900" in out

    def test_an_incident_of_a_sub_pipeline_run_is_marked_with_its_scope(self) -> None:
        message = {
            "type": "incidents_list",
            "incidents": [
                {"id": 4, "node_id": "outer", "scope": None, "failure_reason": "call failed"},
                {"id": 3, "node_id": "inner", "scope": "node-uuid#attempt2"},
            ],
        }
        client = FakeServerClient({**_projects_handler(), "incidents.list": lambda _m: message})

        rc, out, _err = _invoke(["runs", "incidents", _RUN_ID], client)

        lines = out.splitlines()
        assert rc == EXIT_OK
        assert "sub-pipeline scope" not in lines[0]
        assert "incident 3 node inner (sub-pipeline scope node-uuid#attempt2)" in lines[1]

    def test_a_run_without_incidents_says_so(self) -> None:
        client = FakeServerClient(
            {
                **_projects_handler(),
                "incidents.list": lambda _m: {"type": "incidents_list", "incidents": []},
            }
        )

        rc, out, _err = _invoke(["runs", "incidents", _RUN_ID], client)

        assert rc == EXIT_OK and "no incidents" in out

    def test_a_server_refusal_exits_non_zero(self) -> None:
        client = FakeServerClient(
            {
                **_projects_handler(),
                "incidents.list": lambda _m: {"type": "error", "message": "nope"},
            }
        )

        rc, _out, err = _invoke(["runs", "incidents", _RUN_ID], client)

        assert rc == EXIT_OTHER_SERVER and "error[incidents_failed]" in err
