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

"""``artalized runs fix <run-id>`` (REQ-PLATFORM-083 AC-005).

The fake server answers with the wire shape the `runs.fix` handler sends (`runs.fix_ok`
with the helper run id, or an `error` frame with a documented code) and plays the helper
run: it waits at a review gate carrying the proposal, then completes with its result.
"""

import argparse
import io
import json
from collections.abc import Callable
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_OTHER_SERVER, runs_fix
from artalized_cli.commands import runs as runs_command
from artalized_cli.config import Config
from tests.fakes import FakeServerClient

_WORKSPACE = Path("/workspace/project")
_PROJECT_ID = "proj-1"
_FAILED_RUN_ID = "run-77"
_HELPER_RUN_ID = "run-90"
_GATE_NODE_RUN_ID = "nr-gate"

_PROPOSAL = {
    "label": "fix_proposed",
    "cause": "the script reads a file that does not exist",
    "remedy": {"kind": "diff", "file": "scripts/build.py", "diff": "-old\n+new"},
}
_RESULT = {
    **_PROPOSAL,
    "applied": True,
    "file": "scripts/build.py",
    "followup": {"kind": "continue", "expected_difference": "scripts/build.py"},
}


@pytest.fixture(autouse=True)
def _no_polling_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(runs_fix, "POLL_INTERVAL_SECONDS", 0)


def _wire_result(result: dict) -> dict:
    """The apply node's outputs, the shape a real helper run records as its result."""
    return {
        "result": json.dumps(result),
        "applied": "true" if result.get("applied") else "false",
        "file": result.get("file") or "",
    }


def _gate_run(status: str, result: dict | None = None) -> dict:
    node_status = "hitl_needed" if status == "running" else "completed"
    return {
        "type": "run",
        "run": {
            "id": _HELPER_RUN_ID,
            "status": status,
            "result": json.dumps(_wire_result(result)) if result is not None else None,
            "node_runs": [
                {"id": _GATE_NODE_RUN_ID, "node_id": "gate", "status": node_status},
            ],
        },
    }


def _handlers(proposal: dict = _PROPOSAL, result: dict = _RESULT, **overrides: Callable) -> dict:
    decisions: list[dict] = []

    def run_get(_message: dict) -> dict:
        # The helper waits at its gate until a decision was sent, then completes.
        return _gate_run("completed", result) if decisions else _gate_run("running")

    def decide(message: dict) -> dict:
        decisions.append(message)
        return {"type": "hitl.review.decide_ok"}

    handlers = {
        "list_projects": lambda _msg: {
            "type": "projects_list",
            "projects": [
                {"id": _PROJECT_ID, "name": "project", "workspace_path": str(_WORKSPACE.resolve())}
            ],
        },
        "runs.fix": lambda _msg: {"type": "runs.fix_ok", "helper_run_id": _HELPER_RUN_ID},
        "runs.get": run_get,
        "hitl.get": lambda _msg: {
            "type": "hitl.get_chunk",
            "index": 0,
            "final": True,
            "turn_index": 0,
            "content": "review the proposal",
            "content_blocks": [
                {
                    "type": "review",
                    "producer_node_id": "render",
                    # The gate carries the render node's outputs object, never the bare proposal.
                    "in_band_output": json.dumps({"proposal": json.dumps(proposal)}),
                    "out_of_band_paths": [],
                }
            ],
        },
        "hitl.review.decide": decide,
        "runs.cancel": lambda _msg: {"type": "runs.cancel_ok", "status": "cancelled"},
        "runs.continue": lambda msg: {
            "type": "runs.continue_ok",
            "source_run_id": msg["run_id"],
            "continuation_run_id": "run-91",
            "plan": [],
            "workspace_differences": [],
            "dry_run": False,
            "reused_existing": False,
        },
        "runs.subscribe": lambda msg: {
            "type": "runs_subscribed",
            "scope": msg.get("scope"),
            "scope_id": msg.get("scope_id"),
        },
    }
    handlers.update(overrides)
    return handlers


def _invoke(
    argv: list[str], client: FakeServerClient, answers: list[str] | None = None
) -> tuple[int, str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    lines = iter(answers or [])
    code = runs_command.run(
        build_arg_parser().parse_args(argv),
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=lambda _config: client,
        workspace_root=_WORKSPACE,
        stdout=stdout,
        stderr=stderr,
        stdin_reader=lambda: next(lines, ""),
        signal_installer=lambda _event: lambda: None,
    )
    return code, stdout.getvalue(), stderr.getvalue()


def _sent(client: FakeServerClient, message_type: str) -> list[dict]:
    return [request for request in client.sent_requests if request["type"] == message_type]


def _parse(argv: list[str]) -> argparse.Namespace:
    return build_arg_parser().parse_args(argv)


class TestFlags:
    def test_the_defaults_name_no_node_and_print_text(self) -> None:
        args = _parse(["runs", "fix", _FAILED_RUN_ID])

        assert args.action == "fix"
        assert args.run_id == _FAILED_RUN_ID
        assert (args.node, args.json) == (None, False)

    def test_node_and_json_are_parsed(self) -> None:
        args = _parse(["runs", "fix", _FAILED_RUN_ID, "--node", "build", "--json"])

        assert (args.node, args.json) == ("build", True)


class TestFix:
    def test_it_sends_runs_fix_with_the_node_and_prints_label_cause_and_remedy(self) -> None:
        client = FakeServerClient(_handlers())

        code, out, _err = _invoke(
            ["runs", "fix", _FAILED_RUN_ID, "--node", "build"], client, ["a", "n"]
        )

        assert code == EXIT_OK
        assert _sent(client, "runs.fix") == [
            {
                "type": "runs.fix",
                "project_id": _PROJECT_ID,
                "run_id": _FAILED_RUN_ID,
                "node_id": "build",
            }
        ]
        assert "label: fix_proposed" in out
        assert "cause: the script reads a file that does not exist" in out
        assert "remedy: diff" in out and "scripts/build.py" in out

    def test_approve_decides_the_gate_approved_and_offers_the_continuation(self) -> None:
        client = FakeServerClient(_handlers())

        code, out, _err = _invoke(["runs", "fix", _FAILED_RUN_ID], client, ["approve", "n"])

        assert code == EXIT_OK
        decision = _sent(client, "hitl.review.decide")
        assert [(d["run_id"], d["node_run_id"], d["decision"]) for d in decision] == [
            (_HELPER_RUN_ID, _GATE_NODE_RUN_ID, "approved")
        ]
        assert "applied: scripts/build.py" in out
        assert f"artalized runs continue {_FAILED_RUN_ID}" in out
        assert _sent(client, "runs.continue") == []

    def test_a_confirmed_continuation_accepts_the_workspace_change(self) -> None:
        client = FakeServerClient(_handlers())
        answer_continue = client._script["runs.continue"]

        def continue_and_finish(message: dict) -> dict:
            # The attach reads the seeded events once it buffers, after this answer.
            client._initial_pushed_events = [
                {"type": "run_state_changed", "run_id": "run-91", "status": "completed"}
            ]
            return answer_continue(message)

        client.set_handler("runs.continue", continue_and_finish)

        code, _out, _err = _invoke(["runs", "fix", _FAILED_RUN_ID], client, ["a", "y"])

        assert code == EXIT_OK
        sent = _sent(client, "runs.continue")
        assert len(sent) == 1
        assert sent[0]["run_id"] == _FAILED_RUN_ID
        assert sent[0]["accept_workspace_changes"] is True

    def test_edit_sends_the_edited_content_as_rejected_feedback(self) -> None:
        client = FakeServerClient(_handlers())

        _invoke(["runs", "fix", _FAILED_RUN_ID], client, ["e", "line one", "line two", ".", "n"])

        decision = _sent(client, "hitl.review.decide")[0]
        assert decision["decision"] == "rejected"
        assert json.loads(decision["feedback"]) == {"edited_content": "line one\nline two\n"}

    def test_reject_cancels_the_helper_run_and_applies_nothing(self) -> None:
        client = FakeServerClient(_handlers())

        code, out, _err = _invoke(["runs", "fix", _FAILED_RUN_ID], client, ["r"])

        assert code == EXIT_OK
        assert _sent(client, "hitl.review.decide") == []
        assert [request["run_id"] for request in _sent(client, "runs.cancel")] == [_HELPER_RUN_ID]
        assert "nothing was applied" in out

    def test_a_grant_result_offers_a_new_trigger_not_a_continuation(self) -> None:
        result = {
            "label": "fix_proposed",
            "cause": "the pack lacks a capability",
            "remedy": {"kind": "grant", "command": "artalized pack grant --capability net"},
            "applied": True,
            "file": None,
            "followup": {"kind": "new_trigger", "pipeline": "build", "inputs": {"mode": "fast"}},
        }
        client = FakeServerClient(_handlers(result=result))

        code, out, _err = _invoke(["runs", "fix", _FAILED_RUN_ID], client, ["a"])

        assert code == EXIT_OK
        assert "artalized run build --input mode=fast" in out
        assert _sent(client, "runs.continue") == []

    def test_explanation_only_prints_the_cause_and_cancels_without_a_prompt(self) -> None:
        proposal = {
            "label": "explanation_only",
            "cause": "the script lives in a first-party pack",
            "remedy": None,
        }
        client = FakeServerClient(_handlers(proposal=proposal))

        code, out, _err = _invoke(["runs", "fix", _FAILED_RUN_ID], client)

        assert code == EXIT_OK
        assert "label: explanation_only" in out
        assert "no safe automatic fix exists" in out
        assert _sent(client, "hitl.review.decide") == []
        assert len(_sent(client, "runs.cancel")) == 1


class TestRefusals:
    @pytest.mark.parametrize(
        ("code", "expected_exit"),
        [
            ("invalid_status", EXIT_INPUT),
            ("node_not_failed", EXIT_INPUT),
            ("node_required", EXIT_INPUT),
            ("helper_not_offered", EXIT_INPUT),
            ("helper_unavailable", EXIT_INPUT),
            ("internal_error", EXIT_OTHER_SERVER),
        ],
    )
    def test_a_refusal_prints_the_code_and_exits_non_zero(
        self, code: str, expected_exit: int
    ) -> None:
        refusal = {"type": "error", "code": code, "message": "no"}
        client = FakeServerClient(_handlers(**{"runs.fix": lambda _msg: refusal}))

        exit_code, out, err = _invoke(["runs", "fix", _FAILED_RUN_ID], client)

        assert exit_code == expected_exit
        assert f"error[{code}]: no" in err
        assert out == ""
        assert _sent(client, "runs.get") == []

    def test_node_required_lists_the_failed_nodes(self) -> None:
        refusal = {
            "type": "error",
            "code": "node_required",
            "message": "two nodes failed",
            "failed_nodes": ["build", "test"],
        }
        client = FakeServerClient(_handlers(**{"runs.fix": lambda _msg: refusal}))

        _code, _out, err = _invoke(["runs", "fix", _FAILED_RUN_ID], client)

        assert "failed nodes: build, test" in err


class TestJson:
    def test_it_prints_the_proposal_leaves_the_gate_undecided_and_cancels_the_helper(self) -> None:
        client = FakeServerClient(_handlers())

        code, out, _err = _invoke(["runs", "fix", _FAILED_RUN_ID, "--json"], client)

        assert code == EXIT_OK
        assert json.loads(out[out.index("{") :]) == _PROPOSAL
        assert _sent(client, "hitl.review.decide") == []
        assert [request["run_id"] for request in _sent(client, "runs.cancel")] == [_HELPER_RUN_ID]
