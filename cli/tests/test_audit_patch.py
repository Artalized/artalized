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

"""Coverage for ``artalized audit-patch`` (REQ-PIPELINE-109).

The replies come from `server/artalized_server/wire_fixtures/audit_patch_wire.json`, which
`server/tests/test_audit_patch_api.py` holds equal to what the real server answers.
"""

import copy
import io
import json
from pathlib import Path

import pytest

from artalized_cli import app
from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_OTHER_SERVER
from artalized_cli.commands import audit_patch as audit_patch_command
from artalized_cli.config import Config
from artalized_cli.project_config import ProjectConfig
from tests.fakes import FakeServerClient

_WORKSPACE = Path("/workspace/project")
_PROJECT_ID = "proj-1"
_FIXTURE = (
    Path(__file__).resolve().parents[2]
    / "server"
    / "artalized_server"
    / "wire_fixtures"
    / "audit_patch_wire.json"
)
_WIRE = json.loads(_FIXTURE.read_text(encoding="utf-8"))
_COMMIT = "c0ffeec0ffeec0ffeec0ffeec0ffeec0ffeeabcd"
_PLAN_ARGV = ["audit-patch", "plan", "id-3", "--finding", "id-4", "--finding", "id-10"]


def _client(**replies: dict) -> FakeServerClient:
    """A server that answers with the wire fixture, except for the verbs in ``replies``."""
    wire = {
        "plan": _WIRE["audit_patch_plan"],
        "approve": _WIRE["audit_patch_approval"],
        "get": _WIRE["audit_patch_plan_get"],
        "list": _WIRE["audit_patches_list_merged"],
        **replies,
    }
    projects = [{"id": _PROJECT_ID, "name": "p", "workspace_path": str(_WORKSPACE.resolve())}]
    return FakeServerClient(
        {
            "list_projects": lambda _msg: {"type": "projects_list", "projects": projects},
            **{
                f"audit_patches.{verb}": lambda _msg, reply=reply: reply
                for verb, reply in wire.items()
            },
        }
    )


def _invoke(
    argv: list[str], client: FakeServerClient, *, interactive: bool = False, answer: str = ""
) -> tuple[int, str, str]:
    stdout, stderr = io.StringIO(), io.StringIO()
    code = audit_patch_command.run(
        build_arg_parser().parse_args(argv),
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=lambda _config: client,
        project_config_loader=lambda: ProjectConfig(aliases={}),
        workspace_root=_WORKSPACE,
        is_interactive=lambda: interactive,
        confirm_reader=lambda: answer,
        stdout=stdout,
        stderr=stderr,
    )
    return code, stdout.getvalue(), stderr.getvalue()


def _sent(client: FakeServerClient, verb: str) -> list[dict]:
    return [r for r in client.sent_requests if r["type"] == f"audit_patches.{verb}"]


def _row(text: str, *leading: str) -> list[str]:
    """The cells of the first table row or line that starts with these words."""
    rows = (line.split() for line in text.splitlines())
    return next((row for row in rows if row[: len(leading)] == list(leading)), [])


def _block(text: str, patch_id: str) -> str:
    """What is printed about one patch."""
    start = text.find(f"Patch {patch_id} ")
    assert start >= 0, f"patch {patch_id} is not printed"
    return text[start:].split("\n\n", 1)[0]


def test_plan_without_a_terminal_prints_the_approve_command_and_approves_nothing() -> None:
    client = _client()

    code, out, _err = _invoke(_PLAN_ARGV, client, answer="y\n")

    assert code == EXIT_OK
    assert _sent(client, "plan") == [
        {
            "type": "audit_patches.plan",
            "project_id": _PROJECT_ID,
            "deep_audit_id": "id-3",
            "verdict_ids": ["id-4", "id-10"],
        }
    ]
    assert "Audit-patch plan id-1 [proposed]" in out
    assert "artalized audit-patch approve id-1" in out
    assert _sent(client, "approve") == []


def test_plan_shows_the_estimate_per_finding_and_why_one_is_not_patched() -> None:
    _code, out, _err = _invoke(_PLAN_ARGV, _client())

    assert "Spending cap: 1000 tokens" in out
    assert _row(out, "id-8") == ["id-8", "workspace:ap/report", "efficiency", "1", "1000"]
    assert "replay 600 (definition_mean)" in out
    assert "report.md" in out
    assert "a fit finding asks for another node type or topology" in out
    assert "warning" not in out


@pytest.mark.parametrize("outcome", ["refused", "mock_substitute", "definition_differs"])
def test_plan_warns_about_a_finding_that_can_only_end_unproven(outcome: str) -> None:
    reply = copy.deepcopy(_WIRE["audit_patch_plan"])
    finding = reply["plan"]["plan"]["findings"][2]
    finding["can_be_proven"] = False
    finding["executions"][0]["preflight"] = {
        "outcome": outcome,
        "code": None,
        "message": "no usable replay",
    }

    _code, out, _err = _invoke(_PLAN_ARGV, _client(plan=reply))

    warnings = [line for line in out.splitlines() if "warning" in line]
    assert len(warnings) == 1
    assert "can only end unproven" in warnings[0] and "--drop id-8" in warnings[0]
    assert f"execution id-9: {outcome} - no usable replay" in out


@pytest.mark.parametrize("answer", ["n\n", "", "\n"])
def test_an_answer_other_than_yes_approves_nothing(answer: str) -> None:
    client = _client()

    code, out, _err = _invoke(_PLAN_ARGV, client, interactive=True, answer=answer)

    assert code == EXIT_OK
    assert "Not approved" in out
    assert _sent(client, "approve") == []


def test_an_interactive_yes_approves_the_printed_plan() -> None:
    client = _client()

    code, out, _err = _invoke(_PLAN_ARGV, client, interactive=True, answer="y\n")

    assert code == EXIT_OK
    assert _sent(client, "approve") == [
        {"type": "audit_patches.approve", "project_id": _PROJECT_ID, "plan_id": "id-1"}
    ]
    assert "Audit-patch plan id-1 is running with a cap of 1000 tokens" in out


def test_a_plan_without_a_patchable_finding_offers_no_approval() -> None:
    reply = copy.deepcopy(_WIRE["audit_patch_plan"])
    reply["plan"]["plan"]["findings"] = []
    client = _client(plan=reply)

    code, out, _err = _invoke(_PLAN_ARGV, client, interactive=True, answer="y\n")

    assert code == EXIT_OK
    assert "Nothing to patch" in out
    assert "a fit finding asks for another node type" in out
    assert _sent(client, "approve") == []


def test_approve_sends_drop_and_cap() -> None:
    client = _client()

    code, _out, _err = _invoke(
        ["audit-patch", "approve", "id-1", "--drop", "id-7", "--drop", "id-8", "--cap", "900"],
        client,
    )

    assert code == EXIT_OK
    assert _sent(client, "approve") == [
        {
            "type": "audit_patches.approve",
            "project_id": _PROJECT_ID,
            "plan_id": "id-1",
            "drop": ["id-7", "id-8"],
            "cap_tokens": 900,
        }
    ]


def test_a_refused_approval_is_an_input_error() -> None:
    client = _client(approve=_WIRE["audit_patch_approval_refused"])

    code, out, err = _invoke(["audit-patch", "approve", "id-1", "--cap", "1000000000000"], client)

    assert code == EXIT_INPUT
    assert "error[invalid_request]" in err and "above the plan's estimate" in err
    assert "is running" not in out


def test_an_author_pipeline_that_cannot_start_is_a_server_error() -> None:
    reply = {"type": "error", "code": "unavailable", "message": "the pack is not installed"}

    code, _out, err = _invoke(["audit-patch", "approve", "id-1"], _client(approve=reply))

    assert code == EXIT_OTHER_SERVER
    assert "error[unavailable]: the pack is not installed" in err


@pytest.mark.parametrize(
    ("argv", "source"),
    [
        (["--deep-audit", "id-3"], {"deep_audit_id": "id-3"}),
        (["--run", "id-6"], {"run_id": "id-6"}),
    ],
)
def test_list_asks_by_deep_audit_or_by_run(argv: list[str], source: dict) -> None:
    client = _client()

    code, _out, _err = _invoke(["audit-patch", "list", *argv], client)

    assert code == EXIT_OK
    assert _sent(client, "list") == [
        {"type": "audit_patches.list", "project_id": _PROJECT_ID, **source}
    ]


def test_list_shows_each_status_with_its_reason_and_replay_evidence() -> None:
    _code, out, _err = _invoke(["audit-patch", "list", "--deep-audit", "id-3"], _client())

    not_patched, proven, unproven = (_block(out, name) for name in ("id-12", "id-13", "id-21"))
    assert "Patch id-12 [not_patched]: workspace:ap/check fit" in not_patched
    assert "reason: a fit finding asks for another node type" in not_patched
    assert "Patch id-13 [proven]: workspace:ap/check correctness" in proven
    assert "fails on the installed files, passes on the patched files" in proven
    assert _row(proven, "id-5", "id-14", "original")[3:] == [
        "1/1",
        "not",
        "measured",
        "not",
        "judged",
    ]
    assert _row(proven, "id-5", "id-14", "patched")[3:] == ["1/1", "not", "measured", "pass"]
    assert "Patch id-21 [unproven]: workspace:ap/report efficiency" in unproven
    assert "reason: on execution id-9 the median tokens rose from 100 to 120" in unproven
    assert _row(unproven, "id-9", "id-22", "original")[3:5] == ["3/3", "100"]
    assert _row(unproven, "id-9", "id-22", "patched")[3:5] == ["3/3", "120"]


def test_list_links_a_merged_patch_to_its_run_and_commit_and_shows_the_delta() -> None:
    _code, out, _err = _invoke(["audit-patch", "list", "--deep-audit", "id-3"], _client())

    merged = _block(out, "id-13")
    assert f"integration: merged by run id-24 [completed] as commit {_COMMIT}" in merged
    assert "before hash-1, after hash-3" in merged
    assert _row(merged, "duration_p50_s") == ["duration_p50_s", "4", "2", "-2", "-50.00%"]
    assert _row(merged, "tokens_total_mean")[:5] == [
        "tokens_total_mean", "not", "measured", "not", "measured",
    ]  # fmt: skip
    assert "integration" not in _block(out, "id-21")


def test_a_merged_patch_without_a_later_run_says_why_there_is_no_delta() -> None:
    reply = copy.deepcopy(_WIRE["audit_patches_list_merged"])
    reply["audit_patches"][1]["definitions"] = {
        "before_hash": "hash-1",
        "after_hash": None,
        "before": None,
        "after": None,
        "delta": None,
        "reason": "no run started after the merge",
    }

    _code, out, _err = _invoke(["audit-patch", "list", "--run", "id-6"], _client(list=reply))

    merged = _block(out, "id-13")
    assert "no delta: no run started after the merge" in merged
    assert "duration_p50_s" not in merged


def test_list_says_why_a_proven_patch_was_not_integrated() -> None:
    reply = copy.deepcopy(_WIRE["audit_patches_list"])
    reply["audit_patches"][1]["integration"] = {
        "status": "not_started",
        "reason": "there is no regression test",
        "run_status": None,
        "run_id": None,
        "commit": None,
        "merged_at": None,
    }

    _code, out, _err = _invoke(["audit-patch", "list", "--run", "id-6"], _client(list=reply))

    assert "integration: not_started - there is no regression test" in _block(out, "id-13")


def test_an_empty_listing_says_so() -> None:
    reply = {**_WIRE["audit_patches_list"], "audit_patches": []}

    code, out, _err = _invoke(["audit-patch", "list", "--run", "id-6"], _client(list=reply))

    assert code == EXIT_OK
    assert "No audit patches" in out


def test_show_prints_the_patches_and_what_each_step_cost() -> None:
    client = _client()

    code, out, _err = _invoke(["audit-patch", "show", "id-1"], client)

    assert code == EXIT_OK
    assert _sent(client, "get") == [
        {"type": "audit_patches.get", "project_id": _PROJECT_ID, "plan_id": "id-1"}
    ]
    assert "Audit-patch plan id-1 [completed]" in out
    unproven = _block(out, "id-21")
    assert "reason: on execution id-9 the median tokens rose from 100 to 120" in unproven
    assert _row(unproven, "author", "done") == ["author", "done", "1000", "not", "measured", "1000"]
    assert _row(unproven, "replay", "done") == ["replay", "done", "1000", "660", "660"]
    assert "Patch id-12 [not_patched]" in out and "Patch id-13 [proven]" in out


def test_show_names_the_reason_of_a_failed_plan_and_the_dropped_findings() -> None:
    reply = copy.deepcopy(_WIRE["audit_patch_plan_get"])
    reply["plan"].update(status="failed", status_reason="the author run failed", dropped=["id-7"])

    _code, out, _err = _invoke(["audit-patch", "show", "id-1"], _client(get=reply))

    assert "Reason: the author run failed" in out
    assert "Dropped at approval: id-7" in out


@pytest.mark.parametrize(
    ("argv", "reply"),
    [
        (_PLAN_ARGV, "audit_patch_plan"),
        (["audit-patch", "show", "id-1"], "audit_patch_plan_get"),
        (["audit-patch", "list", "--deep-audit", "id-3"], "audit_patches_list_merged"),
    ],
)
def test_json_is_the_server_message_verbatim_and_never_approves(
    argv: list[str], reply: str
) -> None:
    client = _client()

    code, out, _err = _invoke([*argv, "--json"], client, interactive=True, answer="y\n")

    assert code == EXIT_OK
    assert out.strip(), "nothing is printed"
    assert json.loads(out) == _WIRE[reply]
    assert _sent(client, "approve") == []


def test_main_dispatches_the_command(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []
    monkeypatch.setenv("ARTALIZED_SERVER_URL", "ws://127.0.0.1:65535")
    monkeypatch.setattr(
        audit_patch_command, "run", lambda args, _config: seen.append(args.audit_patch_action) or 7
    )

    code = app.main(["audit-patch", "show", "id-1"])

    assert (code, seen) == (7, ["show"])
