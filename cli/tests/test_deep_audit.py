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

"""Coverage for ``artalized deep-audit`` (REQ-PIPELINE-152)."""

import argparse
import io
import json
from pathlib import Path

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_OTHER_SERVER
from artalized_cli.commands import deep_audit as deep_audit_command
from artalized_cli.config import Config
from artalized_cli.project_config import ProjectConfig
from tests.fakes import FakeServerClient

_WORKSPACE = Path("/workspace/project")
_PROJECT_ID = "proj-1"
_PIPELINES = [
    {
        "id": "pipe-1",
        "name": "build",
        "workspace_path": str(_WORKSPACE),
        "pipeline_config": "pipelines/build.yaml",
    }
]
_PLAN = {
    "id": "da-1",
    "status": "proposed",
    "cap_tokens": 1500,
    "plan": {
        "nodes": [
            {
                "node_identity": "pack:build/compile",
                "sessions": 1,
                "model_tier": "sonnet",
                "estimate_tokens": 1500,
                "estimate_basis": "evidence_size",
                "sources": [{"path": "scripts/compile.sh", "size": 120}],
                "executions": [
                    {"node_run_id": "nr-3", "status": "completed", "reason": "diverging pair"},
                    {"node_run_id": "nr-4", "status": "failed", "reason": "diverging pair"},
                ],
            }
        ],
        "already_judged": [{"node_identity": "pack:build/lint", "verdict_ids": ["v-1"]}],
    },
    "not_covered": [{"node_identity": "pack:build/gone", "reason": "no executed run"}],
}


def _client(responses: dict | None = None) -> FakeServerClient:
    script = {
        "list_projects": lambda _msg: {
            "type": "projects_list",
            "projects": [
                {"id": _PROJECT_ID, "name": "p", "workspace_path": str(_WORKSPACE.resolve())}
            ],
        },
        "list_pipelines": lambda _msg: {"type": "pipelines_list", "pipelines": _PIPELINES},
        "deep_audit.plan": lambda _msg: {"type": "deep_audit_plan", "plan": _PLAN},
        "deep_audit.approve": lambda _msg: {
            "type": "deep_audit_approval",
            "status": "running",
            "plan": {**_PLAN, "status": "approved"},
        },
        "deep_audit.get": lambda _msg: {
            "type": "deep_audit",
            "deep_audit": {**_PLAN, "measured_tokens": 900, "verdicts": []},
        },
    }
    script.update(responses or {})
    return FakeServerClient(script)


def _invoke(
    argv: list[str],
    client: FakeServerClient,
    *,
    interactive: bool = False,
    answer: str = "",
) -> tuple[int, str, str]:
    stdout, stderr = io.StringIO(), io.StringIO()
    parsed: argparse.Namespace = build_arg_parser().parse_args(argv)
    code = deep_audit_command.run(
        parsed,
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


def _sent(client: FakeServerClient, message_type: str) -> list[dict]:
    return [r for r in client.sent_requests if r["type"] == message_type]


def test_plan_sends_nodes_rejudge_and_window_and_prints_the_plan() -> None:
    client = _client()

    code, out, _err = _invoke(
        [
            "deep-audit", "plan", "build", "--node", "pack:build/compile", "--rejudge",
            "pack:build/lint", "--last-runs", "7",
        ],
        client,
    )  # fmt: skip

    assert code == EXIT_OK
    assert _sent(client, "deep_audit.plan") == [
        {
            "type": "deep_audit.plan",
            "project_id": _PROJECT_ID,
            "pipeline_id": "pipe-1",
            "suspects": False,
            "nodes": ["pack:build/compile"],
            "rejudge": ["pack:build/lint"],
            "last_runs": 7,
        }
    ]
    assert "da-1" in out and "1500 tokens" in out
    row = next(line for line in out.splitlines() if line.startswith("pack:build/compile "))
    assert row.split() == ["pack:build/compile", "2", "1", "sonnet", "1500", "evidence_size"]
    assert "scripts/compile.sh" in out and "nr-3" in out and "nr-4" in out
    assert "Already judged" in out and "pack:build/lint" in out
    assert "no executed run" in out


def test_suspects_flag_is_sent() -> None:
    client = _client()

    _invoke(["deep-audit", "plan", "build", "--suspects"], client)

    assert _sent(client, "deep_audit.plan")[0]["suspects"] is True


def test_non_interactive_plan_exits_zero_without_approving() -> None:
    client = _client()

    code, out, _err = _invoke(["deep-audit", "plan", "build", "--suspects"], client)

    assert code == EXIT_OK
    assert "artalized deep-audit approve da-1" in out
    assert _sent(client, "deep_audit.approve") == []


def test_interactive_yes_approves() -> None:
    client = _client()

    code, out, _err = _invoke(
        ["deep-audit", "plan", "build", "--suspects"], client, interactive=True, answer="y\n"
    )

    assert code == EXIT_OK
    assert _sent(client, "deep_audit.approve") == [
        {"type": "deep_audit.approve", "project_id": _PROJECT_ID, "deep_audit_id": "da-1"}
    ]
    assert "is running" in out


def test_interactive_no_does_not_approve() -> None:
    client = _client()

    code, out, _err = _invoke(
        ["deep-audit", "plan", "build", "--suspects"], client, interactive=True, answer="n\n"
    )

    assert code == EXIT_OK
    assert "Not approved" in out
    assert _sent(client, "deep_audit.approve") == []


def test_plan_json_is_verbatim_and_never_approves() -> None:
    client = _client()

    code, out, _err = _invoke(
        ["deep-audit", "plan", "build", "--suspects", "--json"],
        client,
        interactive=True,
        answer="y",
    )

    assert code == EXIT_OK
    assert json.loads(out) == {"type": "deep_audit_plan", "plan": _PLAN}
    assert _sent(client, "deep_audit.approve") == []


def test_approve_sends_drop_and_cap() -> None:
    client = _client()

    code, out, _err = _invoke(
        ["deep-audit", "approve", "da-1", "--drop", "pack:build/lint", "--cap", "800"], client
    )

    assert code == EXIT_OK
    assert _sent(client, "deep_audit.approve") == [
        {
            "type": "deep_audit.approve",
            "project_id": _PROJECT_ID,
            "deep_audit_id": "da-1",
            "drop": ["pack:build/lint"],
            "cap_tokens": 800,
        }
    ]
    assert "is running" in out


def test_superseded_approval_prints_the_rebuilt_plan() -> None:
    rebuilt = {**_PLAN, "id": "da-2"}
    client = _client(
        {
            "deep_audit.approve": lambda _msg: {
                "type": "deep_audit_approval",
                "status": "superseded",
                "plan": rebuilt,
            }
        }
    )

    code, out, _err = _invoke(["deep-audit", "approve", "da-1"], client)

    assert code == EXIT_OK
    assert "Nothing was dispatched" in out and "da-2" in out


def test_approve_refusal_is_an_input_error() -> None:
    error = {"type": "error", "code": "invalid_request", "message": "plan is not proposed"}
    client = _client({"deep_audit.approve": lambda _msg: error})

    code, _out, err = _invoke(["deep-audit", "approve", "da-1"], client)

    assert code == EXIT_INPUT
    assert "error[invalid_request]: plan is not proposed" in err


def test_unavailable_maps_to_server_exit() -> None:
    error = {"type": "error", "code": "unavailable", "message": "auditor missing"}
    client = _client({"deep_audit.plan": lambda _msg: error})

    code, _out, err = _invoke(["deep-audit", "plan", "build", "--suspects"], client)

    assert code == EXIT_OTHER_SERVER
    assert "error[unavailable]" in err


def test_show_prints_costs_and_supports_json() -> None:
    client = _client()

    code, out, _err = _invoke(["deep-audit", "show", "da-1"], client)
    json_code, json_out, _ = _invoke(["deep-audit", "show", "da-1", "--json"], client)

    assert code == EXIT_OK and json_code == EXIT_OK
    assert "Measured tokens: 900" in out
    assert json.loads(json_out)["deep_audit"]["id"] == "da-1"
    assert _sent(client, "deep_audit.get")[0]["deep_audit_id"] == "da-1"


def test_show_names_node_scope_and_reason_of_each_verdict_and_an_unmeasured_cost() -> None:
    verdict = {
        "verdict_id": "v-7",
        "node_identity": "pack:build/compile",
        "scope": "fit",
        "verdict": "finding",
        "severity": "warn",
        "reason": "needs no judgment",
        "origin": "projection_or_topology",
        "handbook_rule": "node-type-selection",
        "proposal": "Use a script node.",
    }
    passed = {"node_identity": "pack:build/compile", "scope": "intent", "verdict": "pass"}
    record = {
        **_PLAN,
        "status": "completed",
        "measured_tokens": None,
        "verdicts": [passed, verdict],
    }
    client = _client({"deep_audit.get": lambda _msg: {"type": "deep_audit", "deep_audit": record}})
    code, out, _err = _invoke(["deep-audit", "show", "da-1"], client)
    assert code == EXIT_OK
    assert "Measured tokens: not measured" in out
    lines = out.splitlines()
    assert "  pack:build/compile intent: pass" in lines
    assert "  pack:build/compile fit: finding (warn) - needs no judgment" in lines
    assert "    origin: projection_or_topology, handbook rule: node-type-selection" in lines
    assert "    proposal: Use a script node." in lines
    assert "    verdict id: v-7" in lines


def test_an_approved_lower_cap_is_the_cap_shown() -> None:
    approved = {**_PLAN, "status": "running", "approved_cap_tokens": 700}
    client = _client(
        {
            "deep_audit.approve": lambda _msg: {
                "type": "deep_audit_approval",
                "status": "running",
                "plan": approved,
            },
            "deep_audit.get": lambda _msg: {"type": "deep_audit", "deep_audit": approved},
        }
    )
    _code, approval, _err = _invoke(["deep-audit", "approve", "da-1", "--cap", "700"], client)
    _code, shown, _err = _invoke(["deep-audit", "show", "da-1"], client)
    assert "cap of 700 tokens" in approval
    assert "Spending cap: 700 tokens (approved; the estimate was 1500)" in shown


def test_an_execution_that_lacks_recorded_evidence_says_so_in_the_plan() -> None:
    intact, pruned = _PLAN["plan"]["nodes"][0]["executions"]
    node = {
        **_PLAN["plan"]["nodes"][0],
        "executions": [
            {**intact, "missing_evidence": []},
            {**pruned, "missing_evidence": ["recorded inputs and output", "duration"]},
        ],
    }
    record = {**_PLAN, "plan": {**_PLAN["plan"], "nodes": [node]}}
    client = _client({"deep_audit.plan": lambda _msg: {"type": "deep_audit_plan", "plan": record}})
    _code, out, _err = _invoke(["deep-audit", "plan", "build", "--suspects"], client)
    assert "    execution nr-3 [completed]: diverging pair\n" in out
    assert (
        "    execution nr-4 [failed]: diverging pair"
        " - missing evidence: recorded inputs and output, duration\n"
    ) in out


def test_a_scope_that_cannot_be_judged_yet_is_shown_before_approval() -> None:
    withheld = [{"scope": "efficiency", "reason": "insufficient history: 1 of the 5"}]
    node = {**_PLAN["plan"]["nodes"][0], "scopes": ["intent", "fit"], "withheld_scopes": withheld}
    judged = {**_PLAN["plan"]["already_judged"][0], "withheld_scopes": withheld}
    record = {**_PLAN, "plan": {"nodes": [node], "already_judged": [judged]}}
    client = _client({"deep_audit.plan": lambda _msg: {"type": "deep_audit_plan", "plan": record}})
    _code, out, _err = _invoke(["deep-audit", "plan", "build", "--suspects"], client)
    note = "not judged: efficiency (insufficient history: 1 of the 5)"
    lines = out.splitlines()
    assert "    scopes: intent, fit" in lines
    assert f"    {note}" in lines
    assert f"  pack:build/lint - {note}" in lines


def test_a_node_another_deep_audit_is_judging_is_shown_with_that_audit() -> None:
    judged = {
        **_PLAN["plan"]["already_judged"][0],
        "verdict_ids": [],
        "in_progress_deep_audit_ids": ["da-7"],
    }
    record = {**_PLAN, "plan": {"nodes": [], "already_judged": [judged]}}
    client = _client({"deep_audit.plan": lambda _msg: {"type": "deep_audit_plan", "plan": record}})
    _code, out, _err = _invoke(["deep-audit", "plan", "build", "--suspects"], client)
    assert "  pack:build/lint - being judged by deep audit da-7" in out.splitlines()


def test_an_inline_source_is_named_by_its_kind() -> None:
    node = {
        **_PLAN["plan"]["nodes"][0],
        "sources": [{"kind": "inline_script", "path": None, "size": 84}],
    }
    record = {**_PLAN, "plan": {**_PLAN["plan"], "nodes": [node]}}
    client = _client({"deep_audit.plan": lambda _msg: {"type": "deep_audit_plan", "plan": record}})
    _code, out, _err = _invoke(["deep-audit", "plan", "build", "--suspects"], client)
    assert "evidence sources: inline_script (84)" in out


def test_an_empty_plan_does_not_offer_an_approval() -> None:
    record = {**_PLAN, "cap_tokens": 0, "plan": {**_PLAN["plan"], "nodes": []}}
    client = _client({"deep_audit.plan": lambda _msg: {"type": "deep_audit_plan", "plan": record}})
    code, out, _err = _invoke(["deep-audit", "plan", "build", "--suspects"], client)
    assert code == EXIT_OK
    assert "Nothing to judge" in out
    assert "deep-audit approve" not in out


def test_unknown_pipeline_is_pipeline_not_found() -> None:
    client = _client()

    code, _out, err = _invoke(["deep-audit", "plan", "missing", "--suspects"], client)

    assert code == EXIT_INPUT
    assert "error[pipeline_not_found]" in err
    assert _sent(client, "deep_audit.plan") == []


def test_a_clipped_and_a_changed_source_are_marked_in_the_plan() -> None:
    node = {
        **_PLAN["plan"]["nodes"][0],
        "sources": [
            {"path": "a.md", "size": 20035, "full_size": 50000, "changed_since_run": True},
            {"path": "b.md", "size": 10, "full_size": 10, "changed_since_run": None},
        ],
    }
    record = {**_PLAN, "plan": {"nodes": [node]}}
    client = _client({"deep_audit.plan": lambda _msg: {"type": "deep_audit_plan", "plan": record}})

    _code, out, _err = _invoke(["deep-audit", "plan", "build", "--suspects"], client)

    assert "a.md (20035 of 50000, changed since the judged runs), b.md (10)" in out
