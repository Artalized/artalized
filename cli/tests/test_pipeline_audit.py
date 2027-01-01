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

"""Coverage for ``artalized pipeline-audit`` (REQ-PIPELINE-151)."""

import argparse
import io
import json
from pathlib import Path

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_INPUT, EXIT_OK, EXIT_OTHER_SERVER
from artalized_cli.commands import pipeline_audit as pipeline_audit_command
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
    },
    {
        "id": "pipe-other",
        "name": "build",
        "workspace_path": "/workspace/elsewhere",
        "pipeline_config": "pipelines/build.yaml",
    },
]


def _aggregates(executions: int, failure_rate: float | None, p95: float | None, tokens: int | None):
    return {
        "execution_count": executions,
        "failure_rate": failure_rate,
        "retry_rate": 0.1,
        "watchdog_recovery_rate": 0.0,
        "status_counts": {"completed": executions, "skipped": 1},
        "duration_seconds": {"p50": 1.0, "p95": p95, "max": 9.0, "sample_count": executions},
        "tokens": {"total": {"total": tokens, "mean": 900.0, "reported_count": 1}},
        "cost": {"total": 1.5, "mean": 0.15, "reported_count": executions},
    }


_AUDIT = {
    "type": "pipeline_audit",
    "pipeline_id": "pipe-1",
    "min_sample": 5,
    "thresholds": {"shift_relative": 0.5, "overlap_margin": 0.2, "low_variation_share": 0.3},
    "runs": [
        {
            "run_id": "run-2",
            "run_number": 2,
            "start_timestamp": "2026-10-02",
            "status": "completed",
        },
        {"run_id": "run-1", "run_number": 1, "start_timestamp": "2026-10-01", "status": "failed"},
    ],
    "nodes": [
        {
            "node_identity": "pack:build/compile",
            "sub_run_depth": 0,
            "node_type": "script",
            "execution_count": 10,
            "total_cost": 1.5,
            "too_few_runs": False,
            "aggregates": _aggregates(10, 0.2, 4.5, 9000),
            "trend": {
                "by_time": [],
                "by_pack_revision": [],
                "shifts": [{"metric": "cost", "relative_change": 0.8, "node_run_ids": ["nr-9"]}],
            },
            "attempts": [],
        },
        {
            "node_identity": "pack:lint/check",
            "sub_run_depth": 1,
            "node_type": "agent",
            "execution_count": 3,
            "total_cost": None,
            "too_few_runs": True,
            "aggregates": _aggregates(3, None, None, None),
            "trend": {"by_time": [], "by_pack_revision": [], "shifts": []},
            "attempts": [],
        },
    ],
    "findings": [
        {
            "kind": "same_inputs_different_result",
            "category": "inconsistency",
            "node_identity": "pack:build/compile",
            "summary": "same definition and inputs gave different statuses",
            "figures": {},
            "node_run_ids": ["nr-3", "nr-4"],
            "run_ids": ["run-1", "run-2"],
        }
    ],
    "suspects": [
        {
            "rank": 1,
            "kind": "same_inputs_different_result",
            "category": "inconsistency",
            "node_identity": "pack:build/compile",
            "node_run_ids": ["nr-3", "nr-4"],
            "run_ids": ["run-1", "run-2"],
            "total_cost": 1.5,
        }
    ],
}


def _client(audit: dict | None = None, projects: bool = True) -> FakeServerClient:
    return FakeServerClient(
        {
            "list_projects": lambda _msg: {
                "type": "projects_list",
                "projects": (
                    [{"id": _PROJECT_ID, "name": "p", "workspace_path": str(_WORKSPACE.resolve())}]
                    if projects
                    else []
                ),
            },
            "list_pipelines": lambda _msg: {"type": "pipelines_list", "pipelines": _PIPELINES},
            "pipeline_audit.get": lambda _msg: audit or _AUDIT,
        }
    )


def _invoke(
    argv: list[str], client: FakeServerClient, aliases: dict[str, str] | None = None
) -> tuple[int, str, str]:
    stdout, stderr = io.StringIO(), io.StringIO()
    parsed: argparse.Namespace = build_arg_parser().parse_args(argv)
    code = pipeline_audit_command.run(
        parsed,
        Config(server_url="ws://127.0.0.1:65535"),
        client_factory=lambda _config: client,
        project_config_loader=lambda: ProjectConfig(aliases=aliases or {}),
        workspace_root=_WORKSPACE,
        stdout=stdout,
        stderr=stderr,
    )
    return code, stdout.getvalue(), stderr.getvalue()


def _audit_request(client: FakeServerClient) -> dict:
    return next(r for r in client.sent_requests if r["type"] == "pipeline_audit.get")


def test_default_request_audits_the_last_twenty_runs() -> None:
    client = _client()

    code, _out, _err = _invoke(["pipeline-audit", "build"], client)

    assert code == EXIT_OK
    assert _audit_request(client) == {
        "type": "pipeline_audit.get",
        "project_id": _PROJECT_ID,
        "pipeline_id": "pipe-1",
        "last_runs": 20,
    }


def test_last_overrides_the_default_count() -> None:
    client = _client()

    _invoke(["pipeline-audit", "build", "--last", "5"], client)

    assert _audit_request(client)["last_runs"] == 5


def test_window_replaces_the_default_count() -> None:
    client = _client()

    _invoke(["pipeline-audit", "build", "--since", "2026-10-01", "--until", "2026-10-31"], client)

    request = _audit_request(client)
    assert request["started_after"] == "2026-10-01"
    assert request["started_before"] == "2026-10-31"
    assert "last_runs" not in request


def test_alias_resolves_to_its_target_pipeline() -> None:
    client = _client()

    code, _out, _err = _invoke(["pipeline-audit", "b"], client, aliases={"b": "build"})

    assert code == EXIT_OK
    assert _audit_request(client)["pipeline_id"] == "pipe-1"


def test_output_lists_runs_suspects_findings_and_node_table() -> None:
    _code, out, _err = _invoke(["pipeline-audit", "build"], _client())

    assert "Audited 2 runs" in out
    suspect_line = next(line for line in out.splitlines() if line.startswith("1 "))
    assert "inconsistency" in suspect_line
    assert "pack:build/compile" in suspect_line
    assert "nr-3" in out and "nr-4" in out
    header = next(line for line in out.splitlines() if line.startswith("node_identity"))
    assert header.split() == [
        "node_identity", "depth", "executions", "failure_rate", "retry_rate", "watchdog_rate",
        "skip_rate", "cost_mean", "tokens_mean", "p95_s", "shift", "note",
    ]  # fmt: skip
    compile_row = next(line for line in out.splitlines() if line.startswith("pack:build/compile "))
    assert compile_row.split() == [
        "pack:build/compile", "0", "10", "20.00%", "10.00%", "0.00%", "10.00%",
        "0.15", "900", "4.5", "shift", "-",
    ]  # fmt: skip
    lint_row = next(line for line in out.splitlines() if line.startswith("pack:lint/check "))
    assert lint_row.split()[-1] == "too_few_runs"


def test_clean_audit_reports_no_findings() -> None:
    clean = {**_AUDIT, "findings": [], "suspects": []}

    code, out, _err = _invoke(["pipeline-audit", "build"], _client(clean))

    assert code == EXIT_OK
    assert "No findings" in out


def test_json_is_verbatim() -> None:
    code, out, _err = _invoke(["pipeline-audit", "build", "--json"], _client())

    assert code == EXIT_OK
    assert json.loads(out) == _AUDIT


def test_unknown_pipeline_is_pipeline_not_found() -> None:
    client = _client()

    code, _out, err = _invoke(["pipeline-audit", "missing"], client)

    assert code == EXIT_INPUT
    assert "error[pipeline_not_found]" in err
    assert not any(r["type"] == "pipeline_audit.get" for r in client.sent_requests)


def test_unregistered_workspace_is_an_input_error() -> None:
    code, _out, err = _invoke(["pipeline-audit", "build"], _client(projects=False))

    assert code == EXIT_INPUT
    assert "no_project" in err


def test_server_error_maps_to_server_exit() -> None:
    error = {"type": "error", "code": "invalid_request", "message": "bad window"}

    code, _out, err = _invoke(["pipeline-audit", "build"], _client(error))

    assert code == EXIT_OTHER_SERVER
    assert "error[invalid_request]: bad window" in err


def test_removed_pipeline_analytics_verb_is_rejected_by_the_parser() -> None:
    with pytest.raises(SystemExit):
        build_arg_parser().parse_args(["pipeline-analytics", "build"])
