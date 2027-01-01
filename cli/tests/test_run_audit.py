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

"""`artalized runs audit <run-id>`: the read path of recorded run-audit verdicts.

Covers the findings listing, including each filter, the raw JSON output and the
audit line of `runs status`. The verdict payloads follow the shape
documented in doc/server-websocket-api.md ("Run audit verdicts").
"""

import json

import pytest

from artalized_cli.app import build_arg_parser
from artalized_cli.commands import EXIT_OK
from tests.fakes import FakeServerClient
from tests.test_subcommand_runs import (
    _RUN_ID,
    _invoke,
    _projects_handler,
)


def _verdict(**overrides: object) -> dict:
    base = {
        "node_run_id": "nr-1",
        "node_id": "plan",
        "short_id": "plan",
        "sub_run_depth": 0,
        "scope": "intent",
        "scope_version": 1,
        "verdict": "pass",
        "severity": None,
        "reason": "meets purpose",
        "origin": None,
        "handbook_rule": None,
        "proposal": None,
        "evidence": [],
        "cached_from_node_run_id": None,
        "cached_verdict": None,
        "inputs_digest": None,
    }
    return {**base, **overrides}


_VERDICTS = [
    _verdict(),
    _verdict(
        scope="fit",
        verdict="finding",
        severity="info",
        reason="mechanical work",
        origin="projection_or_topology",
        handbook_rule="node-type-selection",
        proposal="Use a script node.",
    ),
    _verdict(
        node_run_id="nr-2",
        node_id="sub/review",
        short_id="review",
        sub_run_depth=1,
        scope="efficiency",
        verdict="unauditable",
        reason="insufficient history: 2 executions",
    ),
    _verdict(
        node_run_id="nr-2",
        node_id="sub/review",
        short_id="review",
        sub_run_depth=1,
        scope="robustness",
        verdict="cached",
        reason="reused verdict",
        cached_from_node_run_id="nr-0",
        cached_verdict="pass",
    ),
]

_AUDIT = {
    "scopes": ["intent", "efficiency", "fit", "robustness"],
    "agent_sample": 3,
    "status": "completed",
    "status_reason": None,
    "audit_run_id": "audit-run-1",
    "progress": {"done": 2, "total": 2},
    "token_cost": {
        "input": 70,
        "output": 15,
        "cache_creation": None,
        "cache_read": None,
        "thinking": None,
        "total": 85,
    },
    "verdicts": _VERDICTS,
}


def _runs_get_client(audit: dict | None, node_runs: list[dict] | None = None) -> FakeServerClient:
    return FakeServerClient(
        {
            **_projects_handler(),
            "runs.get": lambda _msg: {
                "type": "run",
                "run": {
                    "id": _RUN_ID,
                    "status": "completed",
                    "node_runs": node_runs or [],
                    "audit": audit,
                },
            },
        }
    )


def _audit(
    *flags: str, audit: dict | None = _AUDIT, node_runs: list[dict] | None = None
) -> tuple[int, str, str]:
    return _invoke(["runs", "audit", _RUN_ID, *flags], _runs_get_client(audit, node_runs))


class TestRunsAuditHelp:
    def test_help_reads_recorded_verdicts_not_a_launch_option(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        with pytest.raises(SystemExit) as exit_info:
            build_arg_parser().parse_args(["runs", "--help"])

        help_text = " ".join(capsys.readouterr().out.split())
        assert exit_info.value.code == 0
        assert "launched with --audit" not in help_text
        assert "List the audit verdicts recorded for a run" in help_text


class TestRunsAuditListing:
    def test_default_lists_findings_and_unauditable_only(self) -> None:
        rc, out, _err = _audit()

        assert rc == EXIT_OK
        assert "audit: completed 2/2 (1 finding, 85 tokens)" in out
        assert "mechanical work" in out
        assert "insufficient history" in out
        assert "meets purpose" not in out  # pass hidden
        assert "reused verdict" not in out  # cached hidden

    def test_rows_carry_origin_rule_depth_and_execution_id(self) -> None:
        _rc, out, _err = _audit()

        fit_row = next(line for line in out.splitlines() if "mechanical work" in line)
        for cell in (
            "fit",
            "plan",
            "finding",
            "info",
            "projection_or_topology",
            "node-type-selection",
            "nr-1",
        ):
            assert cell in fit_row
        review_row = next(line for line in out.splitlines() if "insufficient history" in line)
        assert "review (sub/review)" in review_row
        assert " 1 " in review_row  # sub-run depth

    def test_a_cached_finding_is_listed_and_counted_as_a_finding(self) -> None:
        """arch-001: a repeat run whose finding came from the cache still shows it."""
        cached_finding = _verdict(
            node_run_id="nr-3",
            node_id="deploy",
            short_id="deploy",
            scope="robustness",
            verdict="cached",
            severity="warn",
            reason="Reused the finding verdict of node run nr-0: needed a recovery",
            cached_from_node_run_id="nr-0",
            cached_verdict="finding",
        )
        audit = {**_AUDIT, "verdicts": [*_VERDICTS, cached_finding]}

        _rc, out, _err = _audit(audit=audit)
        _rc, only_findings, _err = _audit("--verdict", "finding", audit=audit)
        _rc, only_cached, _err = _audit("--verdict", "cached", audit=audit)

        assert "audit: completed 2/2 (2 findings, 1 cached, 85 tokens)" in out
        deploy_row = next(line for line in out.splitlines() if "needed a recovery" in line)
        assert "finding (cached)" in deploy_row
        assert "needed a recovery" in only_findings
        assert "reused verdict" not in only_findings  # a cached pass is not a finding
        assert "needed a recovery" in only_cached and "reused verdict" in only_cached

    def test_the_audit_cost_is_listed_per_execution_never_per_scope(self) -> None:
        """arch-002: one session judged every scope of an execution; its cost stays whole."""
        node_runs = [
            {
                "id": "nr-1",
                "node_id": "plan",
                "short_id": "plan",
                "audit_tokens": {
                    "input": 70,
                    "output": 15,
                    "cache_creation": None,
                    "cache_read": None,
                    "thinking": None,
                    "total": 85,
                },
            },
            {"id": "nr-2", "node_id": "sub/review", "short_id": "review", "audit_tokens": None},
        ]

        _rc, out, _err = _audit(node_runs=node_runs)

        assert "  execution plan (nr-1): 85 tokens input=70 output=15" in out
        assert "execution review" not in out  # nothing measured: no invented 0
        assert "audit_tokens" not in json.dumps(_VERDICTS)

    def test_all_includes_pass_and_cached(self) -> None:
        _rc, out, _err = _audit("--all")

        assert "meets purpose" in out
        assert "reused verdict" in out

    def test_fit_proposal_is_printed(self) -> None:
        _rc, out, _err = _audit()

        assert "proposal [plan fit]: Use a script node." in out

    def test_scope_filter_is_repeatable(self) -> None:
        _rc, out, _err = _audit("--scope", "fit", "--scope", "efficiency")

        assert "mechanical work" in out and "insufficient history" in out
        _rc, out, _err = _audit("--scope", "fit")
        assert "insufficient history" not in out

    def test_node_filter_matches_node_id_or_short_id(self) -> None:
        _rc, by_short, _err = _audit("--node", "review")
        _rc, by_id, _err = _audit("--node", "sub/review")

        for out in (by_short, by_id):
            assert "insufficient history" in out
            assert "mechanical work" not in out

    def test_verdict_filter_overrides_the_default_set(self) -> None:
        _rc, out, _err = _audit("--verdict", "pass")

        assert "meets purpose" in out
        assert "mechanical work" not in out

    def test_filters_combine(self) -> None:
        _rc, out, _err = _audit("--all", "--scope", "robustness", "--node", "review")

        assert "reused verdict" in out
        assert "meets purpose" not in out

    def test_no_matching_verdicts_is_reported(self) -> None:
        rc, out, _err = _audit("--scope", "correctness")

        assert rc == EXIT_OK
        assert "no matching verdicts" in out

    def test_json_emits_the_raw_audit_block(self) -> None:
        rc, out, _err = _audit("--json")

        assert rc == EXIT_OK
        assert json.loads(out) == _AUDIT

    def test_a_run_without_audit_prints_off(self) -> None:
        rc, out, _err = _audit(audit=None)

        assert rc == EXIT_OK
        assert out.strip() == "audit: off"

    def test_unavailable_audit_shows_its_reason(self) -> None:
        unavailable = {
            **_AUDIT,
            "status": "unavailable",
            "status_reason": "artalized/run-auditor is not registered",
            "progress": {"done": 0, "total": 0},
            "verdicts": [],
        }

        rc, out, _err = _audit(audit=unavailable)

        assert rc == EXIT_OK
        assert "audit: unavailable" in out
        assert "artalized/run-auditor is not registered" in out

    def test_running_audit_shows_progress(self) -> None:
        running = {**_AUDIT, "status": "running", "progress": {"done": 1, "total": 4}}

        _rc, out, _err = _audit(audit=running)

        assert "audit: running 1/4" in out


class TestRunsStatusAuditLine:
    def test_status_mentions_the_audit_when_present(self) -> None:
        _rc, out, _err = _invoke(["runs", "status", _RUN_ID], _runs_get_client(_AUDIT))

        assert "audit: completed 2/2 (1 finding, 85 tokens)" in out

    def test_status_is_silent_about_audit_when_off(self) -> None:
        _rc, out, _err = _invoke(["runs", "status", _RUN_ID], _runs_get_client(None))

        assert "audit" not in out
