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

"""Session attempt ledger: one entry per live run, and the report's spend and median lines."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPTS_DIR = _REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts"
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_budget  # noqa: E402
import improver_decide  # noqa: E402
import improver_pipeline  # noqa: E402


def _run(run_id: str, tokens: int, wall: float, passed: bool = True) -> dict[str, Any]:
    return {
        "run_id": run_id,
        "status": "completed",
        "passed": passed,
        "failed_checks": [],
        "metrics": {"total_tokens": tokens, "cost": 0.1, "wall_clock_seconds": wall},
        "provenance": {"engine": "1.2.3"},
    }


class _Measurement:
    def __init__(self, payload: dict[str, Any]) -> None:
        self._payload = payload

    def to_dict(self) -> dict[str, Any]:
        return self._payload


def _session() -> dict[str, Any]:
    return {
        "loop_state": {
            "iteration": 0,
            "cap": 5,
            "budget": None,
            "spent": 0.0,
            "consecutive_no_keep": 0,
        }
    }


def test_ledger_has_one_entry_per_live_run_with_verdicts() -> None:
    session = _session()
    improver_pipeline._record_attempt(
        session, kind="baseline", iteration=0, runs=[_run("b1", 100, 10.0)]
    )
    improver_pipeline._record_attempt(
        session, kind="hypothesis", iteration=1, runs=[_run("h1", 80, 9.0, passed=False)]
    )
    improver_pipeline._record_attempt(
        session, kind="harness_before", iteration=2, runs=[_run("hb", 50, 5.0)]
    )
    improver_pipeline._record_attempt(
        session, kind="harness_after", iteration=2, runs=[_run("ha", 40, 4.0)]
    )
    improver_pipeline._record_attempt(
        session, kind="confirmation", iteration=2, runs=[_run("c", 90, 8.0)]
    )
    improver_pipeline._set_attempt_verdict(session, 1, "reverted")
    improver_pipeline._set_attempt_verdict(session, 2, "kept")

    ledger = session["attempt_ledger"]
    assert [entry["run_id"] for entry in ledger] == ["b1", "h1", "hb", "ha", "c"]
    assert ledger[1]["verdict"] == "reverted"
    assert ledger[3]["verdict"] == "kept"
    assert ledger[4]["verdict"] == "kept"
    spend = improver_decide.session_spend(ledger)
    assert spend == {"tokens": 360, "runs": 5, "failed": 1}


def test_unreported_tokens_stay_none_not_estimated() -> None:
    session = _session()
    run = _run("x", 0, 1.0)
    run["metrics"]["total_tokens"] = None
    improver_pipeline._record_attempt(session, kind="hypothesis", iteration=1, runs=[run])
    assert session["attempt_ledger"][0]["tokens"] is None
    assert improver_decide.session_spend(session["attempt_ledger"])["tokens"] == 0


def test_measurement_error_records_partial_run_before_reraising(monkeypatch) -> None:
    session = _session()

    def failing(*args: Any, **kwargs: Any) -> list[Any]:
        raise improver_pipeline.measure_mod.MeasurementError(
            "timeout",
            attempts=[
                {"run_id": "t1", "status": "timeout", "tokens": 7, "wall_clock_seconds": 3.0}
            ],
        )

    monkeypatch.setattr(improver_pipeline.measure_mod, "measure_variant", failing)
    try:
        improver_pipeline._measure_and_record(
            session,
            None,
            kind="hypothesis",
            iteration=1,
            pipeline_path="p",
            exercises=None,
            runs=1,
            binding_profile="",
            caller_workspace=".",
        )
    except improver_pipeline.measure_mod.MeasurementError:
        pass
    else:
        raise AssertionError("expected MeasurementError")
    entry = session["attempt_ledger"][0]
    assert (entry["run_id"], entry["tokens"], entry["verdict"]) == ("t1", 7, "failed")


def test_report_shows_spend_wall_clock_medians_and_provenance(tmp_path: Path) -> None:
    baseline_runs = [_run("b1", 100, 10.0)]
    baseline_path = tmp_path / "baseline.json"
    baseline_path.write_text(json.dumps(baseline_runs), encoding="utf-8")
    session = _session()
    session.update(
        baseline_path=str(baseline_path),
        baseline_cross_medians=improver_pipeline._cross_medians(baseline_runs),
        final_cross_medians={"tokens": 80, "wall_clock": 8.0},
        hypotheses=[
            {
                "iteration": 1,
                "category": "cost",
                "summary": "s",
                "before_median": 100,
                "after_median": 80,
                "tokens_median": "100 -> 80",
                "wall_clock_median": "10.0 -> 8.0",
                "verdict": "kept",
                "reason": "r",
            }
        ],
    )
    improver_pipeline._record_attempt(session, kind="baseline", iteration=0, runs=baseline_runs)
    improver_pipeline._record_attempt(
        session, kind="hypothesis", iteration=1, runs=[_run("h1", 80, 8.0)], verdict="kept"
    )

    report = improver_decide.render_report({}, "hash", session, "iteration_cap", "")
    assert "Session spend: 180 tokens across 2 live runs (0 failed/reverted)" in report
    assert "tokens median -- baseline: 100, final: 80" in report
    assert "wall_clock median -- baseline: 10.0, final: 8.0" in report
    assert "Tokens median (before -> after)" in report and "100 -> 80" in report
    assert "## Provenance" in report and "engine: 1.2.3" in report


def test_report_says_not_charged_for_agent_nodes_the_improver_could_not_read() -> None:
    """Under a server run a script node has no state database, so propose and evaluate usage is
    unknowable; the report must say so instead of printing zero tokens."""
    session = _session()
    session["uncharged_spend"] = ["evaluate", "propose"]

    report = improver_decide.render_report({}, "hash", session, "iteration_cap", "")

    assert "Session spend breakdown: evaluate not charged, propose not charged" in report
    assert "Not charged: evaluate, propose" in report


def test_report_prints_the_charged_breakdown_when_nothing_is_uncharged() -> None:
    report = improver_decide.render_report({}, "hash", _session(), "iteration_cap", "")

    assert "Session spend breakdown: evaluate 0 tokens, propose 0 tokens" in report
    assert "Not charged:" not in report


def test_evaluate_usage_without_a_state_database_is_recorded_as_not_charged(monkeypatch) -> None:
    monkeypatch.delenv("ARTALIZED_DB_PATH", raising=False)
    session = _session()

    assert improver_pipeline._charge_evaluate_tokens(session) == 0.0
    assert improver_pipeline._charge_evaluate_tokens(session) == 0.0

    assert session["uncharged_spend"] == ["evaluate"]


def _budgeted_session(budget: float, **extra: Any) -> dict[str, Any]:
    session = _session()
    session.update(
        token_budget=budget, budget_source="operator", budget_derivation="stated by the operator"
    )
    session.update(extra)
    return session


def test_report_within_budget_states_budget_spend_no_overshoot_and_no_unbounded_steps() -> None:
    session = _budgeted_session(1000.0)
    improver_pipeline._record_attempt(
        session, kind="baseline", iteration=0, runs=[_run("b1", 100, 1.0)]
    )

    report = improver_decide.render_report({}, "hash", session, "iteration_cap", "")

    assert "Token budget: 1000 tokens (operator); actual spend: 100 tokens" in report
    assert "Overshoot: none" in report
    assert "Unbounded steps: none" in report
    assert "Session spend: 100 tokens across 1 live runs (0 failed/reverted)" in report


def test_report_names_the_overshoot_amount_and_the_crossing_step() -> None:
    session = _budgeted_session(800.0)
    improver_pipeline._record_attempt(
        session, kind="baseline", iteration=0, runs=[_run("b1", 600, 1.0)]
    )
    improver_pipeline._record_attempt(
        session, kind="hypothesis", iteration=1, runs=[_run("h1", 300, 1.0)]
    )

    report = improver_decide.render_report({}, "hash", session, "iteration_cap", "")

    assert "Overshoot: 100 tokens over budget, crossed by hypothesis (iteration 1)" in report


def test_report_lists_unbounded_steps_and_the_derivation_of_a_derived_budget() -> None:
    session = _budgeted_session(
        500.0,
        budget_source="derived",
        budget_derivation="100 baseline + 2 iterations x 200 per iteration = 500",
        unbounded_steps=[{"kind": "baseline", "iteration": 0}],
    )

    report = improver_decide.render_report({}, "hash", session, "iteration_cap", "")

    assert "(derived: 100 baseline + 2 iterations x 200 per iteration = 500)" in report
    assert "Unbounded steps: baseline (iteration 0) -- no prior measurement" in report


def test_report_names_the_budget_stop_and_the_spend_incurred_after_it() -> None:
    session = _budgeted_session(1000.0)
    improver_pipeline._record_attempt(
        session, kind="baseline", iteration=0, runs=[_run("b1", 600, 1.0)]
    )
    refusal_check = improver_budget.BudgetCheck(
        "hypothesis", 1, 600.0, 500.0, 1000.0, "session ledger"
    )
    improver_budget.record_refusal(session, refusal_check)
    session["attempt_ledger"].extend(
        [
            {"kind": "propose", "iteration": 1, "tokens": 40},
            {"kind": "evaluate", "iteration": 1, "tokens": 25},
        ]
    )

    report = improver_decide.render_report({}, "hash", session, "iteration_cap", "")

    assert "Budget stop: " + improver_budget.STOP_TOKEN_BUDGET_PROJECTED in report
    assert "hypothesis (iteration 1) not started" in report
    assert "Spend after the budget stop: propose 40 tokens, evaluate 25 tokens" in report


def test_report_for_a_legacy_session_without_budget_fields_has_no_budget_lines() -> None:
    report = improver_decide.render_report({}, "hash", _session(), "iteration_cap", "")

    assert "Token budget:" not in report
    assert "Overshoot:" not in report
    assert "Unbounded steps:" not in report
    assert "Session spend: 0 tokens across 0 live runs (0 failed/reverted)" in report
