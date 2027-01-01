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

"""Pre-step token budget projection: step cost lookup, refusal, overshoot and derived budget."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCRIPTS_DIR = _REPO_ROOT / "packs" / "artalized" / "nodes" / "pipeline-improver" / "scripts"
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_budget as budget_mod  # noqa: E402


def _entry(
    kind: str, iteration: int, tokens: float | None, verdict: str | None = None
) -> dict[str, Any]:
    return {"kind": kind, "iteration": iteration, "tokens": tokens, "verdict": verdict}


def _session(
    ledger: list[dict[str, Any]] | None = None, budget: float | None = 1000.0
) -> dict[str, Any]:
    return {
        "exercises_hash": "ex1",
        "runs_per_variant": 3,
        "attempt_ledger": ledger or [],
        "loop_state": {"budget": budget},
    }


def _findings_session(
    name: str,
    recorded_at: str | None,
    ledger: list[dict[str, Any]],
    exercises_hash: str | None = "ex1",
    runs_per_variant: int | None = 3,
) -> dict[str, Any]:
    record: dict[str, Any] = {"session": name, "attempt_ledger": ledger}
    if exercises_hash is not None:
        record["exercises_hash"] = exercises_hash
        record["runs_per_variant"] = runs_per_variant
        record["recorded_at"] = recorded_at
    return record


def _doc(
    sessions: list[dict[str, Any]],
    baselines: list[dict[str, Any]] | None = None,
    target: str = "t1",
) -> dict[str, Any]:
    return {"targets": {target: {"sessions": sessions, "baselines": baselines or []}}}


def _baseline_record(
    tokens: list[int | None], measured_at: str, exercises_hash: str = "ex1"
) -> dict[str, Any]:
    return {
        "exercises_hash": exercises_hash,
        "runs_per_variant": 3,
        "measured_at": measured_at,
        "runs": [{"metrics": {"total_tokens": value}} for value in tokens],
    }


def test_session_ledger_wins_over_findings() -> None:
    doc = _doc([_findings_session("old", "2026-01-01", [_entry("hypothesis", 1, 999)])])
    session = _session([_entry("hypothesis", 1, 10), _entry("hypothesis", 1, 5)])

    cost = budget_mod.last_measured_cost("hypothesis", session, doc)

    assert cost == budget_mod.StepCost("hypothesis", 15, "session ledger")


def test_highest_iteration_group_of_the_kind_is_used() -> None:
    session = _session(
        [_entry("hypothesis", 1, 10), _entry("hypothesis", 2, 40), _entry("baseline", 0, 7)]
    )

    assert budget_mod.last_measured_cost("hypothesis", session, {}).tokens == 40


def test_failed_groups_are_ignored() -> None:
    session = _session([_entry("hypothesis", 1, 10), _entry("hypothesis", 2, 40, verdict="failed")])

    assert budget_mod.last_measured_cost("hypothesis", session, {}).tokens == 10


def test_a_group_with_all_none_tokens_is_unmeasured() -> None:
    session = _session([_entry("hypothesis", 1, 10), _entry("hypothesis", 2, None)])

    assert budget_mod.last_measured_cost("hypothesis", session, {}).tokens == 10
    assert budget_mod.last_measured_cost("confirmation", session, {}) is None


def test_findings_match_requires_equal_selection_and_run_count() -> None:
    doc = _doc(
        [
            _findings_session(
                "other-hash", "2026-03-01", [_entry("hypothesis", 1, 1)], exercises_hash="ex2"
            ),
            _findings_session(
                "other-runs", "2026-03-02", [_entry("hypothesis", 1, 2)], runs_per_variant=5
            ),
            _findings_session("legacy", None, [_entry("hypothesis", 1, 3)], exercises_hash=None),
        ]
    )

    assert budget_mod.last_measured_cost("hypothesis", _session(), doc) is None


def test_newest_recorded_at_wins_across_target_hashes() -> None:
    doc = _doc([_findings_session("older", "2026-01-01", [_entry("hypothesis", 1, 5)])])
    doc["targets"]["t2"] = {
        "sessions": [_findings_session("newer", "2026-02-01", [_entry("hypothesis", 1, 8)])],
        "baselines": [],
    }

    cost = budget_mod.last_measured_cost("hypothesis", _session(), doc)

    assert cost == budget_mod.StepCost("hypothesis", 8, "findings session newer")


def test_baseline_falls_back_to_a_matching_baseline_record() -> None:
    doc = _doc([], [_baseline_record([10, 20, 30], "2026-01-01")])

    cost = budget_mod.last_measured_cost("baseline", _session(), doc)

    assert cost == budget_mod.StepCost("baseline", 60, "findings baseline 2026-01-01")


def test_baseline_record_with_missing_tokens_or_other_selection_is_ignored() -> None:
    doc = _doc(
        [], [_baseline_record([10, None], "2026-01-01"), _baseline_record([5], "2026-01-02", "ex2")]
    )

    assert budget_mod.last_measured_cost("baseline", _session(), doc) is None


def test_newer_of_session_record_and_baseline_record_wins() -> None:
    session_record = _findings_session("s", "2026-05-01", [_entry("baseline", 0, 11)])
    doc = _doc([session_record], [_baseline_record([50], "2026-04-01")])
    assert budget_mod.last_measured_cost("baseline", _session(), doc).tokens == 11

    doc = _doc([session_record], [_baseline_record([50], "2026-06-01")])
    assert budget_mod.last_measured_cost("baseline", _session(), doc).tokens == 50


def test_check_step_refuses_only_when_total_exceeds_budget() -> None:
    ledger = [_entry("baseline", 0, 400), _entry("hypothesis", 1, 100)]
    session = _session(ledger, budget=900)

    exact = budget_mod.check_step("hypothesis", 2, session, {})
    assert (exact.spent, exact.projected, exact.allowed, exact.bounded) == (500, 100, True, True)

    session["loop_state"]["budget"] = 599
    assert budget_mod.check_step("hypothesis", 2, session, {}).allowed is False


def test_check_step_without_history_is_allowed_and_unbounded() -> None:
    check = budget_mod.check_step("baseline", 0, _session(budget=1), {})

    assert check.allowed is True
    assert check.bounded is False
    assert check.source is None


def test_check_step_projects_an_unmeasured_target_as_the_budget_derivation_does() -> None:
    doc = _doc([_findings_session("s", "2026-01-01", [_entry("hypothesis", 1, 5000)])])

    check = budget_mod.check_step("target", 0, _session(budget=1000), doc)

    assert (check.projected, check.bounded, check.allowed) == (5000, True, False)
    assert "last hypothesis, findings session s" in budget_mod.projection_text(check)


def test_record_unbounded_does_not_duplicate() -> None:
    session = _session()
    check = budget_mod.check_step("baseline", 0, session, {})

    budget_mod.record_unbounded(session, check)
    budget_mod.record_unbounded(session, check)

    assert session["unbounded_steps"] == [{"kind": "baseline", "iteration": 0}]


def test_record_refusal_and_reason() -> None:
    session = _session([_entry("baseline", 0, 400), _entry("hypothesis", 1, 300)], budget=600)
    check = budget_mod.check_step("hypothesis", 2, session, {})

    budget_mod.record_refusal(session, check)

    refusal = session["budget_refusal"]
    assert refusal["ledger_index"] == 2
    reason = budget_mod.refusal_reason(refusal)
    assert reason.startswith(budget_mod.STOP_TOKEN_BUDGET_PROJECTED)
    assert "hypothesis (iteration 2) not started" in reason
    assert "700 spent + 300 projected" in reason
    assert "(session ledger) > budget 600" in reason


def test_find_overshoot_none_when_within_budget() -> None:
    assert budget_mod.find_overshoot([_entry("baseline", 0, 100)], 100) is None
    assert budget_mod.find_overshoot([_entry("baseline", 0, 100)], None) is None


def test_find_overshoot_names_the_crossing_step_and_final_amount() -> None:
    ledger = [_entry("baseline", 0, 60), _entry("hypothesis", 1, 60), _entry("propose", 1, 30)]

    assert budget_mod.find_overshoot(ledger, 100) == {
        "amount": 50,
        "kind": "hypothesis",
        "iteration": 1,
    }


def _derivable_doc() -> dict[str, Any]:
    ledger = [
        _entry("baseline", 0, 100),
        _entry("propose", 1, 10),
        _entry("hypothesis", 1, 50),
        _entry("propose", 2, 10),
        _entry("hypothesis", 2, 80),
    ]
    return _doc([_findings_session("s", "2026-01-01", ledger)])


def test_derive_budget_formula_with_cached_baseline_contributing_zero() -> None:
    budget, text = budget_mod.derive_budget(
        _session(), _derivable_doc(), baseline_cached=True, iteration_cap=3
    )

    assert budget == 270
    assert "cached baseline" in text and "findings session s" in text


def test_derive_budget_adds_projected_baseline_when_not_cached() -> None:
    budget, _ = budget_mod.derive_budget(
        _session(), _derivable_doc(), baseline_cached=False, iteration_cap=2
    )

    assert budget == 100 + 2 * 90


@pytest.mark.parametrize(
    "doc, missing",
    [
        ({}, "baseline cost"),
        (
            _doc([_findings_session("s", "2026-01-01", [_entry("baseline", 0, 5)])]),
            "iteration cost",
        ),
    ],
)
def test_derive_budget_is_none_with_reason_when_a_figure_is_missing(
    doc: dict[str, Any], missing: str
) -> None:
    budget, reason = budget_mod.derive_budget(
        _session(), doc, baseline_cached=False, iteration_cap=3
    )

    assert budget is None
    assert missing in reason


def test_derive_budget_projects_an_unmeasured_target_from_the_newest_whole_target_step() -> None:
    doc = _derivable_doc()
    confirmation = [_entry("harness_after", 1, 5), _entry("confirmation", 1, 70)]
    doc["targets"]["t1"]["sessions"].append(_findings_session("n", "2026-02-01", confirmation))

    budget, text = budget_mod.derive_budget(
        _session(), doc, baseline_cached=False, iteration_cap=2, target_measurement=True
    )

    assert budget == 100 + 70 + 2 * 75
    assert "last confirmation, findings session n" in text


def test_derive_budget_refuses_when_no_whole_target_step_was_measured() -> None:
    ledger = [_entry("baseline", 0, 100), _entry("harness_after", 1, 5)]
    budget, reason = budget_mod.derive_budget(
        _session(),
        _doc([_findings_session("s", "2026-01-01", ledger)]),
        baseline_cached=False,
        iteration_cap=2,
        target_measurement=True,
    )

    assert budget is None
    assert "unmodified target" in reason


def test_derive_budget_ignores_the_session_ledger_of_a_fresh_session() -> None:
    session = _session([_entry("baseline", 0, 999)])

    budget, _ = budget_mod.derive_budget(session, {}, baseline_cached=False, iteration_cap=1)

    assert budget is None


def _pipeline_doc(profile: str | None) -> dict[str, Any]:
    return {"pipeline": {"binding_profile": profile} if profile else {}}


@pytest.mark.parametrize(
    "target, baseline, opted_in, expected",
    [
        ("mock", "mock", [], True),
        ("claude", "mock", [], False),
        ("mock", "claude", [], False),
        (None, "mock", [], False),
        ("mock", "mock", ["real-exercise"], False),
    ],
)
def test_is_all_mock(
    target: str | None, baseline: str, opted_in: list[str], expected: bool
) -> None:
    assert (
        budget_mod.is_all_mock(_pipeline_doc(target), _pipeline_doc(baseline), opted_in) is expected
    )


@pytest.mark.parametrize(
    "profile, target, baseline, expected",
    [
        ("mock", "claude", "claude", True),
        ("default", "mock", "mock", False),
        ("", "mock", "mock", True),
    ],
)
def test_is_all_mock_honours_an_explicit_target_binding_profile(
    profile: str, target: str, baseline: str, expected: bool
) -> None:
    assert (
        budget_mod.is_all_mock(_pipeline_doc(target), _pipeline_doc(baseline), [], profile)
        is expected
    )


def test_a_step_measured_on_another_binding_profile_is_not_the_same_step() -> None:
    record = {"exercises_hash": "h", "runs_per_variant": 3, "binding_profile": "mock"}
    session = {"exercises_hash": "h", "runs_per_variant": 3, "target_binding_profile": "default"}

    assert budget_mod._matches_selection(record, session) is False
    assert (
        budget_mod._matches_selection(record, {**session, "target_binding_profile": "mock"}) is True
    )


def test_derive_budget_adds_the_unmodified_target_beside_a_separate_baseline() -> None:
    doc = _derivable_doc()
    next(iter(doc["targets"].values()))["sessions"][0]["attempt_ledger"].append(
        _entry("target", 0, 40)
    )
    budget, _ = budget_mod.derive_budget(
        _session(), doc, baseline_cached=False, iteration_cap=2, target_measurement=True
    )
    assert budget == 100 + 40 + 2 * 90
