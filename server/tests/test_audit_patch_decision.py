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

"""REQ-PIPELINE-109 AC-2: a patch is proven only by the criterion of its finding's scope."""

import pytest

from artalized_server.audit_patch import (
    PatchDecision,
    RegressionTestResult,
    ReplayedExecution,
    decide_patch,
)

JUDGED = "hash-judged"
PASS = {"verdict": "pass", "severity": None}
FINDING = {"verdict": "finding", "severity": "high"}
FAILS_THEN_PASSES = RegressionTestResult(passed_on_installed=False, passed_on_patched=True)
ALWAYS_PASSES = RegressionTestResult(passed_on_installed=True, passed_on_patched=True)
ALWAYS_FAILS = RegressionTestResult(passed_on_installed=False, passed_on_patched=False)


def _samples(side: str, tokens: list[int | None], outcomes: list[str] | None) -> list[dict]:
    outcomes = outcomes or ["completed"] * len(tokens)
    return [
        {"side": side, "sample_index": index, "outcome": outcome, "total_tokens": total}
        for index, (total, outcome) in enumerate(zip(tokens, outcomes, strict=True))
    ]


def _comparison(
    tokens_a=(100, 110, 120), tokens_b=(100, 110, 120), outcomes_a=None, outcomes_b=None, **fields
) -> dict:
    return {
        "id": "comparison",
        "status": "completed",
        "refusal_reason": None,
        "definition_hash_a": JUDGED,
        "definition_hash_b": "hash-patched",
        "fidelity": {"external_responses": {"status": "exact", "detail": "none"}},
        "samples": _samples("a", list(tokens_a), outcomes_a)
        + _samples("b", list(tokens_b), outcomes_b),
        **fields,
    }


def _execution(
    comparison: dict | None = None, original=FINDING, patched=PASS, profile="default"
) -> ReplayedExecution:
    return ReplayedExecution("run-1", profile, comparison or _comparison(), original, patched)


def _cheaper(**fields) -> dict:
    return _comparison(tokens_b=(50, 60, 70), **fields)


def _decide(scope: str, *executions, deterministic=False, test=None) -> PatchDecision:
    return decide_patch(
        scope, JUDGED, executions, deterministic=deterministic, regression_test=test
    )


# -- Efficiency ---------------------------------------------------------------------------------


@pytest.mark.parametrize("verdict", [PASS, FINDING])
def test_efficiency_is_proven_by_fewer_tokens_and_an_equivalent_verdict(verdict) -> None:
    decision = _decide(
        "efficiency",
        _execution(_cheaper(id="first"), verdict, verdict),
        _execution(_comparison(id="second"), PASS, PASS),
    )

    assert (decision.status, decision.reason) == ("proven", None)
    assert decision.figures["comparison_ids"] == ["first", "second"]
    first = decision.figures["executions"][0]
    assert first["original"]["median_tokens"] == 110
    assert first["patched"]["median_tokens"] == 60
    assert first["patched"]["verdict"] == verdict


@pytest.mark.parametrize(
    ("executions", "test", "reason"),
    [
        pytest.param([_execution(original=PASS)], None, "lower on no execution", id="equal"),
        pytest.param(
            [
                _execution(_cheaper(), PASS, PASS),
                _execution(_comparison(tokens_b=(100, 111, 120)), PASS, PASS),
            ],
            None,
            "median tokens rose from 110 to 111",
            id="higher-on-one",
        ),
        pytest.param(
            [_execution(_cheaper(), PASS, FINDING)], None, "not equivalent", id="worse-verdict"
        ),
        pytest.param(
            [_execution(_cheaper(), {**FINDING, "severity": "low"}, FINDING)],
            None,
            "not equivalent",
            id="more-severe",
        ),
        pytest.param([_execution(_cheaper(), PASS, None)], None, "no verdict", id="not-judged"),
        pytest.param(
            [_execution(_comparison(tokens_b=(50, None, 60)), PASS, PASS)],
            None,
            "not measured",
            id="unmeasured",
        ),
        pytest.param(
            [_execution(_cheaper(), PASS, PASS)],
            ALWAYS_FAILS,
            "fails on the patched file",
            id="test-fails",
        ),
    ],
)
def test_efficiency_is_unproven_when_one_condition_fails(executions, test, reason) -> None:
    decision = _decide("efficiency", *executions, test=test)

    assert decision.status == "unproven"
    assert reason in (decision.reason or "")


def test_efficiency_does_not_need_a_test_that_fails_before_the_patch() -> None:
    decision = _decide("efficiency", _execution(_cheaper(), PASS, PASS), test=ALWAYS_PASSES)

    assert decision.status == "proven"


# -- Robustness ---------------------------------------------------------------------------------


def _with_failures(failed_a: int, failed_b: int, failure: str = "failed") -> ReplayedExecution:
    def outcomes(failed: int) -> list[str]:
        return [failure] * failed + ["completed"] * (3 - failed)

    return _execution(
        _comparison(outcomes_a=outcomes(failed_a), outcomes_b=outcomes(failed_b)), None, None
    )


def test_robustness_is_proven_by_fewer_failures_over_all_executions() -> None:
    decision = _decide("robustness", _with_failures(2, 1), _with_failures(0, 0))

    assert (decision.status, decision.reason) == ("proven", None)
    assert decision.figures["failed_samples"] == {"original": 2, "patched": 1}


@pytest.mark.parametrize(
    ("executions", "test", "reason"),
    [
        ([_with_failures(0, 0)], None, "no failure on the original side"),
        ([_with_failures(1, 1)], None, "1 failed samples, the original 1"),
        ([_with_failures(3, 0), _with_failures(0, 1)], None, "completes less often"),
        ([_with_failures(1, 0)], ALWAYS_FAILS, "fails on the patched file"),
    ],
)
def test_robustness_is_unproven_when_one_condition_fails(executions, test, reason) -> None:
    decision = _decide("robustness", *executions, test=test)

    assert decision.status == "unproven"
    assert reason in (decision.reason or "")


def test_a_failure_turned_into_a_diverged_dialogue_is_no_improvement() -> None:
    comparison = _comparison(
        outcomes_a=["failed", "completed", "completed"],
        outcomes_b=["hitl_diverged", "completed", "completed"],
    )

    decision = _decide("robustness", _execution(comparison))

    assert decision.status == "unproven"
    assert "1 failed samples, the original 1" in (decision.reason or "")


# -- Intent and correctness ---------------------------------------------------------------------


@pytest.mark.parametrize("scope", ["intent", "correctness"])
@pytest.mark.parametrize("deterministic", [False, True])
def test_the_auditor_decides_without_a_rendered_test(scope, deterministic) -> None:
    """An agent node, and a script with external side effects, which has no test."""
    shown_once = [_execution(original=FINDING), _execution(original=PASS)]

    assert _decide(scope, *shown_once, deterministic=deterministic).status == "proven"


@pytest.mark.parametrize("scope", ["intent", "correctness"])
@pytest.mark.parametrize(
    ("executions", "test", "reason"),
    [
        ([_execution(original=PASS)], None, "does not reproduce the finding"),
        ([_execution(), _execution(patched=FINDING)], None, "does not pass the patched"),
        ([_execution(), _execution(original=None)], None, "no verdict"),
        ([_execution()], ALWAYS_FAILS, "fails on the patched file"),
    ],
)
def test_the_auditor_criterion_is_unproven_when_one_condition_fails(
    scope, executions, test, reason
) -> None:
    decision = _decide(scope, *executions, test=test)

    assert decision.status == "unproven"
    assert reason in (decision.reason or "")


@pytest.mark.parametrize("scope", ["intent", "correctness"])
@pytest.mark.parametrize(
    ("test", "patched", "reason"),
    [
        (FAILS_THEN_PASSES, PASS, None),
        (ALWAYS_PASSES, PASS, "passes on the installed file"),
        (ALWAYS_FAILS, PASS, "fails on the patched file"),
        (FAILS_THEN_PASSES, FINDING, "does not pass the patched"),
        (FAILS_THEN_PASSES, None, "no verdict"),
    ],
)
def test_the_rendered_test_decides_for_a_deterministic_node(scope, test, patched, reason) -> None:
    """The original side is not judged, and the auditor can still reject the patched output."""
    decision = _decide(
        scope, _execution(original=None, patched=patched), deterministic=True, test=test
    )

    assert decision.status == ("proven" if reason is None else "unproven")
    assert (reason or "") in (decision.reason or "")
    assert decision.figures["regression_test"] == {
        "passed_on_installed": test.passed_on_installed,
        "passed_on_patched": test.passed_on_patched,
    }


# -- Every scope --------------------------------------------------------------------------------

SUBSTITUTED = {"external_responses": {"status": "substituted", "detail": "mock profile"}}


@pytest.mark.parametrize(
    ("comparison", "reason"),
    [
        pytest.param(
            _comparison(status="refused", refusal_reason="node_not_replayable: gone", samples=[]),
            "node_not_replayable: gone",
            id="refused",
        ),
        pytest.param(_comparison(status="running"), "is running", id="unfinished"),
        pytest.param(_comparison(samples=[]), "no samples", id="no-samples"),
        pytest.param(
            _comparison(definition_hash_a="hash-other"), "not the judged", id="other-definition"
        ),
        pytest.param(_comparison(fidelity=SUBSTITUTED), "mock substitute", id="substitute"),
        pytest.param(
            _comparison(outcomes_b=["failed", "completed", "completed"]),
            "completes less often",
            id="new-failure",
        ),
    ],
)
def test_one_unusable_comparison_leaves_the_patch_unproven(comparison, reason) -> None:
    decision = _decide("correctness", _execution(), _execution(comparison))

    assert decision.status == "unproven"
    assert reason in (decision.reason or "")
    assert decision.figures["comparison_ids"] == ["comparison", "comparison"]


def test_an_execution_without_a_comparison_leaves_the_patch_unproven() -> None:
    decision = _decide(
        "correctness", _execution(), ReplayedExecution("run-2", "default", None, FINDING, PASS)
    )

    assert decision.status == "unproven"
    assert "run-2 has no replay comparison" in (decision.reason or "")
    assert decision.figures["comparison_ids"] == ["comparison"]


def test_without_executions_nothing_is_proven() -> None:
    decision = _decide("correctness", deterministic=True, test=FAILS_THEN_PASSES)

    assert decision.status == "unproven"
    assert decision.reason


def test_a_mock_execution_replayed_on_the_mock_binding_is_no_substitute() -> None:
    execution = _execution(_comparison(fidelity=SUBSTITUTED), profile="mock")

    assert _decide("correctness", execution).status == "proven"
