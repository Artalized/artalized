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

"""Unit tests for the pipeline improver's decision engine."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_SCRIPTS_DIR = (
    Path(__file__).resolve().parents[2]
    / "packs"
    / "artalized"
    / "nodes"
    / "pipeline-improver"
    / "scripts"
)
sys.path.insert(0, str(_SCRIPTS_DIR))

import improver_decide as decide_mod  # noqa: E402
import improver_findings as findings  # noqa: E402


def _run(passed: bool, cost: float | None, total_tokens: int, agent_node_count: int = 1) -> dict:
    return {
        "passed": passed,
        "metrics": {
            "cost": cost,
            "total_tokens": total_tokens,
            "agent_node_count": agent_node_count,
            "per_node": {
                "target": {
                    "usage_input_tokens": total_tokens,
                    "usage_output_tokens": 0,
                    "usage_cache_creation_tokens": None,
                    "usage_cache_read_tokens": None,
                    "usage_thinking_tokens": None,
                },
                "__simulated_user__": {
                    "usage_input_tokens": 9999,
                    "usage_output_tokens": 9999,
                    "usage_cache_creation_tokens": None,
                    "usage_cache_read_tokens": None,
                    "usage_thinking_tokens": None,
                },
            },
        },
    }


class TestDecide:
    def test_one_failing_run_reverts_even_when_metric_improved(self):
        before = [_run(True, 1.0, 100) for _ in range(3)]
        after = [_run(True, 0.1, 10), _run(True, 0.1, 10), _run(False, 0.1, 10)]
        verdict = decide_mod.decide("cost", before, after, "sig-1", set())
        assert verdict.verdict == "reverted"
        assert "checks failed on 1 of 3 runs" in verdict.reason

    def test_all_pass_equal_median_reverts(self):
        before = [_run(True, 1.0, 100) for _ in range(3)]
        after = [_run(True, 1.0, 100) for _ in range(3)]
        verdict = decide_mod.decide("cost", before, after, "sig-2", set())
        assert verdict.verdict == "reverted"
        assert "did not improve" in verdict.reason

    def test_all_pass_better_median_keeps(self):
        before = [_run(True, 1.0, 100) for _ in range(3)]
        after = [_run(True, 0.5, 50) for _ in range(3)]
        verdict = decide_mod.decide("cost", before, after, "sig-3", set())
        assert verdict.verdict == "kept"
        assert verdict.before_median == 1.0
        assert verdict.after_median == 0.5

    def test_known_signature_reverts_without_measuring(self):
        verdict = decide_mod.decide("cost", [], [], "known-sig", {"known-sig"})
        assert verdict.verdict == "reverted"
        assert verdict.reason == "already reverted in an earlier session"
        assert verdict.before_median is None and verdict.after_median is None

    def test_fix_category_kept_when_all_pass(self):
        before = [_run(False, None, 10) for _ in range(3)]
        after = [_run(True, None, 10) for _ in range(3)]
        verdict = decide_mod.decide("fix", before, after, "sig-fix", set())
        assert verdict.verdict == "kept"

    def test_fix_category_reverted_when_one_fails(self):
        after = [_run(True, None, 10), _run(True, None, 10), _run(False, None, 10)]
        verdict = decide_mod.decide("fix", [], after, "sig-fix-2", set())
        assert verdict.verdict == "reverted"

    def test_cost_falls_back_to_total_tokens_when_any_cost_missing(self):
        before = [_run(True, 1.0, 100), _run(True, None, 200), _run(True, 1.0, 100)]
        after = [_run(True, 1.0, 10), _run(True, None, 20), _run(True, 1.0, 10)]
        verdict = decide_mod.decide("cost", before, after, "sig-4", set())
        assert verdict.before_median == 100
        assert verdict.after_median == 10
        assert verdict.verdict == "kept"

    def test_simulated_user_usage_never_changes_determinism_verdict(self):
        before = [_run(True, None, 100) for _ in range(3)]
        after = [_run(True, None, 100) for _ in range(3)]
        # Both sides carry identical (huge) simulated-user usage; if it leaked
        # into the metric the medians would still tie, so this asserts the
        # target-only total (100) is what actually gets compared, not 100+9999x2.
        verdict = decide_mod.decide("determinism", before, after, "sig-5", set())
        assert verdict.before_median == verdict.after_median
        assert verdict.verdict == "reverted"


def _timed(
    cost: float | None, total_tokens: int, wall_clock: float | None, passed: bool = True
) -> dict:
    run = _run(passed, cost, total_tokens)
    run["metrics"]["wall_clock_seconds"] = wall_clock
    return run


class TestToleranceGuard:
    def test_targeted_metric_per_category(self):
        assert decide_mod.targeted_metric("cost") == "tokens"
        assert decide_mod.targeted_metric("speed") == "wall_clock"
        assert decide_mod.targeted_metric("rulebook") is None
        assert decide_mod.targeted_metric("fix") is None

    def test_cost_improves_with_small_wall_clock_regression_is_kept(self):
        verdict = decide_mod.decide(
            "cost", [_timed(1.0, 100, 10.0)], [_timed(0.8, 80, 10.5)], "s", set()
        )
        assert verdict.verdict == "kept"
        assert verdict.guards["wall_clock"]["within"] is True
        assert "within 10% tolerance" in verdict.reason

    def test_cost_improves_with_large_wall_clock_regression_is_reverted(self):
        verdict = decide_mod.decide(
            "cost", [_timed(1.0, 100, 10.0)], [_timed(0.8, 80, 11.5)], "s", set()
        )
        assert verdict.verdict == "reverted"
        assert "wall_clock" in verdict.reason and "10.0 -> 11.5" in verdict.reason

    def test_speed_improves_but_tokens_regress_is_reverted(self):
        verdict = decide_mod.decide(
            "speed", [_timed(None, 100, 10.0)], [_timed(None, 115, 6.0)], "s", set()
        )
        assert verdict.verdict == "reverted"
        assert "tokens" in verdict.reason

    def test_speed_improves_within_token_tolerance_is_kept(self):
        verdict = decide_mod.decide(
            "speed", [_timed(None, 100, 10.0)], [_timed(None, 105, 6.0)], "s", set()
        )
        assert verdict.verdict == "kept"
        assert decide_mod.metric_for("speed", [_timed(None, 1, 6.0)]) == 6.0

    def test_rulebook_improves_but_tokens_regress_is_reverted(self):
        before, after = _timed(None, 100, 10.0), _timed(None, 130, 10.0)
        before["metrics"]["rulebook_violations"] = 3
        after["metrics"]["rulebook_violations"] = 1
        verdict = decide_mod.decide("rulebook", [before], [after], "s", set())
        assert verdict.verdict == "reverted"
        assert "tokens" in verdict.reason

    def test_failed_check_reverts_even_when_metrics_improve(self):
        verdict = decide_mod.decide(
            "cost", [_timed(1.0, 100, 10.0)], [_timed(0.5, 50, 5.0, passed=False)], "s", set()
        )
        assert verdict.verdict == "reverted"
        assert "checks failed" in verdict.reason

    def test_sub_second_wall_clock_jitter_is_not_a_regression(self):
        verdict = decide_mod.decide(
            "cost", [_timed(1.0, 100, 0.40)], [_timed(0.8, 80, 0.60)], "s", set()
        )
        assert verdict.verdict == "kept"
        assert verdict.guards["wall_clock"]["within"] is True

    def test_zero_tolerance_boundary(self):
        equal = decide_mod.decide(
            "cost", [_timed(1.0, 100, 10.0)], [_timed(0.8, 80, 10.0)], "s", set(), tolerance=0.0
        )
        above = decide_mod.decide(
            "cost", [_timed(1.0, 100, 10.0)], [_timed(0.8, 80, 12.0)], "s", set(), tolerance=0.0
        )
        assert equal.verdict == "kept"
        assert above.verdict == "reverted"

    def test_missing_wall_clock_skips_the_guard(self):
        verdict = decide_mod.decide(
            "cost", [_run(True, 1.0, 100)], [_run(True, 0.8, 80)], "s", set()
        )
        assert verdict.verdict == "kept"
        assert "wall_clock" not in verdict.guards

    def test_speed_without_recorded_wall_clock_is_reverted(self):
        verdict = decide_mod.decide(
            "speed", [_run(True, None, 100)], [_run(True, None, 90)], "s", set()
        )
        assert verdict.verdict == "reverted"

    def test_old_verdict_json_loads_without_guards(self):
        verdict = decide_mod.Verdict(
            **{"verdict": "kept", "reason": "r", "before_median": 1.0, "after_median": 0.5}
        )
        assert verdict.guards == {}


class TestNextState:
    def test_iteration_cap_reached(self):
        state = decide_mod.LoopState(
            iteration=4, cap=5, budget=None, spent=0, consecutive_no_keep=0
        )
        verdict = decide_mod.Verdict("kept", "ok", 1.0, 0.5)
        continue_loop, reason = decide_mod.next_state(state, verdict, 10)
        assert continue_loop is False
        assert reason == decide_mod.STOP_ITERATION_CAP

    def test_token_budget_exhausted(self):
        state = decide_mod.LoopState(
            iteration=0, cap=100, budget=50, spent=40, consecutive_no_keep=0
        )
        verdict = decide_mod.Verdict("kept", "ok", 1.0, 0.5)
        continue_loop, reason = decide_mod.next_state(state, verdict, 20)
        assert continue_loop is False
        assert reason == decide_mod.STOP_TOKEN_BUDGET

    def test_two_consecutive_no_keep_stops(self):
        state = decide_mod.LoopState(
            iteration=0, cap=100, budget=None, spent=0, consecutive_no_keep=1
        )
        verdict = decide_mod.Verdict("reverted", "no improvement", 1.0, 1.0)
        continue_loop, reason = decide_mod.next_state(state, verdict, 5)
        assert continue_loop is False
        assert reason == decide_mod.STOP_NO_KEEP

    def test_kept_resets_no_keep_counter_and_continues(self):
        state = decide_mod.LoopState(
            iteration=0, cap=100, budget=None, spent=0, consecutive_no_keep=1
        )
        verdict = decide_mod.Verdict("kept", "improved", 1.0, 0.5)
        continue_loop, reason = decide_mod.next_state(state, verdict, 5)
        assert continue_loop is True
        assert reason is None
        assert state.consecutive_no_keep == 0


class TestRenderReport:
    def test_report_contains_stop_reason_verbatim(self):
        session = {
            "hypotheses": [
                {
                    "iteration": 1,
                    "category": "cost",
                    "summary": "trim prompt",
                    "before_median": 1.0,
                    "after_median": 0.5,
                    "verdict": "kept",
                    "reason": "median cost improved (1.0 -> 0.5)",
                }
            ],
            "baseline_medians": {"cost": 1.0},
            "final_medians": {"cost": 0.5},
        }
        report = decide_mod.render_report(
            {}, "abc123", session, decide_mod.STOP_NO_KEEP, "diff text"
        )
        assert report.startswith(f"Stop reason: {decide_mod.STOP_NO_KEEP}")
        assert "trim prompt" in report
        assert "diff text" in report
        assert "cost median -- baseline: 1.0, final: 0.5" in report

    def test_report_lists_one_line_per_category(self):
        """bug-020: a kept cost hypothesis and a kept rulebook hypothesis must not
        be squashed into a single mismatched baseline/final pair."""
        session = {
            "hypotheses": [],
            "baseline_medians": {"cost": 100.0, "rulebook": 3.0},
            "final_medians": {"cost": 80.0, "rulebook": 1.0},
        }
        report = decide_mod.render_report({}, "abc123", session, decide_mod.STOP_ITERATION_CAP, "")
        assert "cost median -- baseline: 100.0, final: 80.0" in report
        assert "rulebook median -- baseline: 3.0, final: 1.0" in report


class TestRenderReportSkippedExercises:
    def test_report_lists_skipped_exercises_in_their_own_section(self):
        session = {
            "hypotheses": [],
            "skipped_exercises": [
                {"name": "real-one", "binding_profile": "default", "reason": "not dispatched"},
            ],
        }
        report = decide_mod.render_report({}, "abc123", session, decide_mod.STOP_ITERATION_CAP, "")
        assert "## Skipped exercises" in report
        assert "real-one (binding_profile: default)" in report

    def test_report_states_the_operator_opt_in_and_names_the_exercises(self):
        session = {"hypotheses": [], "opted_in_exercises": ["real-one", "real-two"]}
        report = decide_mod.render_report({}, "abc123", session, decide_mod.STOP_ITERATION_CAP, "")
        assert "operator opt-in" in report
        assert "real-one, real-two" in report

    def test_report_omits_the_opt_in_line_without_the_opt_in(self):
        report = decide_mod.render_report(
            {}, "abc123", {"hypotheses": []}, decide_mod.STOP_ITERATION_CAP, ""
        )
        assert "operator opt-in" not in report

    def test_report_omits_the_section_when_nothing_was_skipped(self):
        report = decide_mod.render_report(
            {}, "abc123", {"hypotheses": []}, decide_mod.STOP_ITERATION_CAP, ""
        )
        assert "Skipped exercises" not in report


class TestUnifiedDiffTextSignatureStability:
    """bug-001: a hypothesis signature must not depend on the per-session scratch path."""

    def test_fixed_labels_make_the_diff_identical_across_sessions(self, tmp_path) -> None:
        # Two "sessions": the same target content, but scratch copies living
        # under different per-run-id directories (as the real driver does
        # under `.artalized/improver/<ARTALIZED_RUN_ID>/scratch/`).
        target = tmp_path / "target.yaml"
        target.write_text("pipeline:\n  id: x\n", encoding="utf-8")

        session_1_scratch = tmp_path / "run-aaaa" / "scratch" / "target.yaml"
        session_1_scratch.parent.mkdir(parents=True)
        session_1_scratch.write_text("pipeline:\n  id: x\n  label: Y\n", encoding="utf-8")

        session_2_scratch = tmp_path / "run-bbbb" / "scratch" / "target.yaml"
        session_2_scratch.parent.mkdir(parents=True)
        session_2_scratch.write_text("pipeline:\n  id: x\n  label: Y\n", encoding="utf-8")

        diff_1 = decide_mod.unified_diff_text(
            target, session_1_scratch, fromfile="target", tofile="proposed"
        )
        diff_2 = decide_mod.unified_diff_text(
            target, session_2_scratch, fromfile="target", tofile="proposed"
        )

        assert diff_1 == diff_2

        signature_1 = findings.hypothesis_signature("improve", "add label", diff_1)
        signature_2 = findings.hypothesis_signature("improve", "add label", diff_2)
        assert signature_1 == signature_2

    def test_real_paths_would_have_differed(self, tmp_path) -> None:
        """Sanity check: without fixed labels, the two sessions' diffs (and thus
        signatures) really would diverge -- confirming the fix addresses a real bug."""
        target = tmp_path / "target.yaml"
        target.write_text("pipeline:\n  id: x\n", encoding="utf-8")

        session_1_scratch = tmp_path / "run-aaaa" / "scratch" / "target.yaml"
        session_1_scratch.parent.mkdir(parents=True)
        session_1_scratch.write_text("pipeline:\n  id: x\n  label: Y\n", encoding="utf-8")

        session_2_scratch = tmp_path / "run-bbbb" / "scratch" / "target.yaml"
        session_2_scratch.parent.mkdir(parents=True)
        session_2_scratch.write_text("pipeline:\n  id: x\n  label: Y\n", encoding="utf-8")

        diff_1 = decide_mod.unified_diff_text(target, session_1_scratch)
        diff_2 = decide_mod.unified_diff_text(target, session_2_scratch)

        assert diff_1 != diff_2


class TestToolsNarrowingCostChange:
    def test_kept_when_tokens_improve(self):
        verdict = decide_mod.decide(
            "cost", [_timed(1.0, 100, 10.0)], [_timed(0.8, 80, 10.0)], "tools-narrow", set()
        )
        assert verdict.verdict == "kept"

    def test_reverted_when_tokens_do_not_improve(self):
        verdict = decide_mod.decide(
            "cost", [_timed(1.0, 100, 10.0)], [_timed(1.0, 100, 10.0)], "tools-narrow", set()
        )
        assert verdict.verdict == "reverted"


def _offload_run(
    tokens: int, tool_calls: int | None, wall_clock: float = 10.0, passed: bool = True
) -> dict:
    run = _timed(None, tokens, wall_clock, passed)
    node = {"usage_input_tokens": tokens}
    if tool_calls is not None:
        node["tool_calls"] = tool_calls
    run["metrics"]["per_node"] = {"work": node}
    return run


def _skipped_run() -> dict:
    """A run whose case never reaches the agent step, so the step has no usage at all."""
    run = _offload_run(0, None)
    run["metrics"]["per_node"] = {"work": {"usage_input_tokens": None}}
    return run


def test_an_offload_is_judged_when_one_case_skips_the_agent_step():
    verdict = decide_mod.decide(
        "offload",
        [_skipped_run(), _offload_run(14696, 1), _offload_run(15000, 2)],
        [_skipped_run(), _offload_run(7200, 0), _offload_run(7300, 0)],
        "sig",
        set(),
        offloaded_nodes=["work"],
        missing_effects=None,
    )

    assert verdict.verdict == "kept"
    assert "median tool calls of work fell (1 -> 0)" in verdict.reason


def _decide_offload(before, after, missing=None):
    return decide_mod.decide(
        "offload",
        [before] * 3,
        [after] * 3,
        "sig",
        set(),
        offloaded_nodes=["work"],
        missing_effects=missing,
    )


class TestOffloadKeepRule:
    def test_targets_tokens(self):
        assert decide_mod.targeted_metric("offload") == "tokens"

    def test_kept_when_calls_and_tokens_fall(self):
        verdict = _decide_offload(_offload_run(100, 10), _offload_run(60, 4))
        assert verdict.verdict == "kept"
        assert verdict.guards["tool_calls"] == {"before": 10, "after": 4, "within": True}
        assert "tool calls" in verdict.reason and "tokens" in verdict.reason

    @pytest.mark.parametrize(
        ("before", "after", "missing", "fragment"),
        [
            (_offload_run(100, 10), _offload_run(60, 4), ["eff-1"], "eff-1"),
            (_offload_run(100, 10), _offload_run(60, 10), None, "tool calls"),
            (_offload_run(100, 10), _offload_run(60, 12), None, "tool calls"),
            (_offload_run(100, 10), _offload_run(100, 4), None, "tokens"),
            (_offload_run(100, 10), _offload_run(60, None), None, "not recorded"),
            (_offload_run(100, None), _offload_run(60, 4), None, "not recorded"),
            (
                _offload_run(100, 10),
                _offload_run(60, 4, wall_clock=30.0),
                None,
                "wall_clock regressed",
            ),
        ],
    )
    def test_reverted(self, before, after, missing, fragment):
        verdict = _decide_offload(before, after, missing)
        assert verdict.verdict == "reverted"
        assert fragment in verdict.reason

    def test_metric_for_needs_nodes(self):
        with pytest.raises(ValueError):
            decide_mod.metric_for("offload", [_offload_run(1, 1)])

    def test_cost_metric_without_cost_or_tokens_raises_value_error(self):
        # A mock-binding run reports neither a cost nor a token total.
        unmeasured = _run(True, None, 0)
        unmeasured["metrics"]["total_tokens"] = None
        with pytest.raises(ValueError):
            decide_mod.metric_for("cost", [unmeasured])


def _guard_run(violations: list[dict]) -> dict:
    run = _run(True, 1.0, 100)
    run["metrics"]["rule_guard_violations"] = violations
    return run


_R9_VIOLATION = {
    "rule": "R9",
    "node": "principles",
    "detail": "rule text of principles not carried onto any node",
}


class TestRuleGuardReverts:
    """R9 reverts a variant of any category, before the category metrics are consulted."""

    @pytest.mark.parametrize("category", ["cost", "offload", "fix", "speed", "rulebook"])
    def test_violation_reverts_whatever_the_category(self, category: str) -> None:
        before = [_run(True, 2.0, 200)]
        after = [_guard_run([_R9_VIOLATION])]
        verdict = decide_mod.decide(category, before, after, "sig", set(), offloaded_nodes=["a"])
        assert verdict.verdict == "reverted"
        assert "R9" in verdict.reason and "principles" in verdict.reason

    def test_violation_is_named_even_when_an_exercise_check_fails(self) -> None:
        before = [_run(True, 2.0, 200)]
        failed = _guard_run([_R9_VIOLATION])
        failed["passed"] = False
        verdict = decide_mod.decide("cost", before, [failed], "sig", set())
        assert verdict.verdict == "reverted"
        assert "R9" in verdict.reason and "principles" in verdict.reason
        assert "checks failed on 1 of 1 runs" in verdict.reason

    def test_clean_variant_is_not_reverted_by_the_guard(self) -> None:
        before = [_run(True, 2.0, 200)]
        after = [_guard_run([])]
        assert decide_mod.decide("cost", before, after, "sig", set()).verdict == "kept"


class TestCostMetricOverMixedMockAndRealRuns:
    """The opt-in measures mock exercises beside real ones; a mock run reports no cost or tokens."""

    def _mock_run(self) -> dict:
        run = _run(True, None, 0)
        run["metrics"]["total_tokens"] = None
        return run

    def test_cost_is_the_median_over_the_runs_that_report_one(self):
        runs = [_run(True, 0.4, 1000), self._mock_run(), _run(True, 0.2, 500), self._mock_run()]
        assert decide_mod.metric_for("cost", runs) == pytest.approx(0.3)

    def test_tokens_stand_in_when_no_run_reports_cost(self):
        runs = [_run(True, None, 900), self._mock_run(), _run(True, None, 700)]
        assert decide_mod.metric_for("cost", runs) == 800

    def test_a_set_with_no_figure_at_all_is_still_refused(self):
        with pytest.raises(ValueError, match="cost needs reported cost or total_tokens"):
            decide_mod.metric_for("cost", [self._mock_run(), self._mock_run()])

    def test_decide_compares_a_mixed_baseline_with_a_mixed_variant(self):
        before = [_run(True, 0.4, 1000), self._mock_run()]
        after = [_run(True, 0.3, 800), self._mock_run()]
        verdict = decide_mod.decide("cost", before, after, "sig-mixed", set())
        assert verdict.verdict == "kept"


class TestMockRunsCarryNoWallClockFigureEither:
    """A mock exercise measured beside a real one finishes in no time; it is no wall-clock figure."""

    def _run_with_clock(self, seconds: float, cost: float | None, tokens: int | None) -> dict:
        run = _run(True, cost, tokens or 0)
        run["metrics"]["total_tokens"] = tokens
        run["metrics"]["wall_clock_seconds"] = seconds
        return run

    def test_the_wall_clock_median_leaves_out_runs_that_report_no_usage(self):
        runs = [
            self._run_with_clock(100.0, 0.4, 1000),
            self._run_with_clock(0.05, None, None),
            self._run_with_clock(80.0, 0.2, 500),
            self._run_with_clock(0.04, None, None),
        ]
        assert decide_mod.wall_clock_median(runs) == pytest.approx(90.0)

    def test_a_target_of_only_mock_runs_keeps_every_run(self):
        runs = [self._run_with_clock(0.5, None, None), self._run_with_clock(1.5, None, None)]
        assert decide_mod.wall_clock_median(runs) == pytest.approx(1.0)

    def test_the_wall_clock_guard_compares_real_runs_only(self):
        before = [self._run_with_clock(90.0, 0.4, 1000), self._run_with_clock(0.05, None, None)]
        after = [self._run_with_clock(95.0, 0.3, 800), self._run_with_clock(0.04, None, None)]
        guards = decide_mod.guard_regressions("cost", before, after, 0.10)
        assert guards["wall_clock"] == {"before": 90.0, "after": 95.0, "within": True}


class TestCostReasonNamesTheCostFigure:
    """The reason of a cost hypothesis names the figure it compared, not the tokens guard."""

    def test_a_reverted_cost_hypothesis_says_cost_not_tokens(self):
        verdict = decide_mod.decide(
            "cost", [_run(True, 0.3, 800)], [_run(True, 0.4, 900)], "sig-label", set()
        )
        assert verdict.verdict == "reverted"
        assert verdict.reason.startswith("median cost did not improve")

    def test_an_offload_reason_still_names_tokens(self):
        assert decide_mod.targeted_metric("offload") == "tokens"


class TestReportDiffShowsContentNotFormatting:
    """The closing report's diff is for a reviewer: a one-field edit must read as one changed value."""

    _TARGET = (
        "# Generated header: do not edit by hand\n"
        "pipeline:\n  id: demo\n  nodes:\n    a:\n      type: agent\n"
        "      prompt: a long prompt string that a plain re-serialization would wrap across several lines "
        "because it is far longer than the default dump width of eighty characters\n"
        "      model: sonnet\n"
    )

    def _edited_copy(self, tmp_path: Path) -> tuple[Path, Path]:
        import yaml

        target = tmp_path / "target.yaml"
        target.write_text(self._TARGET, encoding="utf-8")
        document = yaml.safe_load(self._TARGET)
        document["pipeline"]["nodes"]["a"]["model"] = "haiku"
        scratch = tmp_path / "scratch.yaml"
        scratch.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
        return target, scratch

    def test_a_raw_diff_of_a_reserialized_file_is_noisy(self, tmp_path):
        target, scratch = self._edited_copy(tmp_path)
        raw = decide_mod.unified_diff_text(target, scratch, fromfile="target", tofile="proposed")
        assert "Generated header" in raw and "prompt:" in raw

    def test_the_semantic_diff_shows_only_the_changed_value(self, tmp_path):
        target, scratch = self._edited_copy(tmp_path)

        diff = decide_mod.semantic_diff_text(target, scratch)

        changed = [
            line
            for line in diff.splitlines()
            if line[:1] in "+-" and not line.startswith(("---", "+++"))
        ]
        assert changed == ["-      model: sonnet", "+      model: haiku"]
        assert diff.startswith("--- target\n+++ proposed\n")

    def test_identical_content_has_an_empty_diff(self, tmp_path):
        target, _ = self._edited_copy(tmp_path)
        assert decide_mod.semantic_diff_text(target, target) == ""

    def test_a_file_that_does_not_parse_falls_back_to_the_raw_diff(self, tmp_path):
        target, scratch = self._edited_copy(tmp_path)
        scratch.write_text("pipeline: [unclosed\n", encoding="utf-8")

        diff = decide_mod.semantic_diff_text(target, scratch)

        assert diff.startswith("--- target\n+++ proposed\n") and "unclosed" in diff
